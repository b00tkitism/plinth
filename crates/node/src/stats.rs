//! Cheap counters for the runtime's periodic stats lines (performance
//! work): what the groups did and why requests were refused. Counted
//! always, printed and reset by [`crate::Node::take_stats`].

use crate::admission::SHARE_STEPS;
use plinth_core::{Hist, Mono};
use std::fmt::Write as _;

/// Why a request was answered `RetryLater` (or `NotReady`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// The group leader is not serving yet.
    NotReady,
    /// Process memory at its budget.
    Memory,
    /// Unapplied bytes or writes waiting for disk reads at their caps.
    Pipeline,
    /// Predicted queue wait above the admission budget.
    Wait,
    /// The destination's outbox is full.
    OutboxCap,
    /// Raft dropped the proposed batch.
    RaftDropped,
    /// Too many reads queued.
    ReadQueue,
    /// A RAM cache's units (`Unit::EVICT`): a client's miss would not fit
    /// the RAM budget (`units_ram_mib`) beside the steps waiting for units,
    /// or units changed since the last snapshot fill it.
    UnitsFull,
    /// A disk read failed.
    ReadFailed,
    /// A new read request waited `READ_QUEUE_WAIT_MS` for disk reads:
    /// dropped unread.
    ReadExpired,
    /// A file that is not on the local disk took too long to come from S3,
    /// or too many were on their way.
    Download,
    /// A `ReadIndex` round expired.
    RoundExpired,
    /// Too many `ReadLog` disk reads.
    ReadLogs,
    /// Too many requests in flight on the client connection.
    ClientInflight,
    /// The engine's client writes queue (`WriteGate`): even the fastest
    /// of an interval waited longer than the admission target.
    Queue,
    /// Feed reads at their cap (`CoreRequest::ReadFeed`), or a second
    /// `ReadFeed` on a connection whose first is still reading.
    ReadFeed,
    /// A follower did not serve a read (no leader known, its copy lagging
    /// or not serving, no read index in time): `NotLeader`, to the leader.
    Follower,
    /// A write the engine answers from the state alone, which lacked
    /// entries a follower may already serve.
    Behind,
    /// Too few of the group's voters have room on their disk.
    DiskFull,
}

const REFUSALS: usize = 19;

impl Refusal {
    const ALL: [Refusal; REFUSALS] = [
        Refusal::NotReady,
        Refusal::Memory,
        Refusal::Pipeline,
        Refusal::Wait,
        Refusal::OutboxCap,
        Refusal::RaftDropped,
        Refusal::ReadQueue,
        Refusal::UnitsFull,
        Refusal::ReadFailed,
        Refusal::ReadExpired,
        Refusal::Download,
        Refusal::RoundExpired,
        Refusal::ReadLogs,
        Refusal::ClientInflight,
        Refusal::Queue,
        Refusal::ReadFeed,
        Refusal::Follower,
        Refusal::Behind,
        Refusal::DiskFull,
    ];

    fn name(self) -> &'static str {
        match self {
            Refusal::NotReady => "not_ready",
            Refusal::Memory => "memory",
            Refusal::Pipeline => "pipeline",
            Refusal::Wait => "wait",
            Refusal::OutboxCap => "outbox_cap",
            Refusal::RaftDropped => "raft_dropped",
            Refusal::ReadQueue => "read_queue",
            Refusal::UnitsFull => "units_full",
            Refusal::ReadFailed => "read_failed",
            Refusal::ReadExpired => "read_expired",
            Refusal::Download => "download",
            Refusal::RoundExpired => "round_expired",
            Refusal::ReadLogs => "read_logs",
            Refusal::ClientInflight => "client_inflight",
            Refusal::Queue => "queue",
            Refusal::ReadFeed => "read_feed",
            Refusal::Follower => "follower",
            Refusal::Behind => "behind",
            Refusal::DiskFull => "disk_full",
        }
    }
}

/// Refusals by reason.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Refusals([u64; REFUSALS]);

impl Refusals {
    /// Count one refusal.
    pub fn add(&mut self, why: Refusal) {
        self.add_n(why, 1);
    }

    /// Count `n` refusals.
    pub fn add_n(&mut self, why: Refusal, n: u64) {
        let slot = &mut self.0[why as usize];
        *slot = slot.saturating_add(n);
    }

    /// Add another set.
    fn merge(&mut self, other: &Refusals) {
        for (a, b) in self.0.iter_mut().zip(other.0.iter()) {
            *a = a.saturating_add(*b);
        }
    }

    /// `"wait=3 outbox_cap=1"` (non-zero reasons only), or `"none"`.
    pub fn describe(&self) -> String {
        let mut s = String::new();
        for why in Refusal::ALL {
            let n = self.0[why as usize];
            if n > 0 {
                if !s.is_empty() {
                    s.push(' ');
                }
                // Writing into a String cannot fail.
                let _ = write!(s, "{}={}", why.name(), n);
            }
        }
        if s.is_empty() {
            s.push_str("none");
        }
        s
    }
}

/// Why a leader's batches closed (`GroupStats::closed`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct BatchCloses {
    /// Opened on an idle group (nothing of ours in flight): closed at once.
    pub idle: u64,
    /// Behind a batch in flight, closed by the window (`batch_close_us`).
    pub window: u64,
    /// Closed at the size limit.
    pub full: u64,
    /// Any other close (an empty batch a snapshot needs).
    pub other: u64,
    /// Batches that opened behind an idle-closed one before the group
    /// stepped: closing idle batches at the step would have joined them.
    pub idle_split: u64,
}

impl BatchCloses {
    fn merge(&mut self, o: &BatchCloses) {
        self.idle = self.idle.saturating_add(o.idle);
        self.window = self.window.saturating_add(o.window);
        self.full = self.full.saturating_add(o.full);
        self.other = self.other.saturating_add(o.other);
        self.idle_split = self.idle_split.saturating_add(o.idle_split);
    }
}

/// Counters of one group member (and its leader, if any).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct GroupStats {
    /// Raft `Ready`s handled.
    pub readies: u64,
    /// `Ready`s whose entries were handed to the log (one append each).
    pub appends: u64,
    /// Entries in those appends.
    pub entries: u64,
    /// Committed entries handed out by Raft.
    pub committed: u64,
    /// Batches proposed by the leader.
    pub batches: u64,
    /// Commands in those batches.
    pub batch_cmds: u64,
    /// How those batches closed: opened on an idle group (at once), by the
    /// window timer, at the size limit, or otherwise (an empty batch the
    /// leader needs).
    pub closed: BatchCloses,
    /// Delivery proposals (a `Deliver` or a `DeliverRun`).
    pub delivers: u64,
    /// Deliveries in them (a run counts its items).
    pub delivered: u64,
    /// Outbox entries sent as skipped sequences: a newer entry of their
    /// frame replaced them (`Item::merge_key`).
    pub skipped: u64,
    /// Disk reads asked to resolve inbound deliveries (the copies an edit
    /// or delete names, once they left RAM).
    pub delivery_reads: u64,
    /// Queries answered after reading the disk ("cold" reads).
    pub cold_reads: u64,
    /// Disk reads of those queries.
    pub cold_disk_reads: u64,
    /// Read rounds of those queries.
    pub cold_rounds: u64,
    /// Most disk reads of one of them.
    pub cold_disk_reads_max: u64,
    /// Those queries by disk reads: 1, 2, 3-4, 5-8, 9 or more.
    pub cold_by_reads: [u64; 5],
    /// Reindex jobs handed to the helper and not answered (a gauge, set
    /// when the stats are taken; one at most per group).
    pub reindex_in_flight: u64,
    /// Keys in those jobs.
    pub reindex_keys: u64,
    /// What the leader's feed reads did.
    pub feed: FeedStats,
    /// Requests refused.
    pub refused: Refusals,
    /// Where the leader's client writes spent their time (summed over
    /// groups into the node's `writes:` line, not printed per group).
    pub writes: WriteTimes,
    /// Reads a follower's copy served.
    pub follower_reads: u64,
    /// A serving follower copy's staleness, sampled every tick: the age
    /// of its oldest entry handed as committed and not applied (0 when it
    /// applied all).
    pub follower_staleness: Hist,
    /// Spare-time copies of this member dropped as too far behind
    /// (`Tune::follower_give_up_ms`, or past the held entries).
    pub follower_give_ups: u64,
    /// Spare-time copies built again from spare time after a give-up.
    pub follower_rebuilds: u64,
    /// `Slice` entries applied.
    pub slices: u64,
    /// Slices that waited for the next wake: another group's slice was
    /// applied in the same input.
    pub slice_waits: u64,
    /// Set by a leader's stats: its line has the leader-only parts (cold
    /// reads, reindex jobs). A follower serves no reads, so zeros there
    /// would read as "never counted".
    pub leader: bool,
}

impl GroupStats {
    /// Add another set (the leader's into its group's).
    pub fn merge(&mut self, o: &GroupStats) {
        self.readies = self.readies.saturating_add(o.readies);
        self.appends = self.appends.saturating_add(o.appends);
        self.entries = self.entries.saturating_add(o.entries);
        self.committed = self.committed.saturating_add(o.committed);
        self.batches = self.batches.saturating_add(o.batches);
        self.batch_cmds = self.batch_cmds.saturating_add(o.batch_cmds);
        self.closed.merge(&o.closed);
        self.delivers = self.delivers.saturating_add(o.delivers);
        self.delivered = self.delivered.saturating_add(o.delivered);
        self.skipped = self.skipped.saturating_add(o.skipped);
        self.delivery_reads = self.delivery_reads.saturating_add(o.delivery_reads);
        self.cold_reads = self.cold_reads.saturating_add(o.cold_reads);
        self.cold_disk_reads = self.cold_disk_reads.saturating_add(o.cold_disk_reads);
        self.cold_rounds = self.cold_rounds.saturating_add(o.cold_rounds);
        self.cold_disk_reads_max = self.cold_disk_reads_max.max(o.cold_disk_reads_max);
        for (a, b) in self.cold_by_reads.iter_mut().zip(o.cold_by_reads) {
            *a = a.saturating_add(b);
        }
        self.reindex_in_flight = self.reindex_in_flight.saturating_add(o.reindex_in_flight);
        self.reindex_keys = self.reindex_keys.saturating_add(o.reindex_keys);
        self.feed.merge(&o.feed);
        self.refused.merge(&o.refused);
        self.writes.merge(&o.writes);
        self.follower_reads = self.follower_reads.saturating_add(o.follower_reads);
        self.follower_staleness.merge(&o.follower_staleness);
        self.follower_give_ups = self.follower_give_ups.saturating_add(o.follower_give_ups);
        self.follower_rebuilds = self.follower_rebuilds.saturating_add(o.follower_rebuilds);
        self.slices = self.slices.saturating_add(o.slices);
        self.slice_waits = self.slice_waits.saturating_add(o.slice_waits);
        self.leader |= o.leader;
    }

    /// A query answered after `reads` disk reads in `rounds` rounds.
    pub fn cold_read(&mut self, reads: u32, rounds: u32) {
        let reads = u64::from(reads);
        self.cold_reads += 1;
        self.cold_disk_reads = self.cold_disk_reads.saturating_add(reads);
        self.cold_rounds = self.cold_rounds.saturating_add(u64::from(rounds));
        self.cold_disk_reads_max = self.cold_disk_reads_max.max(reads);
        let bucket = match reads {
            0..=1 => 0,
            2 => 1,
            3..=4 => 2,
            5..=8 => 3,
            _ => 4,
        };
        self.cold_by_reads[bucket] += 1;
    }

    /// One line, or `None` if nothing happened (a leader always has one).
    pub fn line(&self) -> Option<String> {
        if *self == GroupStats::default() {
            return None;
        }
        let mut line = format!(
            "readies {} appends {} entries {} ({:.1} per append) committed {} batches {} commands {} ({:.1} per batch) deliveries {} in {} proposals ({:.1} per run)",
            self.readies,
            self.appends,
            self.entries,
            ratio(self.entries, self.appends),
            self.committed,
            self.batches,
            self.batch_cmds,
            ratio(self.batch_cmds, self.batches),
            self.delivered,
            self.delivers,
            ratio(self.delivered, self.delivers),
        );
        if self.leader {
            // Writing into a String cannot fail.
            let _ = write!(
                line,
                " batches closed idle {} window {} full {} other {} (idle split {}) cold reads {} ({:.1} disk reads and {:.1} rounds each, max {} reads; by reads 1: {} 2: {} 3-4: {} 5-8: {} 9+: {}) delivery reads {} reindex jobs in flight {} ({} keys)",
                self.closed.idle,
                self.closed.window,
                self.closed.full,
                self.closed.other,
                self.closed.idle_split,
                self.cold_reads,
                ratio(self.cold_disk_reads, self.cold_reads),
                ratio(self.cold_rounds, self.cold_reads),
                self.cold_disk_reads_max,
                self.cold_by_reads[0],
                self.cold_by_reads[1],
                self.cold_by_reads[2],
                self.cold_by_reads[3],
                self.cold_by_reads[4],
                self.delivery_reads,
                self.reindex_in_flight,
                self.reindex_keys,
            );
        }
        self.feed.line(&mut line);
        if self.skipped > 0 {
            let _ = write!(line, " skipped sends {}", self.skipped);
        }
        if self.follower_staleness.count() > 0 {
            let _ = write!(line, " follower reads {} staleness {}", self.follower_reads, self.follower_staleness.describe());
        }
        if self.follower_give_ups > 0 || self.follower_rebuilds > 0 {
            let _ = write!(line, " follower copy given up {} rebuilt {}", self.follower_give_ups, self.follower_rebuilds);
        }
        if self.slices > 0 || self.slice_waits > 0 {
            let _ = write!(line, " slices {} waited {}", self.slices, self.slice_waits);
        }
        let _ = write!(line, " refused {}", self.refused.describe());
        Some(line)
    }
}

/// Stage times of client writes that applied, from when the frame was
/// decoded to when the reply was queued. Each stamp is the `now` of the
/// input that did the step (the node reads no clock), so work later in the
/// same input counts in the next stage, or in the runtime's send wait.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct WriteTimes {
    /// Decoded -> its batch proposed to Raft (admission, prepare reads,
    /// the batch close wait).
    pub proposed: Hist,
    /// Proposed -> Raft handed the entry out as committed (log write,
    /// replication, quorum acks).
    pub committed: Hist,
    /// Committed -> applied, reply queued in the same call.
    pub applied: Hist,
    /// Decoded -> applied.
    pub total: Hist,
}

impl WriteTimes {
    /// One write's stamps.
    pub fn record(&mut self, decoded: Mono, proposed: Mono, committed: Mono, applied: Mono) {
        self.proposed.record_ns(proposed.since(decoded));
        self.committed.record_ns(committed.since(proposed));
        self.applied.record_ns(applied.since(committed));
        self.total.record_ns(applied.since(decoded));
    }

    /// Add another set.
    pub fn merge(&mut self, o: &WriteTimes) {
        self.proposed.merge(&o.proposed);
        self.committed.merge(&o.committed);
        self.applied.merge(&o.applied);
        self.total.merge(&o.total);
    }

    /// One line (always printed: no writes is worth seeing too).
    pub fn line(&self) -> String {
        format!(
            "writes: decoded->proposed {}; proposed->committed {}; committed->applied+reply queued {}; total {}",
            self.proposed.describe(),
            self.committed.describe(),
            self.applied.describe(),
            self.total.describe()
        )
    }
}

/// Node-wide counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct NodeStats {
    /// Client replies that succeeded.
    pub replies_ok: u64,
    /// Client replies `RetryLater`.
    pub replies_retry: u64,
    /// Other client error replies.
    pub replies_err: u64,
    /// Raft messages sent to peers.
    pub raft_out: u64,
    /// Other peer messages sent (outbox traffic).
    pub peer_out: u64,
    /// Requests refused before reaching a group.
    pub refused: Refusals,
    /// Inputs handled, the wake timers that run settles not counted.
    pub inputs: u64,
    /// Settles (group steps on the wake timer, at most one per loop turn).
    pub settles: u64,
    /// The write gate's refused share when the stats were taken, in
    /// `SHARE_STEPS`ths (a gauge).
    pub gate_share: u8,
    /// Periodic sync: syncfs calls issued, and sync timer firings that
    /// found one still running (the next starts when it ends).
    pub syncfs: u64,
    pub syncfs_waited: u64,
}

impl NodeStats {
    /// One line (always printed: zero traffic is worth seeing too).
    pub fn line(&self) -> String {
        format!(
            "node: replies ok {} retry_later {} other errors {}; raft messages out {} peer messages out {}; inputs {} settles {} ({:.1} inputs and {:.1} raft msgs per settle); periodic syncfs {} (timer waited for a running one {}); gate share {}/{}; refused before a group {}",
            self.replies_ok,
            self.replies_retry,
            self.replies_err,
            self.raft_out,
            self.peer_out,
            self.inputs,
            self.settles,
            ratio(self.inputs, self.settles),
            ratio(self.raft_out, self.settles),
            self.syncfs,
            self.syncfs_waited,
            self.gate_share,
            SHARE_STEPS,
            self.refused.describe()
        )
    }
}

/// Bytes this engine handed to disk writes, by stage (plain adds on the
/// write path; printed with the stats and as totals since start).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct DiskBytes {
    /// Raft log segments.
    pub log: u64,
    /// Warm segment appends.
    pub warm: u64,
    /// Whole snapshots.
    pub snapshot_full: u64,
    /// Delta snapshots.
    pub snapshot_delta: u64,
    /// Snapshot side parts (`.sec`).
    pub snapshot_sec: u64,
    /// Move exports.
    pub export: u64,
}

impl DiskBytes {
    /// Add `other`.
    pub fn merge(&mut self, other: &DiskBytes) {
        self.log += other.log;
        self.warm += other.warm;
        self.snapshot_full += other.snapshot_full;
        self.snapshot_delta += other.snapshot_delta;
        self.snapshot_sec += other.snapshot_sec;
        self.export += other.export;
    }

    /// Every stage.
    pub fn total(&self) -> u64 {
        self.log + self.warm + self.snapshot_full + self.snapshot_delta + self.snapshot_sec + self.export
    }

    /// One line, `what` naming the span ("disk" or "disk since start").
    /// Slice and index runs and block files are written by the helper.
    pub fn line(&self, what: &str) -> String {
        format!(
            "{}: write bytes log {} warm {} snapshot_full {} snapshot_delta {} snapshot_sec {} export {} total {}",
            what,
            self.log,
            self.warm,
            self.snapshot_full,
            self.snapshot_delta,
            self.snapshot_sec,
            self.export,
            self.total()
        )
    }
}

/// Where this node's RAM goes, by part, summed over groups (bytes; buffer
/// capacities where known, estimates where marked). Printed with the stats
/// so the parts can be set against the process RSS.
#[derive(Debug, Default)]
pub(crate) struct RamReport {
    parts: Vec<(&'static str, usize)>,
}

impl RamReport {
    /// Add `bytes` to part `name` (parts keep their first-seen order).
    pub fn add(&mut self, name: &'static str, bytes: usize) {
        match self.parts.iter_mut().find(|(n, _)| *n == name) {
            Some((_, b)) => *b = b.saturating_add(bytes),
            None => self.parts.push((name, bytes)),
        }
    }

    /// Bytes of part `name`.
    #[cfg(test)]
    pub fn get(&self, name: &str) -> usize {
        self.parts.iter().find(|(n, _)| *n == name).map_or(0, |(_, b)| *b)
    }

    /// Bytes of every part.
    #[cfg(test)]
    pub fn total(&self) -> usize {
        self.parts.iter().map(|(_, b)| b).sum()
    }

    /// One line: the total, then each part.
    pub fn line(&self) -> String {
        let total = self.parts.iter().fold(0usize, |t, (_, b)| t.saturating_add(*b));
        let mut s = format!("ram: node parts {}", mib(total));
        for (name, bytes) in &self.parts {
            // Writing into a String cannot fail.
            let _ = write!(s, "; {} {}", name, mib(*bytes));
        }
        s
    }
}

/// Bytes as MiB with one decimal.
pub(crate) fn mib(bytes: usize) -> String {
    format!("{:.1} MiB", bytes as f64 / (1u64 << 20) as f64)
}

fn ratio(a: u64, b: u64) -> f64 {
    if b == 0 {
        0.0
    } else {
        a as f64 / b as f64
    }
}

/// Counters of a leader's feed reads (`leader/feed.rs`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct FeedStats {
    /// Parts asked (`CoreRequest::ReadFeed`, one per position), and those
    /// answered at once with nothing new.
    pub parts: u64,
    pub waits: u64,
    /// Answers with no record that still moved the reader's position.
    pub moved: u64,
    /// Segment windows read, and their bytes.
    pub reads: u64,
    pub read_bytes: u64,
    /// Reads of attachments outside their window, and their bytes.
    pub attach_reads: u64,
    pub attach_bytes: u64,
    /// Record bytes the parts answered with (entries and attachments).
    pub sent_bytes: u64,
    /// Parts answered from a step kept in RAM, without a read.
    pub tail_answers: u64,
    /// Scans by why they stopped, in `STOPS` order.
    pub stops: [u64; STOPS.len()],
}

/// The names of `Stop`'s kinds, in `FeedStats::stops` order.
pub(crate) const STOPS: [&str; 8] = ["window end", "budget", "trailer", "restore", "big", "damaged", "stale", "gap"];

impl FeedStats {
    fn merge(&mut self, o: &FeedStats) {
        let pairs = [
            (&mut self.parts, o.parts),
            (&mut self.waits, o.waits),
            (&mut self.moved, o.moved),
            (&mut self.reads, o.reads),
            (&mut self.read_bytes, o.read_bytes),
            (&mut self.attach_reads, o.attach_reads),
            (&mut self.attach_bytes, o.attach_bytes),
            (&mut self.sent_bytes, o.sent_bytes),
            (&mut self.tail_answers, o.tail_answers),
        ];
        for (mine, theirs) in pairs {
            *mine = mine.saturating_add(theirs);
        }
        for (mine, theirs) in self.stops.iter_mut().zip(o.stops) {
            *mine = mine.saturating_add(theirs);
        }
    }

    /// Append the feed's part of a group's stats line, if it was asked.
    fn line(&self, line: &mut String) {
        if self.parts == 0 {
            return;
        }
        // Writing into a String cannot fail.
        let _ = write!(
            line,
            " feed parts {} ({} with nothing new, {} moved without a record) answered from RAM {} reads {} ({} bytes) attachment reads {} ({} bytes) sent {} bytes, scans stopped at",
            self.parts, self.waits, self.moved, self.tail_answers, self.reads, self.read_bytes, self.attach_reads, self.attach_bytes, self.sent_bytes
        );
        for (name, n) in STOPS.iter().zip(self.stops) {
            let _ = write!(line, " {name} {n}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refusals_describe_non_zero_reasons_in_order() {
        let mut r = Refusals::default();
        assert_eq!(r.describe(), "none");
        r.add(Refusal::OutboxCap);
        r.add_n(Refusal::Wait, 3);
        assert_eq!(r.describe(), "wait=3 outbox_cap=1");
        let mut total = Refusals::default();
        total.merge(&r);
        total.merge(&r);
        assert_eq!(total.describe(), "wait=6 outbox_cap=2");
    }

    #[test]
    fn idle_group_has_no_line() {
        assert_eq!(GroupStats::default().line(), None);
    }

    #[test]
    fn group_line_has_ratios_and_merges() {
        let mut a = GroupStats { readies: 4, appends: 2, entries: 6, committed: 6, batches: 2, batch_cmds: 50, ..Default::default() };
        a.refused.add(Refusal::RaftDropped);
        let b = GroupStats { batches: 2, batch_cmds: 30, ..Default::default() };
        a.merge(&b);
        let line = a.line().expect("activity");
        assert!(line.contains("entries 6 (3.0 per append)"), "{}", line);
        assert!(line.contains("commands 80 (20.0 per batch)"), "{}", line);
        assert!(line.contains("refused raft_dropped=1"), "{}", line);
    }

    /// The leader part names how batches closed, and the counts merge.
    #[test]
    fn batch_closes_show_in_a_leaders_line_and_merge() {
        let mut a = GroupStats { leader: true, ..Default::default() };
        a.closed = BatchCloses { idle: 1, window: 2, full: 3, other: 5, idle_split: 6 };
        a.merge(&GroupStats { closed: BatchCloses { idle: 10, idle_split: 1, ..Default::default() }, ..Default::default() });
        let line = a.line().expect("a leader always has a line");
        assert!(line.contains(" batches closed idle 11 window 2 full 3 other 5 (idle split 7) cold reads 0"), "{}", line);
    }

    #[test]
    fn cold_reads_are_counted_by_reads() {
        let mut a = GroupStats::default();
        for (reads, rounds) in [(1, 1), (2, 1), (4, 2), (8, 2), (9, 3), (40, 4)] {
            a.cold_read(reads, rounds);
        }
        let b = GroupStats { reindex_in_flight: 1, reindex_keys: 7, delivery_reads: 12, leader: true, ..Default::default() };
        a.merge(&b);
        a.merge(&GroupStats { delivery_reads: 3, ..Default::default() });
        let line = a.line().expect("activity");
        assert!(line.contains("9+: 2) delivery reads 15 reindex"), "{}", line);
        assert!(line.contains("cold reads 6 (10.7 disk reads and 2.2 rounds each, max 40 reads; by reads 1: 1 2: 1 3-4: 1 5-8: 1 9+: 2)"), "{}", line);
        assert!(line.contains("reindex jobs in flight 1 (7 keys) refused none"), "{}", line);
    }

    /// Skipped sends show only once there are some, and merge.
    #[test]
    fn skipped_sends_show_once_counted() {
        let mut a = GroupStats { batches: 1, ..Default::default() };
        assert!(!a.line().expect("activity").contains("skipped"));
        a.merge(&GroupStats { skipped: 3, ..Default::default() });
        a.merge(&GroupStats { skipped: 2, ..Default::default() });
        assert!(a.line().expect("activity").contains(" skipped sends 5 refused"));
    }

    /// Slice counts show only once there are some, and merge.
    #[test]
    fn slice_counts_show_once_counted() {
        let mut a = GroupStats { batches: 1, ..Default::default() };
        assert!(!a.line().expect("activity").contains("slices"));
        a.merge(&GroupStats { slices: 3, ..Default::default() });
        a.merge(&GroupStats { slices: 2, slice_waits: 1, ..Default::default() });
        assert!(a.line().expect("activity").contains(" slices 5 waited 1 refused"));
    }

    #[test]
    fn leader_parts_only_in_a_leaders_line() {
        let follower = GroupStats { readies: 3, ..Default::default() };
        let line = follower.line().expect("activity");
        assert!(!line.contains("cold reads") && !line.contains("reindex"), "{}", line);
        assert!(line.ends_with("(0.0 per run) refused none"), "{}", line);
        // An idle leader still prints its zeros (it serves reads).
        let leader = GroupStats { leader: true, ..Default::default() };
        let line = leader.line().expect("a leader always has a line");
        assert!(line.contains("cold reads 0 (0.0 disk reads") && line.contains("reindex jobs in flight 0 (0 keys)"), "{}", line);
    }

    #[test]
    fn ram_report_sums_parts_by_name_in_order() {
        let mut r = RamReport::default();
        r.add("state", 3 << 20);
        r.add("raft log", 1 << 20);
        r.add("state", 1 << 20);
        assert_eq!(r.get("state"), 4 << 20);
        assert_eq!(r.line(), "ram: node parts 5.0 MiB; state 4.0 MiB; raft log 1.0 MiB");
        assert_eq!(RamReport::default().line(), "ram: node parts 0.0 MiB");
    }

    #[test]
    fn write_times_split_by_stage_and_merge() {
        let mut a = WriteTimes::default();
        // Decoded at 1 ms, proposed at 3 ms, committed at 10 ms, applied at 10 ms.
        a.record(Mono(1_000_000), Mono(3_000_000), Mono(10_000_000), Mono(10_000_000));
        let mut b = WriteTimes::default();
        b.record(Mono(0), Mono(0), Mono(0), Mono(500_000));
        let mut g = GroupStats { writes: a, ..Default::default() };
        g.merge(&GroupStats { writes: b, ..Default::default() });
        let w = g.writes;
        assert_eq!((w.proposed.max_us(), w.committed.max_us(), w.applied.max_us(), w.total.max_us()), (2_000, 7_000, 500, 9_000));
        assert_eq!(w.total.count(), 2);
        let line = w.line();
        assert!(line.starts_with("writes: decoded->proposed p50 0 p99 2000 max 2000 us (n 2); proposed->committed "), "{}", line);
        assert!(line.ends_with("; total p50 511 p99 9000 max 9000 us (n 2)"), "{}", line);
        // Not part of the group line.
        assert!(!g.line().expect("activity").contains("decoded"));
        assert!(WriteTimes::default().line().contains("total p50 0 p99 0 max 0 us (n 0)"));
    }

    #[test]
    fn disk_bytes_add_up_by_stage() {
        let mut d = DiskBytes { log: 1, warm: 2, snapshot_full: 3, snapshot_delta: 4, snapshot_sec: 5, export: 6 };
        d.merge(&d.clone());
        assert_eq!(d.total(), 42);
        assert_eq!(
            d.line("disk"),
            "disk: write bytes log 2 warm 4 snapshot_full 6 snapshot_delta 8 snapshot_sec 10 export 12 total 42"
        );
    }

    #[test]
    fn node_line_always_printed() {
        let mut n = NodeStats { replies_ok: 7, replies_retry: 2, raft_out: 10, inputs: 12, settles: 4, gate_share: 3, ..Default::default() };
        assert!(n.line().contains("replies ok 7 retry_later 2"));
        assert!(n.line().contains("inputs 12 settles 4 (3.0 inputs and 2.5 raft msgs per settle)"), "{}", n.line());
        assert!(n.line().ends_with("gate share 3/16; refused before a group none"), "{}", n.line());
        n.syncfs = 4;
        n.syncfs_waited = 1;
        assert!(n.line().contains("periodic syncfs 4 (timer waited for a running one 1)"), "{}", n.line());
        n.refused.add(Refusal::ClientInflight);
        assert!(n.line().ends_with("client_inflight=1"));
    }
}
