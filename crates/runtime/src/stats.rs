//! Counters of the io_uring loop, printed at info level every
//! [`STATS_INTERVAL_MS`] (and then reset), so a benchmark shows where the
//! work goes: operations per kind and subsystem with their latency, how
//! much each wait reaps, how long the loop stays busy, and the slowest
//! single input; for client connections, how long their bytes wait in the
//! loop on the way in and out.

use plinth_core::io::{tag, Input};
use plinth_core::Hist;
use std::fmt::Write as _;
use std::io;

/// How often the counters are printed and reset.
pub const STATS_INTERVAL_MS: u64 = 10_000;

/// Something that can add its own counter lines to the periodic report.
pub trait StatsSource {
    /// Lines describing the interval since the last call; resets them.
    fn stats_lines(&mut self) -> Vec<String>;
}

/// Print counter lines to `to` (stderr) with one write. The loop waits for
/// it, and an engine of 10,000 groups has a line for each: `eprintln!` makes
/// three system calls per line.
pub fn print_stats(mut to: impl io::Write, lines: &[String]) {
    let mut text = String::new();
    for line in lines {
        text.push_str("INFO stats ");
        text.push_str(line);
        text.push('\n');
    }
    // Counters nobody can read are no reason to stop.
    let _ = to.write_all(text.as_bytes());
}

/// The kind of one io_uring operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpKind {
    /// `accept`.
    Accept,
    /// `connect`.
    Connect,
    /// `recv` on a connection.
    Recv,
    /// `sendmsg` on a connection.
    Send,
    /// A poll for room on a connection whose socket was full.
    SendPoll,
    /// `openat` of a file.
    Open,
    /// `write` to a file.
    Write,
    /// `fdatasync` of a file.
    Fsync,
    /// `fallocate` (keep size) of a file.
    Allocate,
    /// `read` from a file.
    Read,
    /// `unlinkat`.
    Unlink,
    /// `renameat`.
    Rename,
    /// `openat` of a directory (before its sync).
    DirOpen,
    /// `fsync` of a directory.
    DirSync,
    /// `syncfs` of the data directory's filesystem (periodic sync), from
    /// issue to the sync thread's answer.
    Syncfs,
}

const KINDS: usize = 15;

impl OpKind {
    const ALL: [OpKind; KINDS] = [
        OpKind::Accept,
        OpKind::Connect,
        OpKind::Recv,
        OpKind::Send,
        OpKind::SendPoll,
        OpKind::Open,
        OpKind::Write,
        OpKind::Fsync,
        OpKind::Allocate,
        OpKind::Read,
        OpKind::Unlink,
        OpKind::Rename,
        OpKind::DirOpen,
        OpKind::DirSync,
        OpKind::Syncfs,
    ];

    fn name(self) -> &'static str {
        match self {
            OpKind::Accept => "accept",
            OpKind::Connect => "connect",
            OpKind::Recv => "recv",
            OpKind::Send => "send",
            OpKind::SendPoll => "send poll",
            OpKind::Open => "open",
            OpKind::Write => "write",
            OpKind::Fsync => "fsync",
            OpKind::Allocate => "allocate",
            OpKind::Read => "read",
            OpKind::Unlink => "unlink",
            OpKind::Rename => "rename",
            OpKind::DirOpen => "diropen",
            OpKind::DirSync => "dirsync",
            OpKind::Syncfs => "syncfs",
        }
    }

    /// True if a positive result is a byte count.
    fn moves_bytes(self) -> bool {
        matches!(self, OpKind::Recv | OpKind::Send | OpKind::Write | OpKind::Read)
    }
}

/// Token tags 1..=8 have their own slot; 0 is "no token" (sockets) or an
/// unknown tag.
const TAGS: usize = 9;

fn tag_slot(t: u16) -> usize {
    let i = usize::from(t);
    if i < TAGS {
        i
    } else {
        0
    }
}

fn tag_name(slot: usize) -> &'static str {
    match u16::try_from(slot).unwrap_or(0) {
        tag::LOG => "log",
        tag::WARM => "warm",
        tag::SNAPSHOT => "snapshot",
        tag::MOVE => "move",
        tag::QUERY => "query",
        tag::TIMER => "timer",
        tag::CONNECT => "connect",
        tag::META => "meta",
        _ => "-",
    }
}

/// Counters of one (operation kind, token tag) pair.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OpCounts {
    /// Operations pushed to the ring (a partial write/read/send that is
    /// continued counts again).
    pub submitted: u64,
    /// Completions reaped.
    pub completed: u64,
    /// Completions with a negative result.
    pub failed: u64,
    /// Bytes moved (recv, send, read, write).
    pub bytes: u64,
    /// Sum of submit-to-reap times.
    pub latency_ns_sum: u64,
    /// Longest submit-to-reap time.
    pub latency_ns_max: u64,
    /// Pushed and not yet reaped (not reset).
    pub in_flight: u64,
    /// Most in flight at once during the interval.
    pub in_flight_max: u64,
}

impl OpCounts {
    fn active(&self) -> bool {
        self.submitted > 0 || self.completed > 0 || self.in_flight > 0
    }
}

/// What one `handle` call was for (to name the slowest).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InputKey {
    /// Input variant.
    pub kind: &'static str,
    /// Token tag (0 if the input has no token).
    pub tag: u16,
    /// Token group (0 if none).
    pub group: u64,
}

impl InputKey {
    /// Describe an input without keeping it.
    pub fn of(input: &Input) -> Self {
        let (kind, token) = match input {
            Input::Start => ("start", None),
            Input::Accepted { .. } => ("accepted", None),
            Input::Connected { token, .. } => ("connected", Some(token)),
            Input::ConnectFailed { token } => ("connect_failed", Some(token)),
            Input::Received { .. } => ("received", None),
            Input::Closed { .. } => ("closed", None),
            Input::Opened { token, .. } => ("opened", Some(token)),
            Input::Written { token, .. } => ("written", Some(token)),
            Input::Synced { token, .. } => ("synced", Some(token)),
            Input::Allocated { token, .. } => ("allocated", Some(token)),
            Input::Read { token, .. } => ("read", Some(token)),
            Input::Listed { token, .. } => ("listed", Some(token)),
            Input::Done { token, .. } => ("done", Some(token)),
            Input::Timer { token } => ("timer", Some(token)),
            Input::Load { .. } => ("load", None),
        };
        InputKey { kind, tag: token.map_or(0, |t| t.tag), group: token.map_or(0, |t| t.group) }
    }
}

/// `a / b`, zero when `b` is zero.
fn ratio(a: u64, b: u64) -> f64 {
    if b == 0 {
        0.0
    } else {
        a as f64 / b as f64
    }
}

/// The loop's counters.
pub struct LoopStats {
    ops: [[OpCounts; TAGS]; KINDS],
    iterations: u64,
    waits: u64,
    reaped: u64,
    reaped_max: u64,
    inputs: u64,
    inputs_since_wait: u64,
    inputs_per_wait_max: u64,
    handle_ns_sum: u64,
    /// Spare-time slices (`Machine::idle`) and their time.
    idles: u64,
    idle_ns_sum: u64,
    slowest: Option<(u64, InputKey)>,
    busy_ns_max: u64,
    timer_late_ns_max: u64,
    send_ops: u64,
    send_frames: u64,
    send_bytes: u64,
    /// `io_uring_enter` calls (one per wait, plus submits of a full queue).
    enters: u64,
    /// Entries pushed to the submission queue.
    sqes: u64,
    /// Sends that found the socket full (a short send or `EAGAIN`) and
    /// waited for room with a poll. A send never goes to an io-wq worker.
    send_would_block: u64,
    /// `SendBulk` buffers dropped at the send queue cap.
    bulk_dropped: u64,
    /// Receive completions (one per multishot `recv` result).
    recv_cqes: u64,
    /// Multishot receives armed again after they ended (mostly: the
    /// receive ring ran out of buffers).
    recv_rearms: u64,
    /// File reads answered from the page cache inline (`RWF_NOWAIT`).
    reads_cached: u64,
    /// File reads that missed the page cache (asked again to read the disk).
    reads_disk: u64,
    /// File reads on a memory filesystem, copied by the loop itself.
    reads_inline: u64,
    /// Heap allocations in the process this interval (feature
    /// `alloc-count`; `None` without it).
    allocs: Option<u64>,
    /// Time between waits (handling, submitting, reaping).
    busy_ns_sum: u64,
    /// The same per turn: a completion that arrives during a turn waits
    /// in the kernel's queue up to its length.
    busy_turns: Hist,
    /// Time inside the waiting `io_uring_enter` (sleep, plus the kernel's
    /// inline work on the submitted entries).
    enter_ns_sum: u64,
    /// Client receives: from the wait that reaped one to the start of its
    /// `handle` call.
    turn_lag: Hist,
    /// Client sends: from the start of the `handle` call that queued the
    /// oldest unsent buffer to the start of the `sendmsg` carrying it.
    send_wait: Hist,
    /// Receive completions of client connections that carried bytes.
    client_recvs: u64,
    /// Of those, the ones that filled the whole buffer (more bytes may
    /// have been waiting in the socket).
    client_recvs_full: u64,
    /// Most bytes of one of them.
    client_recv_max: usize,
}

impl Default for LoopStats {
    fn default() -> Self {
        Self::new()
    }
}

impl LoopStats {
    /// All zero.
    pub fn new() -> Self {
        Self {
            ops: [[OpCounts::default(); TAGS]; KINDS],
            iterations: 0,
            waits: 0,
            reaped: 0,
            reaped_max: 0,
            inputs: 0,
            inputs_since_wait: 0,
            inputs_per_wait_max: 0,
            handle_ns_sum: 0,
            idles: 0,
            idle_ns_sum: 0,
            slowest: None,
            busy_ns_max: 0,
            timer_late_ns_max: 0,
            send_ops: 0,
            send_frames: 0,
            send_bytes: 0,
            enters: 0,
            sqes: 0,
            send_would_block: 0,
            bulk_dropped: 0,
            recv_cqes: 0,
            recv_rearms: 0,
            reads_cached: 0,
            reads_disk: 0,
            reads_inline: 0,
            allocs: None,
            busy_ns_sum: 0,
            busy_turns: Hist::default(),
            enter_ns_sum: 0,
            turn_lag: Hist::default(),
            send_wait: Hist::default(),
            client_recvs: 0,
            client_recvs_full: 0,
            client_recv_max: 0,
        }
    }

    fn slot(&mut self, kind: OpKind, t: u16) -> &mut OpCounts {
        &mut self.ops[kind as usize][tag_slot(t)]
    }

    /// The counters of one pair.
    #[cfg(test)]
    pub fn op(&self, kind: OpKind, t: u16) -> OpCounts {
        self.ops[kind as usize][tag_slot(t)]
    }

    /// One pass of the loop.
    pub fn iteration(&mut self) {
        self.iterations += 1;
    }

    /// An operation was pushed to the ring.
    pub fn submitted(&mut self, kind: OpKind, t: u16) {
        self.sqes += 1;
        let c = self.slot(kind, t);
        c.submitted += 1;
        c.in_flight += 1;
        c.in_flight_max = c.in_flight_max.max(c.in_flight);
    }

    /// An operation's completion was reaped `latency_ns` after its submit.
    pub fn completed(&mut self, kind: OpKind, t: u16, latency_ns: u64, result: i32) {
        self.finish(kind, t, latency_ns, result, false);
    }

    /// One intermediate completion of a multishot operation (`more` is set:
    /// the operation stays in flight).
    pub fn completed_more(&mut self, kind: OpKind, t: u16, latency_ns: u64, result: i32) {
        self.finish(kind, t, latency_ns, result, true);
    }

    fn finish(&mut self, kind: OpKind, t: u16, latency_ns: u64, result: i32, more: bool) {
        let c = self.slot(kind, t);
        c.completed += 1;
        if !more {
            c.in_flight = c.in_flight.saturating_sub(1);
        }
        c.latency_ns_sum = c.latency_ns_sum.saturating_add(latency_ns);
        c.latency_ns_max = c.latency_ns_max.max(latency_ns);
        if result < 0 {
            c.failed += 1;
        } else if kind.moves_bytes() {
            c.bytes = c.bytes.saturating_add(u64::from(result.unsigned_abs()));
        }
    }

    /// One input was handled (machine call plus executing its outputs).
    pub fn handled(&mut self, key: InputKey, ns: u64) {
        self.inputs += 1;
        self.inputs_since_wait += 1;
        self.handle_ns_sum = self.handle_ns_sum.saturating_add(ns);
        if self.slowest.is_none_or(|(worst, _)| ns > worst) {
            self.slowest = Some((ns, key));
        }
    }

    /// One spare-time slice took `ns`.
    pub fn idle(&mut self, ns: u64) {
        self.idles += 1;
        self.idle_ns_sum = self.idle_ns_sum.saturating_add(ns);
    }

    /// The loop is about to submit and wait, after `busy_ns` of work since
    /// the last wait returned.
    pub fn waiting(&mut self, busy_ns: u64) {
        self.waits += 1;
        self.busy_ns_sum = self.busy_ns_sum.saturating_add(busy_ns);
        self.busy_turns.record_ns(busy_ns);
        self.busy_ns_max = self.busy_ns_max.max(busy_ns);
        self.inputs_per_wait_max = self.inputs_per_wait_max.max(self.inputs_since_wait);
        self.inputs_since_wait = 0;
    }

    /// The wait returned after `ns` inside `io_uring_enter`.
    pub fn woke(&mut self, ns: u64) {
        self.enter_ns_sum = self.enter_ns_sum.saturating_add(ns);
    }

    /// A client's received bytes reached the machine `ns` after the wait
    /// that reaped them returned.
    pub fn turn_lag(&mut self, ns: u64) {
        self.turn_lag.record_ns(ns);
    }

    /// A client's `sendmsg` starts; its oldest buffer was queued `ns` ago.
    pub fn send_wait(&mut self, ns: u64) {
        self.send_wait.record_ns(ns);
    }

    /// A client receive completion of `bytes`; `full`: it filled its buffer.
    pub fn client_received(&mut self, bytes: usize, full: bool) {
        self.client_recvs += 1;
        self.client_recvs_full += u64::from(full);
        self.client_recv_max = self.client_recv_max.max(bytes);
    }

    /// One reap found `n` completions.
    pub fn reaped(&mut self, n: u64) {
        self.reaped += n;
        self.reaped_max = self.reaped_max.max(n);
    }

    /// A timer fired `late_ns` after its due time.
    pub fn timer_late(&mut self, late_ns: u64) {
        self.timer_late_ns_max = self.timer_late_ns_max.max(late_ns);
    }

    /// One `send` operation carrying `frames` queued buffers, `bytes` long.
    pub fn send_started(&mut self, frames: usize, bytes: usize) {
        self.send_ops += 1;
        self.send_frames += frames as u64;
        self.send_bytes += bytes as u64;
    }

    /// A send found the socket full and now waits for room.
    pub fn send_would_block(&mut self) {
        self.send_would_block += 1;
    }

    /// A `SendBulk` buffer was dropped at the send queue cap.
    pub fn bulk_dropped(&mut self) {
        self.bulk_dropped += 1;
    }

    /// `SendBulk` buffers dropped this interval.
    #[cfg(test)]
    pub fn bulk_drops(&self) -> u64 {
        self.bulk_dropped
    }

    /// One receive completion.
    pub fn received(&mut self) {
        self.recv_cqes += 1;
    }

    /// A multishot receive was armed again.
    pub fn recv_rearmed(&mut self) {
        self.recv_rearms += 1;
    }

    /// A file read step was answered from the page cache inline.
    pub fn read_cached(&mut self) {
        self.reads_cached += 1;
    }

    /// A file read missed the page cache (asked again for a worker).
    pub fn read_disk(&mut self) {
        self.reads_disk += 1;
    }

    /// A file read on a memory filesystem, done by the loop.
    pub fn read_inline(&mut self) {
        self.reads_inline += 1;
    }

    /// `n` heap allocations this interval (feature `alloc-count`).
    pub fn allocated(&mut self, n: u64) {
        self.allocs = Some(n);
    }

    /// File reads (cached, disk, inline), this interval.
    #[cfg(test)]
    pub fn reads(&self) -> (u64, u64, u64) {
        (self.reads_cached, self.reads_disk, self.reads_inline)
    }

    /// `sendmsg` operations started, this interval.
    #[cfg(test)]
    pub fn send_ops(&self) -> u64 {
        self.send_ops
    }

    /// Receive completions since the last report (tests).
    #[cfg(test)]
    pub fn receives(&self) -> u64 {
        self.recv_cqes
    }

    /// Sends that waited for room, this interval.
    #[cfg(test)]
    pub fn would_block(&self) -> u64 {
        self.send_would_block
    }

    /// Receives armed again, this interval.
    #[cfg(test)]
    pub fn rearms(&self) -> u64 {
        self.recv_rearms
    }

    /// Client receives with bytes, the most bytes of one, turn lags and
    /// send waits recorded, this interval.
    #[cfg(test)]
    pub fn client_counts(&self) -> (u64, usize, u64, u64) {
        (self.client_recvs, self.client_recv_max, self.turn_lag.count(), self.send_wait.count())
    }

    /// One `io_uring_enter` system call.
    pub fn entered(&mut self) {
        self.enters += 1;
    }

    /// The line on client connections and the loop's busy share.
    fn client_line(&self) -> String {
        let total = self.busy_ns_sum.saturating_add(self.enter_ns_sum);
        format!(
            "clients: turn lag {}; reply send wait {}; loop busy {:.1}% ({} ms busy, {} ms in io_uring_enter), busy turns {}; recv completions {}, {} filled the whole buffer, max {} bytes",
            self.turn_lag.describe(),
            self.send_wait.describe(),
            100.0 * ratio(self.busy_ns_sum, total),
            self.busy_ns_sum / 1_000_000,
            self.enter_ns_sum / 1_000_000,
            self.busy_turns.describe(),
            self.client_recvs,
            self.client_recvs_full,
            self.client_recv_max
        )
    }

    /// Report lines for the interval, then reset (operations in flight are
    /// kept). `iowq` is the io-wq worker limits (bounded, unbounded) and
    /// `workers` the live io-wq worker threads of the process, if known.
    pub fn report(&mut self, iowq: Option<[u32; 2]>, workers: Option<usize>) -> Vec<String> {
        let mut lines = Vec::new();
        let mut l = format!(
            "loop: iterations {} waits {} completions {} (max {} per wait) inputs {} (max {} between waits, {:.1} per turn) handle {} us total",
            self.iterations,
            self.waits,
            self.reaped,
            self.reaped_max,
            self.inputs,
            self.inputs_per_wait_max,
            ratio(self.inputs, self.iterations),
            self.handle_ns_sum / 1_000
        );
        if self.idles > 0 {
            // Writing into a String cannot fail.
            let _ = write!(l, ", spare-time slices {} ({} us)", self.idles, self.idle_ns_sum / 1_000);
        }
        if let Some((ns, k)) = self.slowest {
            // Writing into a String cannot fail.
            let _ = write!(l, ", slowest input {} us ({} tag {} group {})", ns / 1_000, k.kind, tag_name(tag_slot(k.tag)), k.group);
        }
        let _ = write!(
            l,
            ", longest busy stretch {} us, latest timer {} us late, send ops {} carrying {} frames and {} bytes ({} per send), io_uring_enter {} ({:.1} per turn, {:.1} SQEs each)",
            self.busy_ns_max / 1_000,
            self.timer_late_ns_max / 1_000,
            self.send_ops,
            self.send_frames,
            self.send_bytes,
            self.send_bytes.checked_div(self.send_ops).unwrap_or(0),
            self.enters,
            ratio(self.enters, self.iterations),
            ratio(self.sqes, self.enters)
        );
        let _ = write!(
            l,
            ", sends {:.2} per turn, {} would block, {} bulk buffers dropped at the queue cap, recv completions {} ({:.1} per enter, {} re-armed)",
            ratio(self.send_ops, self.iterations),
            self.send_would_block,
            self.bulk_dropped,
            self.recv_cqes,
            ratio(self.recv_cqes, self.enters),
            self.recv_rearms
        );
        let _ = write!(
            l,
            ", file reads {} from page cache inline, {} from disk, {} inline on a memory fs",
            self.reads_cached, self.reads_disk, self.reads_inline
        );
        if let Some(n) = self.allocs {
            let _ = write!(l, ", allocations {} ({:.1} per input)", n, ratio(n, self.inputs));
        }
        if let Some(n) = workers {
            let _ = write!(l, ", io-wq threads {}", n);
        }
        if let Some([b, u]) = iowq {
            let _ = write!(l, ", io-wq limits bounded {} unbounded {}", b, u);
        }
        lines.push(l);
        lines.push(self.client_line());
        for kind in OpKind::ALL {
            for slot in 0..TAGS {
                let c = &mut self.ops[kind as usize][slot];
                if !c.active() {
                    continue;
                }
                let avg_us = c.latency_ns_sum.checked_div(c.completed).unwrap_or(0) / 1_000;
                lines.push(format!(
                    "op {} {}: submitted {} completed {} failed {} bytes {} latency avg {} us max {} us, in flight {} (max {})",
                    kind.name(),
                    tag_name(slot),
                    c.submitted,
                    c.completed,
                    c.failed,
                    c.bytes,
                    avg_us,
                    c.latency_ns_max / 1_000,
                    c.in_flight,
                    c.in_flight_max
                ));
                *c = OpCounts { in_flight: c.in_flight, in_flight_max: c.in_flight, ..OpCounts::default() };
            }
        }
        let ops = self.ops;
        *self = LoopStats { ops, ..LoopStats::new() };
        lines
    }
}

/// The process's resident memory (`/proc/self/status`), in bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Rss {
    /// `VmRSS`.
    pub total: u64,
    /// `RssAnon` (heap, stacks, anonymous maps).
    pub anon: u64,
    /// `RssFile` (mapped files, the binary).
    pub file: u64,
}

/// Read `VmRSS`, `RssAnon` and `RssFile` (kB) out of `/proc/self/status`
/// text; `None` if `VmRSS` is missing.
pub fn parse_rss(status: &str) -> Option<Rss> {
    let field = |name: &str| -> Option<u64> {
        let line = status.lines().find(|l| l.starts_with(name))?;
        let kb = line.get(name.len()..)?.trim().trim_end_matches("kB").trim();
        kb.parse::<u64>().ok().map(|k| k.saturating_mul(1024))
    };
    Some(Rss { total: field("VmRSS:")?, anon: field("RssAnon:").unwrap_or(0), file: field("RssFile:").unwrap_or(0) })
}

/// Totals of the global allocator, in bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// A build makes only its own allocator's variant (outside tests).
#[allow(dead_code)]
pub enum MallocTotals {
    /// glibc malloc (`mallinfo2`).
    Glibc {
        /// Allocated and in use (arena chunks plus mmapped chunks).
        in_use: usize,
        /// Free inside the arenas (held from the OS, not in use).
        free: usize,
        /// Of `in_use`, in chunks mmapped one by one (large allocations).
        mmapped: usize,
    },
    /// mimalloc (`mi_process_info`).
    Mimalloc {
        /// Committed from the OS now (in use plus free pages it keeps).
        committed: usize,
        /// The most committed so far.
        peak_committed: usize,
    },
}

/// Bytes the executor holds in its own buffers (capacities).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Buffers {
    /// The receive buffer ring (all buffers, free or holding bytes).
    pub recv: usize,
    /// Sends queued per connection, not started.
    pub send_queued: usize,
    /// Sends in flight.
    pub send_in_flight: usize,
    /// File writes and reads in flight.
    pub file_io: usize,
    /// Inputs queued for the machine (received bytes, read results).
    pub inputs: usize,
}

/// The allocator this binary was built with.
pub const ALLOCATOR: &str = if cfg!(feature = "mimalloc") { "mimalloc" } else { "system (glibc malloc)" };

fn mib(bytes: u64) -> String {
    format!("{:.1} MiB", bytes as f64 / (1u64 << 20) as f64)
}

/// The memory line: RSS, the allocator's totals and the executor's
/// buffers (the node's parts follow in its own `ram:` line).
pub fn memory_line(rss: Option<Rss>, malloc: Option<MallocTotals>, b: &Buffers) -> String {
    let mut l = String::from("memory:");
    match rss {
        Some(r) => {
            let _ = write!(l, " rss {} (anon {}, file {})", mib(r.total), mib(r.anon), mib(r.file));
        }
        None => l.push_str(" rss unknown"),
    }
    let _ = write!(l, "; allocator {}", ALLOCATOR);
    match malloc {
        Some(MallocTotals::Glibc { in_use, free, mmapped }) => {
            let _ = write!(l, ", malloc in use {} (mmapped {}), free in arenas {}", mib(in_use as u64), mib(mmapped as u64), mib(free as u64));
        }
        Some(MallocTotals::Mimalloc { committed, peak_committed }) => {
            let _ = write!(l, ", committed {} (peak {})", mib(committed as u64), mib(peak_committed as u64));
        }
        None => {}
    }
    let _ = write!(
        l,
        "; runtime buffers: recv ring {}, sends queued {} in flight {}, file io {}, inputs {}",
        mib(b.recv as u64),
        mib(b.send_queued as u64),
        mib(b.send_in_flight as u64),
        mib(b.file_io as u64),
        mib(b.inputs as u64)
    );
    l
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::io::Token;

    #[test]
    fn rss_is_parsed_from_proc_status() {
        let status = "Name:\tengine\nVmRSS:\t   2048 kB\nRssAnon:\t    1024 kB\nRssFile:\t  512 kB\n";
        assert_eq!(parse_rss(status), Some(Rss { total: 2 << 20, anon: 1 << 20, file: 512 << 10 }));
        assert_eq!(parse_rss("Name:\tx\n"), None);
        assert_eq!(parse_rss("VmRSS:\t10 kB\n"), Some(Rss { total: 10 << 10, anon: 0, file: 0 }));
    }

    #[test]
    fn memory_line_names_every_part() {
        let b = Buffers { recv: 1 << 20, inputs: 3 << 20, ..Default::default() };
        let m = MallocTotals::Glibc { in_use: 5 << 20, free: 1 << 19, mmapped: 1 << 20 };
        let l = memory_line(Some(Rss { total: 10 << 20, anon: 8 << 20, file: 2 << 20 }), Some(m), &b);
        assert!(l.starts_with("memory: rss 10.0 MiB (anon 8.0 MiB, file 2.0 MiB); allocator "), "{}", l);
        assert!(l.contains("malloc in use 5.0 MiB (mmapped 1.0 MiB), free in arenas 0.5 MiB"), "{}", l);
        assert!(l.ends_with("recv ring 1.0 MiB, sends queued 0.0 MiB in flight 0.0 MiB, file io 0.0 MiB, inputs 3.0 MiB"), "{}", l);
        assert!(memory_line(None, None, &Buffers::default()).starts_with("memory: rss unknown; allocator"));
        let mi = MallocTotals::Mimalloc { committed: 3 << 20, peak_committed: 4 << 20 };
        assert!(memory_line(None, Some(mi), &b).contains(", committed 3.0 MiB (peak 4.0 MiB); runtime buffers"));
    }

    #[test]
    fn a_syncfs_has_its_own_op_line() {
        let mut s = LoopStats::new();
        s.submitted(OpKind::Syncfs, tag::LOG);
        s.completed(OpKind::Syncfs, tag::LOG, 2_000_000, 8);
        let lines = s.report(None, None);
        let l = lines.iter().find(|l| l.starts_with("op syncfs ")).expect("a syncfs line");
        assert!(l.contains("submitted 1 completed 1 failed 0 bytes 0 latency avg 2000 us"), "{l}");
    }

    #[test]
    fn ops_count_latency_bytes_and_in_flight() {
        let mut s = LoopStats::new();
        s.submitted(OpKind::Write, tag::LOG);
        s.submitted(OpKind::Write, tag::LOG);
        s.submitted(OpKind::Fsync, tag::LOG);
        s.completed(OpKind::Write, tag::LOG, 3_000, 4_096);
        s.completed(OpKind::Write, tag::LOG, 1_000, -5);
        let w = s.op(OpKind::Write, tag::LOG);
        assert_eq!((w.submitted, w.completed, w.failed, w.bytes), (2, 2, 1, 4_096));
        assert_eq!((w.latency_ns_sum, w.latency_ns_max, w.in_flight, w.in_flight_max), (4_000, 3_000, 0, 2));
        // An open's result is a descriptor, not bytes.
        s.submitted(OpKind::Open, tag::QUERY);
        s.completed(OpKind::Open, tag::QUERY, 10, 7);
        assert_eq!(s.op(OpKind::Open, tag::QUERY).bytes, 0);
        // Unknown tags share slot 0 with sockets.
        s.submitted(OpKind::Recv, 999);
        assert_eq!(s.op(OpKind::Recv, 0).submitted, 1);
        s.completed_more(OpKind::Recv, 0, 500, 128);
        let r = s.op(OpKind::Recv, 0);
        assert_eq!((r.completed, r.bytes, r.in_flight), (1, 128, 1));
    }

    /// Stderr is not buffered: every write is a system call the loop waits
    /// for.
    #[test]
    fn a_report_goes_out_in_one_write() {
        struct Writes(Vec<Vec<u8>>);
        impl io::Write for Writes {
            fn write(&mut self, data: &[u8]) -> io::Result<usize> {
                self.0.push(data.to_vec());
                Ok(data.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let mut to = Writes(Vec::new());
        print_stats(&mut to, &["loop: a".into(), "group 7: b".into()]);
        assert_eq!(to.0.concat(), b"INFO stats loop: a\nINFO stats group 7: b\n");
        assert_eq!(to.0.len(), 1, "writes");
        print_stats(&mut to, &[]);
        assert_eq!(to.0.len(), 1, "no lines, no write");
    }

    #[test]
    fn report_names_ops_and_keeps_in_flight() {
        let mut s = LoopStats::new();
        s.submitted(OpKind::Fsync, tag::LOG);
        s.submitted(OpKind::Read, tag::QUERY);
        s.completed(OpKind::Read, tag::QUERY, 2_000_000, 100);
        let lines = s.report(Some([8, 4]), Some(2));
        assert!(lines[0].starts_with("loop: "), "{:?}", lines);
        assert!(lines[0].ends_with("io-wq threads 2, io-wq limits bounded 8 unbounded 4"), "{:?}", lines);
        assert!(lines.iter().any(|l| l.starts_with("op fsync log: submitted 1 completed 0") && l.ends_with("in flight 1 (max 1)")), "{:?}", lines);
        assert!(lines.iter().any(|l| l.starts_with("op read query:") && l.contains("latency avg 2000 us max 2000 us")), "{:?}", lines);
        assert!(lines[1].starts_with("clients: "), "{:?}", lines);
        // Next interval: the fsync still in flight shows, the read is gone.
        let next = s.report(None, None);
        assert_eq!(next.len(), 3, "{:?}", next);
        assert!(next[2].starts_with("op fsync log: submitted 0 completed 0") && next[2].ends_with("in flight 1 (max 1)"), "{:?}", next);
        s.completed(OpKind::Fsync, tag::LOG, 5, 0);
        assert_eq!(s.report(None, None).len(), 3, "completed this interval");
        assert_eq!(s.report(None, None).len(), 2, "idle: only the loop and client lines");
    }

    #[test]
    fn client_line_has_lags_busy_share_and_receives() {
        let mut s = LoopStats::new();
        s.waiting(3_000_000);
        s.woke(1_000_000);
        s.waiting(0);
        s.turn_lag(2_000_000);
        s.send_wait(40_000);
        s.client_received(100, false);
        s.client_received(16_384, true);
        let line = s.report(None, None).remove(1);
        assert_eq!(
            line,
            "clients: turn lag p50 2000 p99 2000 max 2000 us (n 1); reply send wait p50 40 p99 40 max 40 us (n 1); loop busy 75.0% (3 ms busy, 1 ms in io_uring_enter), busy turns p50 0 p99 3000 max 3000 us (n 2); recv completions 2, 1 filled the whole buffer, max 16384 bytes"
        );
        // Reset with the rest; an idle loop is 0 % busy.
        let idle = s.report(None, None).remove(1);
        assert!(idle.contains("turn lag p50 0 p99 0 max 0 us (n 0)") && idle.contains("loop busy 0.0% (0 ms busy"), "{}", idle);
        assert!(idle.ends_with("recv completions 0, 0 filled the whole buffer, max 0 bytes"), "{}", idle);
    }

    #[test]
    fn loop_counters_and_slowest_input() {
        let mut s = LoopStats::new();
        s.iteration();
        let timer = InputKey::of(&Input::Timer { token: Token { tag: tag::LOG, group: 3, seq: 1 } });
        assert_eq!(timer, InputKey { kind: "timer", tag: tag::LOG, group: 3 });
        s.handled(InputKey::of(&Input::Start), 5_000);
        s.handled(timer, 9_000_000);
        s.handled(InputKey::of(&Input::Start), 7_000);
        s.waiting(12_000_000);
        s.handled(InputKey::of(&Input::Start), 1_000);
        s.waiting(1_000);
        s.reaped(3);
        s.reaped(1);
        s.timer_late(4_000_000);
        s.send_started(5, 700);
        s.send_started(1, 100);
        s.entered();
        s.entered();
        s.send_would_block();
        s.bulk_dropped();
        s.bulk_dropped();
        assert_eq!(s.bulk_drops(), 2);
        s.received();
        s.received();
        s.received();
        s.recv_rearmed();
        s.read_cached();
        s.read_cached();
        s.read_disk();
        s.read_inline();
        assert_eq!(s.reads(), (2, 1, 1));
        assert_eq!((s.would_block(), s.rearms()), (1, 1));
        s.submitted(OpKind::Send, tag::LOG);
        s.completed(OpKind::Send, tag::LOG, 1_000, 100);
        s.allocated(10);
        let line = s.report(None, None).remove(0);
        assert!(line.contains(", allocations 10 (2.5 per input)"), "{}", line);
        assert!(line.contains("iterations 1 waits 2 completions 4 (max 3 per wait) inputs 4 (max 3 between waits, 4.0 per turn)"), "{}", line);
        assert!(line.contains("slowest input 9000 us (timer tag log group 3)"), "{}", line);
        assert!(line.contains("longest busy stretch 12000 us, latest timer 4000 us late, send ops 2 carrying 6 frames and 800 bytes (400 per send), io_uring_enter 2 (2.0 per turn, 0.5 SQEs each), sends 2.00 per turn, 1 would block, 2 bulk buffers dropped at the queue cap, recv completions 3 (1.5 per enter, 1 re-armed), file reads 2 from page cache inline, 1 from disk, 1 inline on a memory fs"), "{}", line);
        let empty = s.report(None, None).remove(0);
        assert!(empty.contains("iterations 0 waits 0 completions 0"), "{}", empty);
        assert_eq!(s.bulk_drops(), 0, "reset with the report");
        assert!(!empty.contains("slowest") && !empty.contains("allocations"), "{}", empty);
    }
}
