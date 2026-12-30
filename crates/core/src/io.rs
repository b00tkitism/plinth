//! The sans-IO boundary.
//!
//! The engine process is a pure state machine: it receives [`Input`]s and
//! emits [`Output`]s. `plinth-runtime` executes outputs with io_uring;
//! `plinth-sim` executes them against a simulated disk, network and clock.
//! Nothing in the engine reads a clock, a file or a socket directly.

use crate::Mono;

/// Identifies one pending operation. The runtime returns it unchanged.
///
/// `tag` says which subsystem owns it (see the `tag` module), `group` which
/// Raft group (0 if none), `seq` is unique per (tag, group) and never reused
/// while the process lives.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Token {
    /// Owning subsystem.
    pub tag: u16,
    /// Group, or 0.
    pub group: u64,
    /// Unique sequence.
    pub seq: u64,
}

/// Token tags. Each subsystem owns exactly one.
pub mod tag {
    /// Raft log files.
    pub const LOG: u16 = 1;
    /// Warm segment files.
    pub const WARM: u16 = 2;
    /// Snapshot files.
    pub const SNAPSHOT: u16 = 3;
    /// Move export/import files.
    pub const MOVE: u16 = 4;
    /// Disk reads for queries.
    pub const QUERY: u16 = 5;
    /// Timers.
    pub const TIMER: u16 = 6;
    /// Outgoing connections.
    pub const CONNECT: u16 = 7;
    /// Directory and metadata files (hard state, markers).
    pub const META: u16 = 8;
}

/// An open connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ConnId(pub u64);

/// An open file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FileId(pub u64);

/// Which listener accepted a connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Listener {
    /// Clients (the application).
    Client,
    /// Other engine processes.
    Peer,
    /// The local helper process.
    Control,
}

/// An IO failure. Disk write/sync failures are fatal by design.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IoError {
    /// The file or directory does not exist.
    NotFound,
    /// The disk is full.
    NoSpace,
    /// Any other error, with errno.
    Os(i32),
}

/// Something that happened.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Input {
    /// Sent once at start, before anything else.
    Start,
    /// A connection was accepted.
    Accepted {
        /// The connection.
        conn: ConnId,
        /// Which listener.
        listener: Listener,
    },
    /// An outgoing connection is up.
    Connected {
        /// From `Output::Connect`.
        token: Token,
        /// The connection.
        conn: ConnId,
    },
    /// An outgoing connection failed.
    ConnectFailed {
        /// From `Output::Connect`.
        token: Token,
    },
    /// Bytes arrived (any split; framing is the engine's job).
    Received {
        /// The connection.
        conn: ConnId,
        /// The bytes.
        data: Vec<u8>,
    },
    /// The connection is closed (by either side or by error). No more inputs for it.
    Closed {
        /// The connection.
        conn: ConnId,
    },
    /// `Output::Open` finished.
    Opened {
        /// From the output.
        token: Token,
        /// The file, and its current length.
        result: Result<(FileId, u64), IoError>,
    },
    /// `Output::Write` finished (all bytes written, or error).
    Written {
        /// From the output.
        token: Token,
        /// Result.
        result: Result<(), IoError>,
    },
    /// `Output::Sync` or `Output::SyncFs` finished.
    Synced {
        /// From the output.
        token: Token,
        /// Result.
        result: Result<(), IoError>,
    },
    /// `Output::Allocate` finished. On failure the reservation is not
    /// guaranteed. Part of the range may have been reserved without
    /// changing the file size.
    Allocated {
        /// From the output.
        token: Token,
        /// Result.
        result: Result<(), IoError>,
    },
    /// `Output::Read` finished. Fewer bytes than asked only at end of file.
    Read {
        /// From the output.
        token: Token,
        /// The bytes.
        result: Result<Vec<u8>, IoError>,
    },
    /// `Output::List` finished: file names in the directory, sorted.
    Listed {
        /// From the output.
        token: Token,
        /// Names.
        result: Result<Vec<String>, IoError>,
    },
    /// `Output::Remove`, `Output::RemoveDir`, `Output::Rename` or
    /// `Output::SyncDir` finished.
    Done {
        /// From the output.
        token: Token,
        /// Result.
        result: Result<(), IoError>,
    },
    /// A timer fired.
    Timer {
        /// From `Output::SetTimer`.
        token: Token,
    },
    // CONTRACT: added (load-adaptive waits).
    /// The loop became busy, or quiet again (it starts quiet). Only a hint:
    /// a busy engine may trade a little waiting for fewer, fuller rounds.
    Load {
        /// Busy now.
        busy: bool,
    },
}

/// Something the engine wants done.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Output {
    /// Connect to `addr` ("host:port").
    Connect {
        /// Returned in `Connected`/`ConnectFailed`.
        token: Token,
        /// Address.
        addr: String,
    },
    /// Send bytes, in order after earlier sends on the same connection.
    /// The runtime buffers; the engine bounds what it queues (see limits).
    Send {
        /// The connection.
        conn: ConnId,
        /// The bytes.
        data: Vec<u8>,
    },
    /// Send bytes that may wait (Raft appends, delivery runs between
    /// engines): in order after earlier `SendBulk`s on the connection, but
    /// a later `Send` goes out before every `SendBulk` buffer not yet
    /// handed to the kernel. `data` must end on a frame boundary. With
    /// `SEND_QUEUE_MAX` bytes already unsent on the connection the buffer is
    /// dropped whole instead of closing it (the sender resends).
    SendBulk {
        /// The connection.
        conn: ConnId,
        /// The bytes.
        data: Vec<u8>,
    },
    /// Close a connection. A `Closed` input follows.
    Close {
        /// The connection.
        conn: ConnId,
    },
    /// Open a file under the data directory (`path` is relative, no `..`).
    Open {
        /// Returned in `Opened`.
        token: Token,
        /// Relative path.
        path: String,
        /// Create it if missing.
        create: bool,
    },
    /// Write at an offset.
    Write {
        /// Returned in `Written`.
        token: Token,
        /// The file.
        file: FileId,
        /// Offset.
        offset: u64,
        /// The bytes.
        data: Vec<u8>,
    },
    /// fdatasync the file.
    Sync {
        /// Returned in `Synced`.
        token: Token,
        /// The file.
        file: FileId,
    },
    /// syncfs the data directory's filesystem (periodic mode): every file
    /// write that completed before it was issued is durable once it
    /// finishes. Names still need `SyncDir`. An error is the filesystem's
    /// writeback error, of any file.
    SyncFs {
        /// Returned in `Synced`.
        token: Token,
    },
    /// Reserve disk space for `[0, len)` without changing the file size
    /// (`fallocate` with `FALLOC_FL_KEEP_SIZE`), so later writes don't
    /// allocate. Purely a speed hint: the result never affects correctness.
    Allocate {
        /// Returned in `Allocated`.
        token: Token,
        /// The file.
        file: FileId,
        /// Bytes to reserve from offset 0.
        len: u64,
    },
    /// Read up to `len` bytes at an offset.
    Read {
        /// Returned in `Read`.
        token: Token,
        /// The file.
        file: FileId,
        /// Offset.
        offset: u64,
        /// Length.
        len: u32,
    },
    /// Close a file. No completion.
    CloseFile {
        /// The file.
        file: FileId,
    },
    /// List a directory (relative path).
    List {
        /// Returned in `Listed`.
        token: Token,
        /// Relative path.
        path: String,
    },
    /// Remove a file (relative path).
    Remove {
        /// Returned in `Done`.
        token: Token,
        /// Relative path.
        path: String,
    },
    /// Remove an empty directory (relative path). One that is not empty
    /// stays, with an error.
    RemoveDir {
        /// Returned in `Done`.
        token: Token,
        /// Relative path.
        path: String,
    },
    /// Rename a file atomically (relative paths).
    Rename {
        /// Returned in `Done`.
        token: Token,
        /// From.
        from: String,
        /// To.
        to: String,
    },
    /// fsync a directory, making creates/renames/removes in it durable.
    SyncDir {
        /// Returned in `Done`.
        token: Token,
        /// Relative path ("" = data directory).
        path: String,
    },
    /// Fire `Timer { token }` at or after `at`.
    SetTimer {
        /// Returned in `Timer`.
        token: Token,
        /// When.
        at: Mono,
    },
}

/// The engine as seen by a runtime or simulator.
pub trait Machine {
    /// Handle one input at monotonic time `now`, with the wall clock `wall_ms`
    /// (used only to stamp batches). Append outputs to `out`.
    fn handle(&mut self, now: Mono, wall_ms: u64, input: Input, out: &mut Vec<Output>);

    /// True once the machine wants the process to exit (after a fatal error
    /// was logged). The runtime then exits with a non-zero status.
    fn should_exit(&self) -> bool;

    // CONTRACT: added (spare-time work, plinth 1.4).
    /// True if the machine has work it does only with spare time (`idle`).
    fn wants_idle(&self) -> bool {
        false
    }

    /// Spare time: the runtime has no input to hand over and would sleep
    /// now. Do one small slice of the spare-time work (it is called again
    /// while `wants_idle`, between the inputs that keep arriving), like
    /// `handle` otherwise.
    fn idle(&mut self, now: Mono, wall_ms: u64, out: &mut Vec<Output>) {
        let _ = (now, wall_ms, out);
    }
}
