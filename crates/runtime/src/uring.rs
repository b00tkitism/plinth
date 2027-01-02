//! The io_uring executor: runs one `Machine` on one thread.
//!
//! Every `Output` becomes one or a few io_uring operations; every completion
//! becomes one `Input`. The machine never waits: the loop handles queued
//! inputs, fires due timers, submits, and sleeps in the kernel until the
//! next completion or timer.
//!
//! This is the only module of the crate with `unsafe`. Each block says why it
//! is sound. The central rule: every buffer, path or address an operation
//! points at is owned by that operation's [`Op`], stored in `ops` under the
//! operation's `user_data` until its completion is reaped. Heap memory owned
//! by a `Vec`, `Key` or `CString` does not move when its owner is moved, so
//! the pointers stay valid. File descriptors an operation uses are closed
//! only after the submission that carried it (see `closing`).

#![allow(unsafe_code)]

use crate::busy::LoopLoad;
use crate::slab::Slab;
use crate::syncfs::SyncThread;
use crate::stats::{memory_line, parse_rss, print_stats, Buffers, InputKey, LoopStats, MallocTotals, OpKind, StatsSource, STATS_INTERVAL_MS};
use io_uring::{opcode, types, IoUring};
use plinth_core::io::{ConnId, FileId, Input, IoError, Listener, Machine, Output, Token};
use plinth_core::limits::{CLIENT_PAUSE_BYTES, CLIENT_SEND_MAX, SEND_QUEUE_MAX};
use plinth_core::Mono;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ffi::CString;
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::{Path, PathBuf};

/// Submission queue size. A full queue is submitted and refilled.
const RING_ENTRIES: u32 = 4_096;
/// Bytes of one buffer in the receive ring. Small, so the ring has many:
/// an engine's frames are mostly small, and each readable connection holds a
/// buffer until its bytes are taken (too few buffers end receives with
/// `ENOBUFS` and a re-arm). A large receive spans several buffers.
const RECV_BUF_BYTES: usize = 16 << 10;
/// Buffers in the engine's receive ring: 8 MiB of 16 KiB buffers.
const RECV_RING_BUFS: u16 = 512;
/// The receive ring's buffer group id.
const RECV_GROUP: u16 = 0;
/// Queued buffers of one connection go out in one `sendmsg` up to this
/// many bytes (a single bigger buffer is sent alone)...
const SEND_BATCH_BYTES: usize = 256 << 10;
/// ...and this many buffers (iovecs).
const SEND_IOVS_MAX: usize = 64;
/// One `sendmsg` to a client gives the kernel at most this many bytes; a
/// larger batch goes on in the next loop turns, one piece each. The kernel
/// copies a send inline in the submit, so a large answer (a feed reply of
/// a whole step) would otherwise lengthen one turn by its whole copy, and
/// everything that waits for that turn's end with it.
const CLIENT_SEND_PIECE_BYTES: usize = 64 << 10;
/// Timer passes per loop turn (see `run`).
const TIMER_PASSES: usize = 2;

/// Inputs handled per drain at most. Inline file reads (`read_inline`)
/// answer in the same turn, so a chain of reads could otherwise keep the
/// loop from submitting and reaping; the rest waits for the next turn.
const INPUTS_PER_DRAIN: usize = 1024;
/// A drain also ends once it took this long, so that due timers (the node's
/// tick), sends and completions never wait for many slow inputs. Unless
/// `INPUTS_PER_DRAIN` or more are left: reaping only adds to them, and what
/// waits here must stay bounded.
const DRAIN_NS: u64 = 10_000_000;
/// `IORING_ENTER_GETEVENTS`: an enter that also takes completions. Without
/// it, deferred task work (`setup_defer_taskrun`) does not run, so no
/// completion would be posted.
const ENTER_GETEVENTS: u32 = 1;
/// Spare-time work (`Machine::idle`) gets at most the time the loop's
/// thread was idle in its waits (the wait's time less the CPU the kernel
/// used for it there, such as inline sends), divided by this: the CPU it
/// uses is CPU nothing else wanted. A busy loop gets next to none.
const SPARE_SHARE_DIV: u64 = 1;
/// Spare time saved at most (a long sleep does not buy a long burst).
const SPARE_CREDIT_MAX_NS: i64 = 5_000_000;
/// While spare work waits for spare time, the loop sleeps at most this
/// long at once, so an idle loop earns it soon.
const SPARE_PROBE_NS: u64 = 500_000;
/// Most bytes per `read`/`write` call (the kernel caps one call anyway).
const IO_MAX: usize = 1 << 30;
/// Pause before re-arming `accept` after an error (e.g. `EMFILE`).
const ACCEPT_RETRY_MS: u64 = 100;
/// Without a configured cap, client connections may use this share of the
/// open file limit (`client_conns_max`).
const CLIENT_FD_SHARE: u64 = 4;
/// Share of the process memory budget client send and `put_off` buffers may
/// hold together (`client_buf_max`: one eighth, at least `2 * CLIENT_SEND_MAX`
/// so a single full client is never closed by the global cap alone).
const CLIENT_BUF_MEM_DIV: u64 = 8;
/// Default global byte cap for all client send + `put_off` buffers combined.
const CLIENT_BUF_MAX_DEFAULT: usize = 2 * CLIENT_SEND_MAX;
/// Directories remembered as created; the cache is cleared when full.
const MADE_DIRS_MAX: usize = 65_536;
/// Outgoing peer links: the kernel closes the connection when sent data
/// stays unacknowledged this long (`TCP_USER_TIMEOUT`). A peer host that lost
/// power or sits behind a cut sends no RST; without this the link would look
/// up for ~15 minutes of retransmits while every frame on it is lost. The
/// node sees `Closed` and reconnects (`peers.rs`).
const PEER_USER_TIMEOUT_MS: libc::c_uint = 10_000;
/// Every connection: the kernel asks the other side whether it is there after
/// this many quiet seconds, then that often, and closes the connection once
/// so many questions stay unanswered. With nothing to send, nothing else
/// notices a host that lost power or was cut off.
const KEEPALIVE_IDLE_S: libc::c_int = 60;
const KEEPALIVE_EVERY_S: libc::c_int = 10;
const KEEPALIVE_PROBES: libc::c_int = 3;

// ----- clocks, seed, affinity -------------------------------------------

fn clock(id: libc::clockid_t) -> u64 {
    let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: `ts` is a valid, writable timespec; both clock ids used here
    // exist on every Linux kernel, so the call cannot fail.
    let rc = unsafe { libc::clock_gettime(id, &mut ts) };
    if rc != 0 {
        return 0;
    }
    (ts.tv_sec as u64).saturating_mul(1_000_000_000).saturating_add(ts.tv_nsec as u64)
}

/// `CLOCK_MONOTONIC` in nanoseconds.
pub fn mono_now() -> Mono {
    Mono(clock(libc::CLOCK_MONOTONIC))
}

/// CPU time this thread used, in nanoseconds (kernel work done for it in
/// a wait, such as io_uring's inline sends, included).
fn thread_cpu_ns() -> u64 {
    clock(libc::CLOCK_THREAD_CPUTIME_ID)
}

/// `CLOCK_REALTIME` in milliseconds since the Unix epoch.
pub fn wall_ms() -> u64 {
    clock(libc::CLOCK_REALTIME) / 1_000_000
}

/// 64 random bits from the OS (`getrandom`), for the machine's seed.
pub fn os_seed() -> io::Result<u64> {
    let mut buf = [0u8; 8];
    let mut got = 0;
    while got < buf.len() {
        let rest = &mut buf[got..];
        // SAFETY: the pointer and length describe the writable tail of
        // `buf`; getrandom writes at most that many bytes.
        let n = unsafe { libc::getrandom(rest.as_mut_ptr().cast(), rest.len(), 0) };
        if n < 0 {
            let e = io::Error::last_os_error();
            if e.raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            return Err(e);
        }
        got += n as usize;
    }
    Ok(u64::from_le_bytes(buf))
}

/// Pin the calling thread to one CPU core.
pub fn pin_to_core(core: usize) -> io::Result<()> {
    if core >= libc::CPU_SETSIZE as usize {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "core number above CPU_SETSIZE"));
    }
    // SAFETY: cpu_set_t is a plain bit array for which all-zero is the
    // valid empty set.
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    // SAFETY: `core` is below CPU_SETSIZE (checked above), so CPU_SET stays
    // inside `set`; sched_setaffinity reads `size_of(set)` bytes of it.
    let rc = unsafe {
        libc::CPU_SET(core, &mut set);
        libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set)
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// The descriptor limit before and after [`raise_fd_limit`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FdLimit {
    /// The soft limit found at start.
    pub old_soft: u64,
    /// The soft limit now (the hard limit, or below it if the kernel caps
    /// an unlimited hard limit).
    pub soft: u64,
    /// The hard limit.
    pub hard: u64,
}

/// Raise the soft `RLIMIT_NOFILE` to the hard limit (the usual soft
/// default, 1,024, is far too low for an engine with thousands of reads
/// and connections in flight). An unlimited hard limit is capped at the
/// kernel's `fs/nr_open`. On failure the soft limit stays as it was.
pub fn raise_fd_limit() -> io::Result<FdLimit> {
    let mut lim = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: getrlimit writes one `rlimit` through the pointer, which is
    // a live local.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let old_soft = lim.rlim_cur;
    let hard = lim.rlim_max;
    let target = if hard == libc::RLIM_INFINITY { nr_open().unwrap_or(old_soft).max(old_soft) } else { hard };
    if target > old_soft {
        let new = libc::rlimit { rlim_cur: target, rlim_max: hard };
        // SAFETY: setrlimit reads one `rlimit` through the pointer, which
        // is a live local.
        if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &new) } != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(FdLimit { old_soft, soft: target.max(old_soft), hard })
}

/// The kernel's most open files per process (`/proc/sys/fs/nr_open`).
fn nr_open() -> Option<u64> {
    std::fs::read_to_string("/proc/sys/fs/nr_open").ok()?.trim().parse().ok()
}

/// The most client connections open at once: `configured` (the config's
/// `client_conns_max`), or 0 for a quarter of the soft open file limit
/// `fd_soft`. The rest stays for logs, writes, cached read handles, reads
/// in flight and peer links (`fds::fd_budget` in the node takes three
/// eighths), so a flood of client connections cannot starve them of
/// descriptors (a log that cannot open its next segment stops the engine).
pub fn client_conns_max(configured: u32, fd_soft: u64) -> usize {
    let n = if configured > 0 { u64::from(configured) } else { fd_soft / CLIENT_FD_SHARE };
    usize::try_from(n.max(1)).unwrap_or(usize::MAX)
}

/// Global byte cap across all client send queues and `put_off` buffers
/// combined: one eighth of `memory_mib`, at least `2 * CLIENT_SEND_MAX` so a
/// single full client is never closed by the global cap alone.
pub fn client_buf_max(memory_mib: u64) -> usize {
    let budget = usize::try_from(memory_mib.saturating_mul(1 << 20) / CLIENT_BUF_MEM_DIV).unwrap_or(usize::MAX);
    budget.max(CLIENT_BUF_MAX_DEFAULT)
}

/// Descriptors open in this process: Linux gives the number as the size of
/// `/proc/self/fd`, without a listing, whose time grows with it. `None` before
/// Linux 6.2, which gives 0.
fn process_fds() -> Option<usize> {
    let n = std::fs::metadata("/proc/self/fd").ok()?.len();
    usize::try_from(n).ok().filter(|n| *n > 0)
}

// ----- helpers ------------------------------------------------------------

fn io_error(errno: i32) -> IoError {
    match errno {
        libc::ENOENT => IoError::NotFound,
        libc::ENOSPC | libc::EDQUOT => IoError::NoSpace,
        e => IoError::Os(e),
    }
}

fn std_error(e: &io::Error) -> IoError {
    io_error(e.raw_os_error().unwrap_or(libc::EIO))
}

/// A relative path under the data directory: no absolute paths, no `..`,
/// no empty or `.` components, no NUL bytes.
fn checked(path: &str) -> Result<CString, IoError> {
    let ok = !path.is_empty()
        && !path.starts_with('/')
        && path.split('/').all(|c| !c.is_empty() && c != "." && c != "..");
    if !ok {
        return Err(IoError::Os(libc::EINVAL));
    }
    CString::new(path).map_err(|_| IoError::Os(libc::EINVAL))
}

/// A socket address in the C layout, boxed by the operation that uses it.
enum SockAddr {
    V4(libc::sockaddr_in),
    V6(libc::sockaddr_in6),
}

impl SockAddr {
    fn new(addr: SocketAddr) -> Self {
        match addr {
            SocketAddr::V4(a) => SockAddr::V4(libc::sockaddr_in {
                sin_family: libc::AF_INET as libc::sa_family_t,
                sin_port: a.port().to_be(),
                sin_addr: libc::in_addr { s_addr: u32::from_ne_bytes(a.ip().octets()) },
                sin_zero: [0; 8],
            }),
            SocketAddr::V6(a) => SockAddr::V6(libc::sockaddr_in6 {
                sin6_family: libc::AF_INET6 as libc::sa_family_t,
                sin6_port: a.port().to_be(),
                sin6_flowinfo: a.flowinfo(),
                sin6_addr: libc::in6_addr { s6_addr: a.ip().octets() },
                sin6_scope_id: a.scope_id(),
            }),
        }
    }

    fn domain(&self) -> libc::c_int {
        match self {
            SockAddr::V4(_) => libc::AF_INET,
            SockAddr::V6(_) => libc::AF_INET6,
        }
    }

    fn ptr_len(&self) -> (*const libc::sockaddr, libc::socklen_t) {
        match self {
            SockAddr::V4(a) => ((a as *const libc::sockaddr_in).cast(), std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t),
            SockAddr::V6(a) => ((a as *const libc::sockaddr_in6).cast(), std::mem::size_of::<libc::sockaddr_in6>() as libc::socklen_t),
        }
    }
}

/// Disable Nagle: frames are written whole and latency matters.
fn set_nodelay(fd: RawFd) {
    let one: libc::c_int = 1;
    // SAFETY: `fd` is an open socket owned by the caller; the option value
    // points at a live c_int of the stated size. A failure only costs
    // latency, so the result is ignored.
    unsafe {
        libc::setsockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_NODELAY,
            (&one as *const libc::c_int).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
    }
}

/// Find out when the other side is gone though nothing is sent
/// (`KEEPALIVE_IDLE_S`).
fn set_keepalive(fd: RawFd) {
    let options = [
        (libc::IPPROTO_TCP, libc::TCP_KEEPIDLE, KEEPALIVE_IDLE_S),
        (libc::IPPROTO_TCP, libc::TCP_KEEPINTVL, KEEPALIVE_EVERY_S),
        (libc::IPPROTO_TCP, libc::TCP_KEEPCNT, KEEPALIVE_PROBES),
        (libc::SOL_SOCKET, libc::SO_KEEPALIVE, 1),
    ];
    for (level, name, value) in options {
        // SAFETY: `fd` is an open socket owned by the caller; the option
        // value points at a live c_int of the stated size. A failure only
        // leaves a dead connection open, so the result is ignored.
        unsafe {
            libc::setsockopt(fd, level, name, (&value as *const libc::c_int).cast(), std::mem::size_of::<libc::c_int>() as libc::socklen_t);
        }
    }
}

/// Let the kernel acknowledge received data late: with the next data sent,
/// after the second small segment, or after its delayed ACK timer (40 ms),
/// instead of one packet of its own for every receive. It does so by itself
/// only where data flows both ways, and a peer link's flows one way. Only
/// the sender's TCP waits for ACKs, and it sends on meanwhile.
fn delay_acks(fd: RawFd) {
    let off: libc::c_int = 0;
    // SAFETY: `fd` is an open socket owned by the caller; the option value
    // points at a live c_int of the stated size. A failure only costs
    // packets, so the result is ignored.
    unsafe {
        libc::setsockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_QUICKACK,
            (&off as *const libc::c_int).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
    }
}

/// A connection asks for delayed ACKs again every this many receives: the
/// kernel goes back to one ACK per receive when its delayed ACK timer fires
/// (after a quiet spell).
const DELAY_ACKS_EVERY: u32 = 64;

/// Bound how long sent data may stay unacknowledged (see
/// `PEER_USER_TIMEOUT_MS`).
fn set_user_timeout(fd: RawFd) -> io::Result<()> {
    let ms: libc::c_uint = PEER_USER_TIMEOUT_MS;
    // SAFETY: `fd` is an open socket owned by the caller; the option value
    // points at a live c_uint of the stated size.
    let r = unsafe {
        libc::setsockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_USER_TIMEOUT,
            (&ms as *const libc::c_uint).cast(),
            std::mem::size_of::<libc::c_uint>() as libc::socklen_t,
        )
    };
    if r < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// A new socket for an outgoing peer link: TCP with a bound on unacknowledged
/// data, so a half-open link closes instead of losing frames silently.
fn peer_socket(domain: libc::c_int) -> io::Result<OwnedFd> {
    let fd = tcp_socket(domain)?;
    set_user_timeout(fd.as_raw_fd())?;
    Ok(fd)
}

/// A new non-connected TCP socket.
fn tcp_socket(domain: libc::c_int) -> io::Result<OwnedFd> {
    // SAFETY: plain syscall with constant arguments.
    let fd = unsafe { libc::socket(domain, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` was just returned by socket(2) and is owned by no one else.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

/// Wake any operation pending on a socket (recv returns 0) before closing.
fn shutdown(fd: RawFd) {
    // SAFETY: `fd` is an open socket owned by the caller; shutdown(2) has no
    // memory arguments. Errors (e.g. not connected) are irrelevant here.
    unsafe {
        libc::shutdown(fd, libc::SHUT_RDWR);
    }
}

/// Heap allocations so far, all threads (feature `alloc-count`).
#[cfg(feature = "alloc-count")]
static ALLOCATIONS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// A global allocator that counts the allocations it passes on to `A`
/// (feature `alloc-count`, a debug build: one relaxed atomic add per
/// allocation). The loop's stats line reports them per input. It lives
/// here because only this module may hold `unsafe`.
#[cfg(feature = "alloc-count")]
pub struct Counting<A>(pub A);

// SAFETY: every call goes to the wrapped allocator unchanged, with the
// caller's arguments; counting is the only side effect.
#[cfg(feature = "alloc-count")]
unsafe impl<A: std::alloc::GlobalAlloc> std::alloc::GlobalAlloc for Counting<A> {
    unsafe fn alloc(&self, layout: std::alloc::Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // SAFETY: the caller's contract for `alloc`, passed on.
        unsafe { self.0.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: std::alloc::Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // SAFETY: the caller's contract for `alloc_zeroed`, passed on.
        unsafe { self.0.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: std::alloc::Layout, new_size: usize) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // SAFETY: the caller's contract for `realloc`, passed on.
        unsafe { self.0.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: std::alloc::Layout) {
        // SAFETY: the caller's contract for `dealloc`, passed on.
        unsafe { self.0.dealloc(ptr, layout) }
    }
}

/// Heap allocations so far.
#[cfg(feature = "alloc-count")]
fn allocations() -> Option<u64> {
    Some(ALLOCATIONS.load(std::sync::atomic::Ordering::Relaxed))
}

/// Not counted without the `alloc-count` feature.
#[cfg(not(feature = "alloc-count"))]
fn allocations() -> Option<u64> {
    None
}

/// True if `fd` is on a memory filesystem (tmpfs): its reads copy pages
/// and never wait for a disk.
fn on_memory_fs(fd: RawFd) -> bool {
    filesystem(fd).is_some_and(|st| st.f_type == libc::TMPFS_MAGIC)
}

fn filesystem(fd: RawFd) -> Option<libc::statfs> {
    // SAFETY: `statfs` is plain data for which all-zero is valid.
    let mut st: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: `fd` is an open descriptor owned by the caller; `st` is a
    // live, writable statfs.
    (unsafe { libc::fstatfs(fd, &mut st) } == 0).then_some(st)
}

/// Fill `buf` from `fd` at `offset` up to `want` bytes (within its
/// capacity) or the end of the file, with blocking `pread`.
fn pread_into(fd: RawFd, buf: &mut Vec<u8>, offset: u64, want: usize) -> Result<(), IoError> {
    loop {
        let got = buf.len();
        let rest = buf.spare_capacity_mut();
        let len = want.saturating_sub(got).min(rest.len());
        if len == 0 {
            return Ok(());
        }
        let at = libc::off_t::try_from(offset.saturating_add(got as u64)).map_err(|_| IoError::Os(libc::EINVAL))?;
        // SAFETY: pread writes at most `len` bytes, into `buf`'s spare
        // capacity (at least `len` bytes); a bad `fd` only fails.
        let n = unsafe { libc::pread(fd, rest.as_mut_ptr().cast(), len, at) };
        if n < 0 {
            let e = io::Error::last_os_error();
            if e.raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            return Err(std_error(&e));
        }
        if n == 0 {
            // End of file: what there is.
            return Ok(());
        }
        // SAFETY: pread wrote `n` (at most `len`) bytes right after the
        // first `got`, so they are initialised and within the capacity.
        unsafe { buf.set_len(got + n.unsigned_abs().min(len)) };
    }
}

/// Whether multishot receives work (`Executor::multishot`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Multishot {
    /// None has delivered data yet.
    Unproven,
    /// One has delivered data: an error now is the connection's.
    Works,
    /// The kernel refused one before any delivered data: single-shot.
    Refused,
}

/// On tmpfs, reserving a large range allocates each page. Several
/// concurrent segment rolls can keep the ring's workers busy on the
/// loop's CPU for tens of milliseconds. Give the loop a turn after
/// each MiB and leave a gap between pieces while under load.
const RESERVE_PIECE: u64 = 1 << 20;
const RESERVE_GAP_MS: u64 = 8;
/// Bound the work waiting for that gap. Beyond the bound, use the
/// ordinary single call, as on disk.
const RESERVE_QUEUE_BYTES: u64 = 1 << 30;

struct Reservation {
    token: Token,
    file: FileId,
    len: u64,
    next: u64,
}

// Grow only the next MiB of a reserved log. Recovery scans the zero
// tail, so exposing an entire empty segment makes restarts expensive.
#[cfg(any(test, feature = "log-grow"))]
const LOG_GROW_BYTES: u64 = 1 << 20;

/// An open file.
struct File {
    fd: OwnedFd,
    #[cfg(feature = "log-grow")]
    log_reservation: u64,
    /// On a memory filesystem: read inline (`read_inline`).
    memory: bool,
    /// `RWF_NOWAIT` is worth asking (cleared when the filesystem refuses
    /// it).
    nowait: bool,
}

/// Size of an open file. `fstat` reads the in-memory inode and never waits
/// for the disk (io_uring's `statx` always goes to a worker thread).
fn file_size(fd: RawFd) -> io::Result<u64> {
    // SAFETY: `stat` is plain data for which all-zero is valid.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `fd` is an open descriptor owned by the caller; `st` is a
    // live, writable stat.
    let r = unsafe { libc::fstat(fd, &mut st) };
    if r < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(u64::try_from(st.st_size).unwrap_or(0))
}

/// Set the most io_uring worker threads (io-wq) of this thread's rings:
/// `[bounded, unbounded]`, 0 = leave as is. Returns the previous limits
/// (zeros if the thread has not submitted anything yet: the limits are
/// then applied when its worker pool is created). `[0, 0]` only queries.
fn set_iowq_limits(ring: &IoUring, mut max: [u32; 2]) -> io::Result<[u32; 2]> {
    ring.submitter().register_iowq_max_workers(&mut max)?;
    Ok(max)
}

/// The ring, with the cheapest task-work mode the kernel offers: a single
/// issuer with task work deferred to our own `io_uring_enter` (6.1+), else
/// cooperative task work (5.19+), else none. Also the mode's name, for the
/// log.
fn new_ring() -> io::Result<(IoUring, &'static str)> {
    let deferred: io::Result<IoUring> = IoUring::builder().setup_single_issuer().setup_defer_taskrun().build(RING_ENTRIES);
    if let Ok(ring) = deferred {
        return Ok((ring, "single issuer, deferred task work"));
    }
    let coop: io::Result<IoUring> = IoUring::builder().setup_coop_taskrun().build(RING_ENTRIES);
    if let Ok(ring) = coop {
        return Ok((ring, "cooperative task work (no deferred task work: kernel before 6.1)"));
    }
    Ok((IoUring::new(RING_ENTRIES)?, "plain (no cooperative task work: kernel before 5.19)"))
}

/// Live io-wq worker threads of this process (`iou-wrk-*` threads in
/// `/proc/self/task`), for the stats. File reads and writes use them by
/// design; sends never do (see `push_send`).
fn iowq_threads() -> Option<usize> {
    let mut n = 0;
    for task in std::fs::read_dir("/proc/self/task").ok()? {
        let Ok(task) = task else { continue };
        let comm = std::fs::read_to_string(task.path().join("comm")).unwrap_or_default();
        if comm.starts_with("iou-wrk") {
            n += 1;
        }
    }
    Some(n)
}

/// The receive ring's size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecvRingSize {
    /// Buffers (rounded down to a power of two). 0: no ring, single-shot
    /// receives into per-connection buffers (as when the kernel refuses
    /// the ring).
    pub buffers: u16,
    /// Bytes per buffer.
    pub buffer_bytes: usize,
}

impl RecvRingSize {
    /// The engine's ring: 8 MiB, a small part of the smallest supported
    /// memory budget (`MEMORY_MIB_MIN`, 1 GiB), so it does not scale with it.
    pub const ENGINE: Self = Self { buffers: RECV_RING_BUFS, buffer_bytes: RECV_BUF_BYTES };
    /// A 1 MiB ring for the executor tests.
    #[cfg(test)]
    const SMALL: Self = Self { buffers: 64, buffer_bytes: RECV_BUF_BYTES };
}

/// The largest power of two at or below `n` (1 for 0).
fn pow2_at_most(n: u16) -> u16 {
    if n == 0 {
        1
    } else {
        1 << (15 - n.leading_zeros())
    }
}

/// Provided receive buffers (an io_uring buffer ring, group `RECV_GROUP`):
/// the kernel picks a free buffer for each receive of any connection, the
/// loop gives it back as soon as the bytes are out. One multishot `recv`
/// per connection then needs no new SQE per receive.
///
/// Every buffer is in the ring except between its completion and `take`,
/// in the same loop pass.
struct RecvRing {
    /// The ring's memory (dropped after the ring, see `Executor`).
    _map: Mapping,
    /// The ring entries: `mask + 1` of them, page-aligned, read by the
    /// kernel up to the published tail.
    base: *mut types::BufRingEntry,
    mask: u16,
    /// Our tail (published by `publish`).
    tail: u16,
    /// The buffer behind each buffer id.
    bufs: Vec<Vec<u8>>,
    buffer_bytes: usize,
    /// Where the ring's memory came from, for the log.
    memory: &'static str,
}

/// Register flag: the kernel allocates the ring, mapped through the ring fd
/// (`IOU_PBUF_RING_MMAP`, 6.4+).
const PBUF_RING_MMAP: u16 = 1;
/// mmap offset of a kernel-allocated buffer ring (`IORING_OFF_PBUF_RING`),
/// plus the group id shifted by `IORING_OFF_PBUF_SHIFT`.
const OFF_PBUF_RING: u64 = 0x8000_0000;
const OFF_PBUF_SHIFT: u32 = 16;

/// An mmap'd region, unmapped on drop.
struct Mapping {
    base: *mut libc::c_void,
    len: usize,
}

impl Mapping {
    /// `mmap(NULL, len, read|write, flags, fd, offset)`.
    fn new(len: usize, flags: libc::c_int, fd: RawFd, offset: u64) -> io::Result<Self> {
        let offset = libc::off_t::try_from(offset).map_err(|_| io::Error::from_raw_os_error(libc::EINVAL))?;
        // SAFETY: no address hint, so the kernel picks a free range; the
        // result is checked before use.
        let base = unsafe { libc::mmap(std::ptr::null_mut(), len, libc::PROT_READ | libc::PROT_WRITE, flags, fd, offset) };
        if base == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        Ok(Self { base, len })
    }
}

impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: `base`/`len` are exactly the mapping made in `new`, and
        // nothing of ours points into it after this.
        unsafe { libc::munmap(self.base, self.len) };
    }
}

fn alloc_recv_buf(size: usize) -> Vec<u8> {
    if size.is_power_of_two() && size >= plinth_core::buf::MIN_BYTES {
        plinth_core::buf::take(size)
    } else {
        Vec::with_capacity(size)
    }
}

fn copy_recv_slice(slice: &[u8]) -> Vec<u8> {
    if slice.len() >= plinth_core::buf::MIN_BYTES {
        let mut out = plinth_core::buf::take(slice.len());
        out.extend_from_slice(slice);
        out
    } else {
        slice.to_vec()
    }
}

impl RecvRing {
    /// Register and fill the ring: in our own memory (works on 6.12; a
    /// 6.8 Ubuntu kernel refused it with `EINVAL`), else in memory the
    /// kernel allocates. Both refused: an error naming both causes.
    fn new(ring: &IoUring, size: RecvRingSize) -> io::Result<Self> {
        let count = pow2_at_most(size.buffers.max(1));
        let len = usize::from(count) * std::mem::size_of::<types::BufRingEntry>();
        let (map, memory) = match Self::user_memory(ring, count, len) {
            Ok(map) => (map, "our memory"),
            Err(user) => match Self::kernel_memory(ring, count, len) {
                Ok(map) => (map, "kernel memory"),
                Err(kernel) => return Err(io::Error::other(format!("in our memory: {}; in kernel memory: {}", user, kernel))),
            },
        };
        let base = map.base.cast();
        let mut r = Self { _map: map, base, mask: count - 1, tail: 0, bufs: Vec::new(), buffer_bytes: size.buffer_bytes.max(1), memory };
        for bid in 0..count {
            r.bufs.push(alloc_recv_buf(r.buffer_bytes));
            r.put(bid);
        }
        r.publish();
        Ok(r)
    }

    /// The ring in an anonymous mapping of ours.
    fn user_memory(ring: &IoUring, count: u16, len: usize) -> io::Result<Mapping> {
        let map = Mapping::new(len, libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_POPULATE, -1, 0)?;
        // SAFETY: a page-aligned mapping of `count` entries that lives
        // until after the ring (the `RecvRing` holding it is declared after
        // the ring); on failure it is unmapped here, unregistered.
        unsafe { ring.submitter().register_buf_ring_with_flags(map.base as u64, count, RECV_GROUP, 0)? };
        Ok(map)
    }

    /// The ring allocated by the kernel, mapped through the ring fd.
    fn kernel_memory(ring: &IoUring, count: u16, len: usize) -> io::Result<Mapping> {
        // SAFETY: no address of ours: the kernel allocates the ring.
        unsafe { ring.submitter().register_buf_ring_with_flags(0, count, RECV_GROUP, PBUF_RING_MMAP)? };
        let offset = OFF_PBUF_RING | (u64::from(RECV_GROUP) << OFF_PBUF_SHIFT);
        Mapping::new(len, libc::MAP_SHARED | libc::MAP_POPULATE, ring.as_raw_fd(), offset).inspect_err(|_| {
            let _ = ring.submitter().unregister_buf_ring(RECV_GROUP);
        })
    }

    /// Hand buffer `bid` to the kernel again (visible after `publish`).
    fn put(&mut self, bid: u16) {
        let Some(buf) = self.bufs.get_mut(usize::from(bid)) else { return };
        let addr = buf.as_mut_ptr() as u64;
        let len = u32::try_from(buf.capacity()).unwrap_or(u32::MAX);
        // SAFETY: the index is masked into the `mask + 1` mapped entries.
        // The kernel reads only entries below the published tail; this
        // slot is at the tail, so it is ours (each buffer is in the ring at
        // most once, and there are as many slots as buffers).
        let entry = unsafe { &mut *self.base.add(usize::from(self.tail & self.mask)) };
        entry.set_addr(addr);
        entry.set_len(len);
        entry.set_bid(bid);
        self.tail = self.tail.wrapping_add(1);
    }

    /// Make every `put` so far visible to the kernel.
    fn publish(&self) {
        // SAFETY: `base` is the first entry of the registered ring, and
        // every entry up to `tail` was fully written by `put`.
        unsafe { types::BufRingEntry::publish_tail(self.base, self.tail) };
    }

    /// The `n` bytes the kernel received into buffer `bid`, out of the
    /// ring; the buffer goes back at once. A short receive is copied (the
    /// buffer is reused); a long one takes the buffer itself and a new one
    /// takes its place. Nothing is zero-filled.
    fn take(&mut self, bid: u16, n: usize) -> Option<Vec<u8>> {
        let size = self.buffer_bytes;
        let buf = self.bufs.get_mut(usize::from(bid))?;
        let n = n.min(buf.capacity());
        // SAFETY: the completion says the kernel wrote `n` bytes at the
        // start of this buffer, so they are initialised, and `n` is within
        // its capacity.
        unsafe { buf.set_len(n) };
        let data = if n < size / 4 {
            let copy = copy_recv_slice(buf);
            buf.clear();
            copy
        } else {
            std::mem::replace(buf, alloc_recv_buf(size))
        };
        self.put(bid);
        Some(data)
    }

    /// Bytes of all buffers (for the memory line).
    fn bytes(&self) -> usize {
        self.bufs.iter().map(Vec::capacity).sum()
    }
}


/// glibc's allocator totals (`mallinfo2`).
#[cfg(all(target_os = "linux", target_env = "gnu", not(feature = "mimalloc")))]
fn malloc_totals() -> Option<MallocTotals> {
    // SAFETY: `mallinfo2` takes no arguments, reads the allocator's state
    // under its own locks and returns a plain struct by value.
    let m = unsafe { libc::mallinfo2() };
    Some(MallocTotals::Glibc { in_use: m.uordblks.saturating_add(m.hblkhd), free: m.fordblks, mmapped: m.hblkhd })
}

#[cfg(feature = "mimalloc")]
extern "C" {
    /// mimalloc's process totals (in the C library the `mimalloc` crate
    /// links; declared here so no extra crate feature is needed). Every
    /// out-parameter may be null.
    fn mi_process_info(
        elapsed_msecs: *mut usize,
        user_msecs: *mut usize,
        system_msecs: *mut usize,
        current_rss: *mut usize,
        peak_rss: *mut usize,
        current_commit: *mut usize,
        peak_commit: *mut usize,
        page_faults: *mut usize,
    );
}

/// mimalloc's totals (`mi_process_info`): memory it holds committed from
/// the OS, now and at the peak. A release mimalloc does not count bytes
/// in use (that needs its statistics build).
#[cfg(feature = "mimalloc")]
fn malloc_totals() -> Option<MallocTotals> {
    let (mut committed, mut peak) = (0usize, 0usize);
    let none = std::ptr::null_mut();
    // SAFETY: `mi_process_info` only writes through its non-null
    // out-parameters, here two live local `usize`s; null ones are skipped.
    // It reads mimalloc's atomic process statistics and takes no locks we hold.
    unsafe { mi_process_info(none, none, none, none, none, &mut committed, &mut peak, none) };
    Some(MallocTotals::Mimalloc { committed, peak_committed: peak })
}

/// No allocator totals on this C library.
#[cfg(not(any(feature = "mimalloc", all(target_os = "linux", target_env = "gnu"))))]
fn malloc_totals() -> Option<MallocTotals> {
    None
}

/// Move queued buffers from the front of `queue` into `out` (empty), up to
/// `max_bytes` and `max_bufs` (the first is always taken, whatever its
/// size). Returns the bytes taken.
fn take_bufs(queue: &mut VecDeque<Vec<u8>>, max_bytes: usize, max_bufs: usize, out: &mut Vec<Vec<u8>>) -> usize {
    let mut total = 0usize;
    while let Some(next) = queue.front() {
        if !out.is_empty() && (out.len() >= max_bufs || total.saturating_add(next.len()) > max_bytes) {
            break;
        }
        total = total.saturating_add(next.len());
        if let Some(b) = queue.pop_front() {
            out.push(b);
        }
    }
    total
}

/// What `SendQueue::push` did with a buffer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Pushed {
    Queued,
    /// A `SendBulk` buffer past the cap: dropped, the connection stays up.
    Dropped,
    /// `Send` bytes past the cap: a reader that does not read; close it.
    Full,
}

/// A connection's buffers not yet sent, in two lanes: `Send`
/// buffers go into a send before every `SendBulk` buffer still queued, and
/// each lane keeps its order. Whole buffers move, so frames stay whole and
/// bytes already in a send are never reordered.
#[derive(Default)]
struct SendQueue {
    plain: VecDeque<Vec<u8>>,
    bulk: VecDeque<Vec<u8>>,
    /// `Send` bytes not sent yet: queued, or in the send in flight.
    plain_bytes: usize,
    /// `SendBulk` bytes not sent yet: queued, or in the send in flight.
    bulk_bytes: usize,
}

impl SendQueue {
    /// Queue `data` in its lane. `Send` bytes past `SEND_QUEUE_MAX` mean
    /// a reader that does not read (`Full`). A `SendBulk` buffer that would
    /// take the unsent bytes past it is dropped instead, so bulk backlog
    /// never closes a connection (its sender resends).
    ///
    /// A `client` asked for its bytes, all in one turn perhaps, and had no
    /// chance to read those: only what waited before `data` counts, against
    /// `CLIENT_SEND_MAX`. Its requests wait long before (`Conn::is_full`).
    fn push(&mut self, data: Vec<u8>, bulk: bool, client: bool) -> Pushed {
        if bulk {
            if self.unsent().saturating_add(data.len()) > SEND_QUEUE_MAX {
                return Pushed::Dropped;
            }
            self.bulk_bytes += data.len();
            self.bulk.push_back(data);
        } else {
            let (waiting, cap) = if client { (self.plain_bytes, CLIENT_SEND_MAX) } else { (self.plain_bytes.saturating_add(data.len()), SEND_QUEUE_MAX) };
            if waiting > cap {
                return Pushed::Full;
            }
            self.plain_bytes += data.len();
            self.plain.push_back(data);
        }
        Pushed::Queued
    }

    /// Move buffers for one send into `out` (empty): `Send` ones first,
    /// then `SendBulk` ones, up to `max_bytes` and `max_bufs` in all (the
    /// first is always taken). Returns the bytes taken, and how many of
    /// them are `SendBulk`.
    fn take(&mut self, max_bytes: usize, max_bufs: usize, out: &mut Vec<Vec<u8>>) -> (usize, usize) {
        let plain = take_bufs(&mut self.plain, max_bytes, max_bufs, out);
        let bulk = take_bufs(&mut self.bulk, max_bytes.saturating_sub(plain), max_bufs, out);
        (plain + bulk, bulk)
    }

    /// A send of `bytes`, `bulk` of them `SendBulk`, finished.
    fn sent(&mut self, bytes: usize, bulk: usize) {
        self.plain_bytes = self.plain_bytes.saturating_sub(bytes.saturating_sub(bulk));
        self.bulk_bytes = self.bulk_bytes.saturating_sub(bulk);
    }

    fn is_empty(&self) -> bool {
        self.plain.is_empty() && self.bulk.is_empty()
    }

    /// Buffers queued.
    fn bufs(&self) -> usize {
        self.plain.len() + self.bulk.len()
    }

    /// Bytes not sent yet, queued or in flight.
    fn unsent(&self) -> usize {
        self.plain_bytes + self.bulk_bytes
    }

    /// Bytes held by the queued buffers (capacities, for the memory line).
    fn held(&self) -> usize {
        self.plain.iter().chain(&self.bulk).map(Vec::capacity).sum()
    }
}

/// The iovecs of at most `max` bytes of `bufs` after the first `sent`
/// bytes; returns the bytes they hold.
fn unsent_iovecs(bufs: &[Vec<u8>], sent: usize, max: usize, iov: &mut Vec<libc::iovec>) -> usize {
    iov.clear();
    let (mut skip, mut room) = (sent, max);
    for b in bufs {
        if room == 0 {
            break;
        }
        if skip >= b.len() {
            skip -= b.len();
            continue;
        }
        let rest = &b[skip..];
        let rest = &rest[..rest.len().min(room)];
        skip = 0;
        room -= rest.len();
        iov.push(libc::iovec { iov_base: rest.as_ptr() as *mut libc::c_void, iov_len: rest.len() });
    }
    max - room
}

/// Whether a connection's queue, just grown to `queued` bytes in `bufs`
/// buffers, goes out at the end of this loop turn rather than being held
/// for more frames: always without a coalescing window, else once it fills
/// a send.
fn send_at_once(window_us: u64, queued: usize, bufs: usize) -> bool {
    window_us == 0 || queued >= SEND_BATCH_BYTES || bufs >= SEND_IOVS_MAX
}

/// The next held connection whose deadline has come, taken off the list.
/// Deadlines are pushed in order (one window after a clock reading), so the
/// front is always the earliest.
fn take_due(held: &mut VecDeque<(ConnId, Mono)>, now: Mono) -> Option<(ConnId, Mono)> {
    match held.front() {
        Some(&(_, due)) if due <= now => held.pop_front(),
        _ => None,
    }
}

/// When the loop's wait must end: at the next timer or the earliest held
/// send deadline, whichever comes first.
fn wake_at(timer: Option<Mono>, held: Option<Mono>) -> Option<Mono> {
    timer.into_iter().chain(held).min()
}

/// How the loop's wait enters the kernel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WaitFor {
    /// Submit and take what completed, without sleeping.
    Nothing,
    /// Sleep at most this many nanoseconds.
    Ns(u64),
    /// Sleep until a completion.
    Completion,
}

impl WaitFor {
    /// Sleep at most `ns`.
    fn at_most(self, ns: u64) -> WaitFor {
        match self {
            WaitFor::Nothing => WaitFor::Nothing,
            WaitFor::Ns(n) => WaitFor::Ns(n.min(ns)),
            WaitFor::Completion => WaitFor::Ns(ns),
        }
    }
}

/// How long the wait may sleep at `now`: not at all while work is left
/// (inputs from a full drain, completions already posted) or the next
/// deadline has come; else until that deadline, or a completion.
fn wait_for(work_left: bool, next: Option<Mono>, now: Mono) -> WaitFor {
    if work_left {
        return WaitFor::Nothing;
    }
    match next {
        None => WaitFor::Completion,
        Some(at) if at <= now => WaitFor::Nothing,
        Some(at) => WaitFor::Ns(at.0 - now.0),
    }
}

/// One `sendmsg` of a connection's queued buffers, with no copy: `msg`
/// points at `iov`, `iov` into `bufs`. All of it is heap memory owned here,
/// so moving the batch into an op moves no byte the kernel reads. Kept per
/// connection (emptied) for the next send.
struct SendBatch {
    bufs: Vec<Vec<u8>>,
    /// Bytes in `bufs`.
    len: usize,
    /// Of those, bytes of `SendBulk` buffers.
    bulk_len: usize,
    /// Bytes sent so far.
    sent: usize,
    /// Bytes the iovecs give the kernel (`aim`).
    aimed: usize,
    iov: Vec<libc::iovec>,
    msg: Box<libc::msghdr>,
}

impl SendBatch {
    fn new() -> Self {
        // SAFETY: `msghdr` is plain data; all zero is an empty message (no
        // address, no iovecs, no control data).
        let msg: libc::msghdr = unsafe { std::mem::zeroed() };
        Self { bufs: Vec::new(), len: 0, bulk_len: 0, sent: 0, aimed: 0, iov: Vec::new(), msg: Box::new(msg) }
    }

    /// Point the iovecs at the bytes not sent yet, at most `max` of them,
    /// and the header at them.
    fn aim(&mut self, max: usize) {
        self.aimed = unsent_iovecs(&self.bufs, self.sent, max, &mut self.iov);
        self.msg.msg_iov = self.iov.as_mut_ptr();
        self.msg.msg_iovlen = self.iov.len() as _;
    }

    /// Empty, keeping the batch's own allocations; the sent buffers go
    /// back to the pool (the node takes its send buffers from there).
    fn clear(&mut self) {
        self.bufs.drain(..).for_each(plinth_core::buf::recycle);
        self.iov.clear();
        self.len = 0;
        self.bulk_len = 0;
        self.sent = 0;
        self.aimed = 0;
    }

    /// Bytes held (capacities, for the memory line).
    fn bytes(&self) -> usize {
        self.bufs.iter().map(Vec::capacity).sum()
    }
}

// ----- state --------------------------------------------------------------

/// One pending io_uring operation and everything it points at.
enum Op {
    Accept { listener: usize },
    /// `_addr` is never read by us: the kernel reads it through a pointer
    /// until the connect completes, so it must live as long as the op.
    Connect { token: Token, fd: OwnedFd, _addr: Box<SockAddr> },
    /// A multishot receive into the receive ring (one per connection).
    Recv { conn: ConnId },
    /// A single receive into `buf` (no receive ring).
    RecvOne { conn: ConnId, buf: Vec<u8> },
    Send { conn: ConnId, batch: SendBatch },
    /// Waiting for room on a full socket; `batch` is sent on.
    SendPoll { conn: ConnId, batch: SendBatch },
    Open { token: Token, _path: CString },
    Write { token: Token, file: FileId, buf: Vec<u8>, offset: u64, done: usize },
    Fsync { token: Token },
    Allocate { token: Token },
    #[cfg(feature = "log-grow")]
    GrowLog,
    /// A piece of the first queued tmpfs reservation.
    Reserve { token: Token },
    /// `buf.len()` bytes are read so far, of `want` (within its capacity);
    /// `nowait`: asked with `RWF_NOWAIT`.
    Read { token: Token, file: FileId, buf: Vec<u8>, offset: u64, want: usize, nowait: bool },
    Unlink { token: Token, _path: CString },
    Rename { token: Token, _from: CString, _to: CString },
    DirOpen { token: Token, _path: CString },
    DirSync { token: Token, _fd: OwnedFd },
    /// The read of the syncfs thread's answer (`SyncThread`).
    Syncfs { token: Token },
}

/// What the stats count an operation as: its kind and its token's tag
/// (0 for socket operations).
fn op_key(op: &Op) -> (OpKind, u16) {
    match op {
        Op::Accept { .. } => (OpKind::Accept, 0),
        Op::Connect { token, .. } => (OpKind::Connect, token.tag),
        Op::Recv { .. } | Op::RecvOne { .. } => (OpKind::Recv, 0),
        Op::Send { .. } => (OpKind::Send, 0),
        Op::SendPoll { .. } => (OpKind::SendPoll, 0),
        Op::Open { token, .. } => (OpKind::Open, token.tag),
        Op::Write { token, .. } => (OpKind::Write, token.tag),
        Op::Fsync { token } => (OpKind::Fsync, token.tag),
        #[cfg(feature = "log-grow")]
        Op::GrowLog => (OpKind::Allocate, plinth_core::io::tag::LOG),
        Op::Allocate { token } | Op::Reserve { token } => (OpKind::Allocate, token.tag),
        Op::Read { token, .. } => (OpKind::Read, token.tag),
        Op::Unlink { token, .. } => (OpKind::Unlink, token.tag),
        Op::Rename { token, .. } => (OpKind::Rename, token.tag),
        Op::DirOpen { token, .. } => (OpKind::DirOpen, token.tag),
        Op::DirSync { token, .. } => (OpKind::DirSync, token.tag),
        Op::Syncfs { token } => (OpKind::Syncfs, token.tag),
    }
}

/// A pushed operation, with what the stats need at its completion.
struct InFlight {
    op: Op,
    kind: OpKind,
    tag: u16,
    /// Monotonic nanoseconds at the push.
    at: u64,
}

/// One connection.
struct Conn {
    fd: OwnedFd,
    /// A send (or its wait for room) is in flight: sends on one socket are
    /// never concurrent, so bytes stay in order.
    sending: bool,
    /// The send in flight is waiting for room (`Op::SendPoll`).
    polling: bool,
    /// The machine closed it while frames were still queued: they go out
    /// first, then it closes (see `close_after_sends`). Nothing new is
    /// queued.
    closing: bool,
    queue: SendQueue,
    /// Listed in `to_pump` (its queue is sent before the next wait).
    pump: bool,
    /// Held for more frames until this time (listed in `held` with it).
    due: Option<Mono>,
    /// The emptied batch of the last finished send, reused.
    spare: Option<SendBatch>,
    /// Accepted on the client listener (its stats are kept apart).
    client: bool,
    /// Receives so far, wrapping (`DELAY_ACKS_EVERY`; not counted for clients).
    recvs: u32,
    /// When the oldest queued buffer was queued (the start of the `handle`
    /// call that produced it); meaningful while `queue` is not empty.
    queued_at: u64,
    /// Requests received while the client was full, in order: handled once
    /// it has read enough of its answers (`Executor::resume`).
    put_off: VecDeque<Vec<u8>>,
    /// Bytes in `put_off`.
    put_off_bytes: usize,
}

impl Conn {
    /// A client that asks faster than it reads: its next requests wait.
    fn is_full(&self) -> bool {
        self.client && (!self.put_off.is_empty() || self.queue.plain_bytes > CLIENT_PAUSE_BYTES)
    }
}

/// What a runtime timer is for.
enum Timer {
    Machine(Token),
    Accept(usize),
    Reserve,
    /// Print and reset the counters.
    Stats,
}

/// Runs a [`Machine`] on io_uring until it asks to exit.
pub struct Executor<M: Machine + StatsSource> {
    // Declared first so it is dropped first: the ring is torn down before
    // any buffer an in-flight operation might still point at.
    ring: IoUring,
    /// After `ring`, so dropped after it: the kernel writes receives into
    /// these buffers. `None`: single-shot receives (`Op::RecvOne`).
    recv_ring: Option<RecvRing>,
    /// After `ring` too: an `Op::Syncfs` read lands in its buffer.
    syncer: SyncThread,
    /// Whether multishot receives work on this kernel.
    multishot: Multishot,
    /// Test only: the first multishot receive completes with `EINVAL`, as
    /// on a kernel before 6.0.
    #[cfg(test)]
    refuse_multishot: bool,
    /// Test only: every fsync ends in `EIO`.
    #[cfg(test)]
    fail_syncs: bool,
    /// Test only: synthetic `io_uring_enter` errors returned before calling
    /// the kernel in `push` and `wait`.
    #[cfg(test)]
    inject_enter_errors: VecDeque<i32>,
    /// Bytes per receive buffer.
    recv_bytes: usize,
    machine: M,
    data_dir: PathBuf,
    dir: OwnedFd,
    listeners: Vec<(Listener, TcpListener)>,
    /// In-flight operations by `user_data` (slab: O(1) per completion).
    ops: Slab<InFlight>,
    /// Connections by `ConnId.0` (a closed id never comes back).
    conns: Slab<Conn>,
    /// Open connections accepted on the client listener...
    clients: usize,
    /// ...at most this many: one more is closed at its accept.
    client_conns_max: usize,
    /// Total queued/in-flight reply (`plain_bytes`) and `put_off` bytes across
    /// all open client connections...
    client_buf_bytes: usize,
    /// ...at most this many globally: past it, the largest slow client(s) are
    /// closed so many stalled clients cannot OOM the engine.
    client_buf_max: usize,
    /// Client connections closed at accept since the last report.
    clients_refused: u64,
    /// Open files by `FileId.0` (a closed id never comes back).
    files: Slab<File>,
    /// While nonempty, exactly one piece is in flight or one timer
    /// will start it. Only a file id survives a turn, never a raw fd.
    reservations: VecDeque<Reservation>,
    reserve_bytes: u64,
    timers: BTreeMap<(Mono, u64), Timer>,
    next_timer: u64,
    inputs: VecDeque<Input>,
    out: Vec<Output>,
    /// Descriptors to close after the next submit (an operation pushed but
    /// not yet submitted may still name them).
    closing: Vec<OwnedFd>,
    made_dirs: BTreeSet<PathBuf>,
    /// Connections whose queued sends start before the next wait, so every
    /// frame of one loop pass goes out in one `send` (at most one entry per
    /// connection: see `Conn::pump`).
    to_pump: Vec<ConnId>,
    /// Send coalescing window (`Tune::send_coalesce_us`); 0 = off.
    send_coalesce_us: u64,
    /// Connections whose queued sends are held, with their deadlines, the
    /// earliest first. An entry whose connection was sent or closed
    /// meanwhile (its `due` differs) is skipped when it comes up.
    held: VecDeque<(ConnId, Mono)>,
    stats: LoopStats,
    /// Monotonic nanoseconds when the last wait returned.
    awake_at: u64,
    /// How busy the loop was over the last second: spare-time work runs
    /// only with room (`busy::SPARE_BUSY_MAX_PCT`).
    load: LoopLoad,
    /// Spare time earned by idle waits and not yet spent (`SPARE_SHARE_DIV`).
    /// A slice may run past it: the debt (below 0) is paid by later waits
    /// before the next slice.
    spare_credit_ns: i64,
    /// For each `Input::Received` in `inputs`, in the same order: `awake_at`
    /// of the turn that reaped it (stats: the turn lag).
    received_at: VecDeque<u64>,
    /// Monotonic nanoseconds when the current `handle` call started.
    handle_at: u64,
    /// Completions of one reap (reused).
    cqes: Vec<(u64, i32, u32)>,
    /// Completions drained early by `push` when the CQ ring filled during a
    /// burst of >`RING_ENTRIES` SQEs, delivered on the next `reap`.
    pending_cqes: Vec<(u64, i32, u32)>,
    /// Machine timers that came due in one `fire_timers` (reused).
    due_timers: Vec<Token>,
    /// `allocations()` at the last report (feature `alloc-count`).
    allocations_seen: u64,
}

impl<M: Machine + StatsSource> Executor<M> {
    /// Bind the listeners and open the data directory. `listen` gives the
    /// address of each listener; `iowq` the io-wq worker limits
    /// `[bounded, unbounded]` (0 = kernel default); `recv` the receive
    /// ring's size (`RecvRingSize::ENGINE`). Without a receive ring
    /// (kernel before 5.19, or refused) it receives single-shot, as before;
    /// so it does if the kernel registers the ring but refuses multishot
    /// receives (5.19: see `recv_done`). `send_coalesce_us` is the send
    /// coalescing window (`Tune::send_coalesce_us`); `client_conns_max` the
    /// most client connections open at once (`client_conns_max()`).
    pub fn new(
        machine: M,
        data_dir: &Path,
        listen: &[(Listener, String)],
        iowq: [u32; 2],
        recv: RecvRingSize,
        send_coalesce_us: u64,
        client_conns_max: usize,
    ) -> io::Result<Self> {
        let (ring, mode) = new_ring()?;
        eprintln!("INFO io_uring mode: {}", mode);
        if iowq != [0, 0] {
            // Without a bound the kernel starts up to min(ring entries,
            // 4 x CPUs) workers for this thread's blocking file work. The
            // bound is this ring's (one per process): WAL syncs of all its
            // groups share it.
            match set_iowq_limits(&ring, iowq) {
                Ok(_) => eprintln!("INFO io-wq worker limits bounded {} unbounded {} (0 = kernel default)", iowq[0], iowq[1]),
                Err(e) => eprintln!("WARN io-wq worker limits {:?} not set: {}", iowq, e),
            }
        }
        let dir: OwnedFd = std::fs::File::open(data_dir)?.into();
        let syncer = SyncThread::spawn(dir.try_clone()?, Box::new(crate::syncfs::syncfs))?;
        let mut listeners = Vec::new();
        for (kind, addr) in listen {
            let l = TcpListener::bind(addr.as_str())
                .map_err(|e| io::Error::new(e.kind(), format!("bind {}: {}", addr, e)))?;
            listeners.push((*kind, l));
        }
        let recv_ring = if recv.buffers == 0 {
            eprintln!("INFO receives: single-shot (receive ring off)");
            None
        } else {
            match RecvRing::new(&ring, recv) {
                Ok(r) => {
                    eprintln!("INFO receives: multishot, ring of {} buffers of {} bytes in {}", r.bufs.len(), r.buffer_bytes, r.memory);
                    Some(r)
                }
                Err(e) => {
                    eprintln!("WARN receives: single-shot (receive buffer ring refused: {})", e);
                    None
                }
            }
        };
        eprintln!("INFO sends: coalescing window {} us (0 = off)", send_coalesce_us);
        eprintln!("INFO client connections: at most {}", client_conns_max);
        Ok(Self {
            ring,
            recv_ring,
            syncer,
            multishot: Multishot::Unproven,
            #[cfg(test)]
            refuse_multishot: false,
            #[cfg(test)]
            fail_syncs: false,
            #[cfg(test)]
            inject_enter_errors: VecDeque::new(),
            recv_bytes: recv.buffer_bytes.max(1),
            machine,
            data_dir: data_dir.to_path_buf(),
            dir,
            listeners,
            ops: Slab::new(),
            conns: Slab::new(),
            clients: 0,
            client_conns_max,
            client_buf_bytes: 0,
            client_buf_max: CLIENT_BUF_MAX_DEFAULT,
            clients_refused: 0,
            files: Slab::new(),
            reservations: VecDeque::new(),
            reserve_bytes: 0,
            timers: BTreeMap::new(),
            next_timer: 0,
            inputs: VecDeque::new(),
            out: Vec::new(),
            closing: Vec::new(),
            made_dirs: BTreeSet::new(),
            to_pump: Vec::new(),
            send_coalesce_us,
            held: VecDeque::new(),
            stats: LoopStats::new(),
            awake_at: mono_now().0,
            load: LoopLoad::new(mono_now().0),
            spare_credit_ns: 0,
            received_at: VecDeque::new(),
            handle_at: 0,
            cqes: Vec::new(),
            pending_cqes: Vec::new(),
            due_timers: Vec::new(),
            allocations_seen: allocations().unwrap_or(0),
        })
    }

    /// Set the global byte cap across all client send and `put_off` buffers.
    pub fn set_client_buf_max(&mut self, bytes: usize) {
        self.client_buf_max = bytes.max(CLIENT_BUF_MAX_DEFAULT);
    }

    /// Run until the machine exits (returns `Ok`) or the ring fails.
    pub fn run(&mut self) -> io::Result<()> {
        for i in 0..self.listeners.len() {
            self.arm_accept(i)?;
        }
        self.add_timer(mono_now().plus_ms(STATS_INTERVAL_MS), Timer::Stats);
        self.inputs.push_back(Input::Start);
        loop {
            self.stats.iteration();
            if self.drain_inputs()? {
                return self.stopped();
            }
            // Timers due now are handled in this turn, but never instead of
            // the submit and reap below: a machine that keeps setting
            // immediate timers must not starve its IO. If one is due again,
            // `wait` gets a zero timeout and does not block. Two passes: a
            // timer input (a tick) may arm an immediate timer (the node's
            // settle wake), which then still runs in this turn.
            for _ in 0..TIMER_PASSES {
                self.fire_timers()?;
                if self.drain_inputs()? {
                    return self.stopped();
                }
            }
            self.flush_sends()?;
            self.release_closing()?;
            self.wait()?;
            if !self.closing.is_empty() && self.ring.submission().is_empty() {
                self.closing.clear();
            }
            self.reap()?;
        }
    }

    /// Handle the queued inputs, at most `INPUTS_PER_DRAIN` and for about
    /// `DRAIN_NS`. True if the machine wants to exit.
    #[inline(never)]
    fn drain_inputs(&mut self) -> io::Result<bool> {
        let mut began = None;
        for _ in 0..INPUTS_PER_DRAIN {
            let Some(input) = self.next_input() else { break };
            let now = self.handle(input)?;
            if self.machine.should_exit() {
                return Ok(true);
            }
            let began = *began.get_or_insert(self.handle_at);
            if now.saturating_sub(began) >= DRAIN_NS && self.may_wait() {
                break;
            }
        }
        Ok(false)
    }

    /// The next input to handle. What a full client sent is put off; one
    /// that goes on asking and reads nothing is closed.
    fn next_input(&mut self) -> Option<Input> {
        loop {
            let input = self.inputs.pop_front()?;
            let Input::Received { conn, data } = input else { return Some(input) };
            let Some(c) = self.conns.get_mut(conn.0).filter(|c| c.is_full()) else { return Some(Input::Received { conn, data }) };
            self.received_at.pop_front();
            let len = data.len();
            c.put_off_bytes += len;
            c.put_off.push_back(data);
            self.client_buf_bytes = self.client_buf_bytes.saturating_add(len);
            if c.put_off_bytes > SEND_QUEUE_MAX {
                self.close_conn(conn);
            } else if self.client_buf_bytes > self.client_buf_max {
                self.shed_client_buffers();
            }
        }
    }

    /// `conn` has read enough of its answers: what it asked meanwhile is
    /// next, before anything it sent later.
    fn resume(&mut self, conn: ConnId) {
        let Some(c) = self.conns.get_mut(conn.0) else { return };
        if c.put_off.is_empty() || c.queue.plain_bytes > CLIENT_PAUSE_BYTES / 2 {
            return;
        }
        let put_off = std::mem::take(&mut c.put_off_bytes);
        self.client_buf_bytes = self.client_buf_bytes.saturating_sub(put_off);
        for data in std::mem::take(&mut c.put_off).into_iter().rev() {
            self.inputs.push_front(Input::Received { conn, data });
            self.received_at.push_front(self.awake_at);
        }
    }

    /// Whether the inputs left may wait for the next drain: timers may not,
    /// or slow ones would take the time of the inputs behind them turn after
    /// turn; nor may a long queue.
    fn may_wait(&self) -> bool {
        self.inputs.len() < INPUTS_PER_DRAIN && !matches!(self.inputs.front(), Some(Input::Timer { .. }))
    }

    /// Handle one input; the time when it was done (monotonic nanoseconds).
    fn handle(&mut self, input: Input) -> io::Result<u64> {
        let key = InputKey::of(&input);
        let start = mono_now();
        self.handle_at = start.0;
        if let Input::Received { conn, .. } = &input {
            let reaped = self.received_at.pop_front().unwrap_or(self.awake_at);
            if self.is_client(*conn) {
                self.stats.turn_lag(start.0.saturating_sub(reaped));
            }
        }
        let mut out = std::mem::take(&mut self.out);
        self.machine.handle(start, wall_ms(), input, &mut out);
        for o in out.drain(..) {
            self.exec(o)?;
        }
        self.out = out;
        let done = mono_now().0;
        self.stats.handled(key, done.saturating_sub(start.0));
        Ok(done)
    }

    /// One slice of the machine's spare-time work (`Machine::idle`), paid
    /// from the spare time earned.
    fn idle(&mut self) -> io::Result<()> {
        let start = mono_now();
        let mut out = std::mem::take(&mut self.out);
        self.machine.idle(start, wall_ms(), &mut out);
        for o in out.drain(..) {
            self.exec(o)?;
        }
        self.out = out;
        let took = mono_now().0.saturating_sub(start.0);
        self.spare_credit_ns = self.spare_credit_ns.saturating_sub(i64::try_from(took).unwrap_or(i64::MAX));
        self.load.spared(took);
        self.stats.idle(took);
        Ok(())
    }

    /// The machine exits: its last counters, with the totals since start
    /// (such as the disk bytes by stage), are printed once more.
    fn stopped(&mut self) -> io::Result<()> {
        print_stats(io::stderr(), &self.machine.stats_lines());
        Ok(())
    }

    /// Print the counters (the loop's, then the machine's) and reset them.
    fn report(&mut self) {
        if let Some(n) = allocations() {
            self.stats.allocated(n.wrapping_sub(self.allocations_seen));
            self.allocations_seen = n;
        }
        let limits = set_iowq_limits(&self.ring, [0, 0]).ok();
        let mut lines = self.stats.report(limits, iowq_threads());
        let rss = std::fs::read_to_string("/proc/self/status").ok().and_then(|s| parse_rss(&s));
        lines.push(memory_line(rss, malloc_totals(), &self.buffers()));
        let fds = process_fds().map_or_else(|| "unknown".to_string(), |n| n.to_string());
        lines.push(format!(
            "fds: process {}, files {}, connections {} (clients {}, refused {})",
            fds,
            self.files.len(),
            self.conns.len(),
            self.clients,
            std::mem::take(&mut self.clients_refused)
        ));
        lines.extend(self.machine.stats_lines());
        print_stats(io::stderr(), &lines);
        self.add_timer(mono_now().plus_ms(STATS_INTERVAL_MS), Timer::Stats);
    }

    /// Bytes held in the executor's buffers (capacities), for the memory
    /// line. Walks the operations and queues: once per report.
    fn buffers(&self) -> Buffers {
        let mut b = Buffers { recv: self.recv_ring.as_ref().map_or(0, RecvRing::bytes), ..Buffers::default() };
        for f in self.ops.values() {
            match &f.op {
                Op::RecvOne { buf, .. } => b.recv += buf.capacity(),
                Op::Send { batch, .. } | Op::SendPoll { batch, .. } => b.send_in_flight += batch.bytes(),
                Op::Write { buf, .. } | Op::Read { buf, .. } => b.file_io += buf.capacity(),
                _ => {}
            }
        }
        for c in self.conns.values() {
            b.send_queued += c.queue.held();
            for data in &c.put_off {
                b.inputs += data.capacity();
            }
        }
        for i in &self.inputs {
            b.inputs += match i {
                Input::Received { data, .. } => data.capacity(),
                Input::Read { result: Ok(data), .. } => data.capacity(),
                _ => 0,
            };
        }
        b
    }

    /// Queue inputs for due timers, in due order, ahead of the inputs a
    /// full drain left: a timer (the node's settle wake, its tick) never
    /// waits behind a backlog of received bytes.
    fn fire_timers(&mut self) -> io::Result<()> {
        let now = mono_now();
        let mut due = std::mem::take(&mut self.due_timers);
        while let Some(entry) = self.timers.first_entry() {
            let at = entry.key().0;
            if at > now {
                break;
            }
            match entry.remove() {
                Timer::Machine(token) => {
                    // `Mono(0)` means "at once", not a due time.
                    if at.0 != 0 {
                        self.stats.timer_late(now.0.saturating_sub(at.0));
                    }
                    due.push(token);
                }
                Timer::Accept(i) => self.arm_accept(i)?,
                Timer::Stats => self.report(),
                Timer::Reserve => self.reserve_piece()?,
            }
        }
        // Pushed to the front last one first, so they stay in due order.
        for token in due.drain(..).rev() {
            self.inputs.push_front(Input::Timer { token });
        }
        self.due_timers = due;
        Ok(())
    }

    /// Submit and sleep until a completion or the next timer.
    fn wait(&mut self) -> io::Result<()> {
        // Inputs left over from a full drain, or completions already
        // posted (or drained early by `push`): submit and reap, do not sleep
        // (and arm no kernel timer).
        let mut work_left = !self.inputs.is_empty() || !self.pending_cqes.is_empty() || !self.ring.completion().is_empty();
        let next = wake_at(self.timers.keys().next().map(|(at, _)| *at), self.held.front().map(|&(_, due)| due));
        // It would sleep: with spare time earned, one slice of the machine's
        // spare-time work, then look for completions again without sleeping.
        let spare_work = self.load.has_room() && self.machine.wants_idle();
        if spare_work && self.spare_credit_ns > 0 && wait_for(work_left, next, mono_now()) != WaitFor::Nothing {
            self.idle()?;
            work_left = true;
        }
        let entered_at = mono_now().0;
        let cpu_at = if spare_work { thread_cpu_ns() } else { 0 };
        let turn_ns = entered_at.saturating_sub(self.awake_at);
        if self.load.worked(entered_at, turn_ns) {
            self.inputs.push_back(Input::Load { busy: self.load.is_busy() });
            work_left = true;
        }
        self.stats.waiting(turn_ns);
        self.stats.entered();
        let mut how = wait_for(work_left, next, mono_now());
        if spare_work {
            how = how.at_most(SPARE_PROBE_NS);
        }
        let result = self.enter_wait(how);
        self.awake_at = mono_now().0;
        let slept = self.awake_at.saturating_sub(entered_at);
        self.stats.woke(slept);
        if spare_work && how != WaitFor::Nothing {
            // A wait that asked for a time sleeps no longer than that: past
            // it, the thread was waiting for a CPU, not idle.
            let asked = if let WaitFor::Ns(ns) = how { ns } else { u64::MAX };
            let idle = slept.min(asked).saturating_sub(thread_cpu_ns().saturating_sub(cpu_at));
            let earned = i64::try_from(idle / SPARE_SHARE_DIV).unwrap_or(i64::MAX);
            self.spare_credit_ns = self.spare_credit_ns.saturating_add(earned).min(SPARE_CREDIT_MAX_NS);
        }
        match result {
            Ok(_) => Ok(()),
            Err(e) if matches!(e.raw_os_error(), Some(libc::ETIME) | Some(libc::EINTR) | Some(libc::EBUSY) | Some(libc::EAGAIN)) => Ok(()),
            Err(e) => Err(e),
        }
    }

    fn enter_wait(&mut self, how: WaitFor) -> io::Result<usize> {
        #[cfg(test)]
        if let Some(errno) = self.inject_enter_errors.pop_front() {
            return Err(io::Error::from_raw_os_error(errno));
        }
        match how {
            WaitFor::Nothing => self.submit_no_wait(),
            WaitFor::Ns(ns) => {
                let ts = types::Timespec::new().sec(ns / 1_000_000_000).nsec((ns % 1_000_000_000) as u32);
                let args = types::SubmitArgs::new().timespec(&ts);
                self.ring.submitter().submit_with_args(1, &args)
            }
            WaitFor::Completion => self.ring.submitter().submit_and_wait(1),
        }
    }

    /// Close the descriptors waiting in `closing` before the wait sleeps
    /// (a closed connection or a shed read handle used to stay open in the
    /// kernel until the wait returned). They wait only for the entries
    /// that may name them to be submitted: once nothing is left unsubmitted,
    /// they close; otherwise once a later submit empties the submission queue.
    fn release_closing(&mut self) -> io::Result<()> {
        if self.closing.is_empty() {
            return Ok(());
        }
        if !self.ring.submission().is_empty() {
            self.stats.entered();
            match self.ring.submit() {
                Ok(_) => {}
                // Tried again by the wait.
                Err(e) if matches!(e.raw_os_error(), Some(libc::EINTR) | Some(libc::EBUSY) | Some(libc::EAGAIN)) => {}
                Err(e) => return Err(e),
            }
        }
        if self.ring.submission().is_empty() {
            self.closing.clear();
        }
        Ok(())
    }

    /// Submit the queued entries and post the completions that are ready,
    /// without waiting for any: one enter with `GETEVENTS` and no wanted
    /// count (a zero timeout would also arm a kernel timer and end in
    /// `ETIME`).
    fn submit_no_wait(&mut self) -> io::Result<usize> {
        let queued = u32::try_from(self.ring.submission().len()).unwrap_or(u32::MAX);
        // SAFETY: no argument pointer (`None`); `queued` is the submission
        // queue's own count of entries pushed and not yet submitted.
        unsafe { self.ring.submitter().enter::<libc::sigset_t>(queued, 0, ENTER_GETEVENTS, None) }
    }

    fn reap(&mut self) -> io::Result<()> {
        let mut done = std::mem::take(&mut self.cqes);
        done.clear();
        done.append(&mut self.pending_cqes);
        done.extend(self.ring.completion().map(|c| (c.user_data(), c.result(), c.flags())));
        self.stats.reaped(done.len() as u64);
        let now = mono_now().0;
        let mut result = Ok(());
        for &(id, res, flags) in &done {
            if io_uring::cqueue::more(flags) {
                // A multishot receive result; the op stays armed.
                let recv = match self.ops.get_mut(id) {
                    Some(f) => {
                        let latency = now.saturating_sub(f.at);
                        f.at = now;
                        match f.op {
                            Op::Recv { conn } => Some((f.kind, f.tag, latency, conn)),
                            _ => None,
                        }
                    }
                    None => None,
                };
                match recv {
                    Some((kind, tag, latency, conn)) => {
                        self.stats.completed_more(kind, tag, latency, res);
                        result = self.recv_done(conn, res, flags, true);
                    }
                    None => self.give_back(flags),
                }
            } else if let Some(f) = self.ops.remove(id) {
                self.stats.completed(f.kind, f.tag, now.saturating_sub(f.at), res);
                result = self.complete(f.op, res, flags);
            } else {
                self.give_back(flags);
            }
            if result.is_err() {
                break;
            }
        }
        self.cqes = done;
        // Buffers given back in this pass reach the kernel before the next
        // submit (and before any receive re-armed in it).
        self.publish_recv_buffers();
        result
    }

    /// Make every ring buffer given back so far visible to the kernel.
    fn publish_recv_buffers(&self) {
        if let Some(r) = &self.recv_ring {
            r.publish();
        }
    }

    /// A completion that carries a ring buffer nobody takes: back it goes.
    fn give_back(&mut self, flags: u32) {
        if let Some(bid) = io_uring::cqueue::buffer_select(flags) {
            if let Some(r) = self.recv_ring.as_mut() {
                let _ = r.take(bid, 0);
            }
        }
    }

    /// `Output::SyncFs`: ask the syncfs thread, and read its answer
    /// through the ring. The engine runs one at a time; a second while one
    /// runs is its bug, answered `EBUSY` (which stops it).
    fn syncfs(&mut self, token: Token) -> io::Result<()> {
        if self.syncer.running() {
            self.inputs.push_back(Input::Synced { token, result: Err(IoError::Os(libc::EBUSY)) });
            return Ok(());
        }
        let (fd, buf) = self.syncer.answer_target();
        let e = opcode::Read::new(types::Fd(fd), buf, 8).build();
        // SAFETY: `buf` is the syncer's boxed answer, which outlives the
        // ring (dropped after it); `fd` is its `done` eventfd, likewise.
        unsafe { self.push(e, Op::Syncfs { token })? };
        self.syncer.ask()
    }

    /// A sync ended. After one that failed the kernel keeps what it could
    /// not write as if it were on disk, and tells nobody again: a restarted
    /// engine would read it and count it as stored. So the files' pages go
    /// from memory (the engine stops on this error), and the next start
    /// knows (`count_failed_sync`).
    fn synced(&mut self, token: Token, result: Result<(), IoError>) {
        if result.is_err() {
            for f in self.files.values() {
                // SAFETY: plain advice on an open descriptor; no memory is passed.
                unsafe { libc::posix_fadvise(f.fd.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
            }
            if let Err(e) = crate::count_failed_sync(&self.data_dir) {
                eprintln!("ERROR a sync failed, and that could not be noted for the next start: {e}");
            }
        }
        self.inputs.push_back(Input::Synced { token, result });
    }

    /// Test only: make the syncfs thread run `call` instead of `syncfs`.
    #[cfg(test)]
    fn replace_syncfs(&mut self, call: crate::syncfs::SyncCall) {
        self.syncer = SyncThread::spawn(self.dir.try_clone().expect("dir"), call).expect("syncfs thread");
    }


    /// Push one entry; `op` keeps what it points at alive until completion.
    ///
    /// SAFETY (for callers): every pointer in `entry` must point into `op`
    /// (heap memory it owns), into `self.dir`, or be a descriptor that stays
    /// open until the entry is submitted.
    unsafe fn push(&mut self, entry: io_uring::squeue::Entry, op: Op) -> io::Result<()> {
        let (kind, tag) = op_key(&op);
        let Some(id) = self.ops.insert(InFlight { op, kind, tag, at: mono_now().0 }) else {
            return Err(io::Error::other("operation table full"));
        };
        let entry = entry.user_data(id);
        self.stats.submitted(kind, tag);
        loop {
            // SAFETY: guaranteed by this function's contract; `op` is now in
            // `self.ops` and stays there until its completion is reaped.
            if unsafe { self.ring.submission().push(&entry) }.is_ok() {
                return Ok(());
            }
            // Queue full: hand it to the kernel and retry. Ring buffers given
            // back so far in this pass are published first: a receive
            // re-armed in this submit would otherwise find them missing
            // (`ENOBUFS`).
            self.submit_for_room()?;
        }
    }

    /// Submit queued entries to make room in a full submission queue,
    /// retrying transient kernel errors (`EINTR`, `EBUSY`, `EAGAIN`) and
    /// draining ready completions when the CQ ring is under pressure.
    fn submit_for_room(&mut self) -> io::Result<()> {
        let mut get_events = false;
        loop {
            self.publish_recv_buffers();
            self.stats.entered();
            match self.enter_for_room(get_events) {
                Ok(_) => return Ok(()),
                Err(e) if e.raw_os_error() == Some(libc::EINTR) => {}
                Err(e) if matches!(e.raw_os_error(), Some(libc::EBUSY) | Some(libc::EAGAIN)) => {
                    let drained = self.drain_cqes();
                    if get_events && drained == 0 {
                        std::thread::yield_now();
                    }
                    get_events = true;
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn enter_for_room(&mut self, get_events: bool) -> io::Result<usize> {
        #[cfg(test)]
        if let Some(errno) = self.inject_enter_errors.pop_front() {
            return Err(io::Error::from_raw_os_error(errno));
        }
        if get_events { self.submit_no_wait() } else { self.ring.submit() }
    }

    /// Drain ready completions from the CQ ring into `pending_cqes` so the
    /// kernel has room to flush CQ overflow entries before `reap` runs.
    fn drain_cqes(&mut self) -> usize {
        let before = self.pending_cqes.len();
        self.pending_cqes.extend(self.ring.completion().map(|c| (c.user_data(), c.result(), c.flags())));
        self.pending_cqes.len() - before
    }

    // ----- outputs --------------------------------------------------------

    fn exec(&mut self, o: Output) -> io::Result<()> {
        match o {
            Output::Connect { token, addr } => self.connect(token, &addr),
            Output::Send { conn, data } => self.send(conn, data, false),
            Output::SendBulk { conn, data } => self.send(conn, data, true),
            Output::Close { conn } => {
                self.close_after_sends(conn);
                Ok(())
            }
            Output::Open { token, path, create } => self.open(token, &path, create),
            Output::Write { token, file, offset, data } => self.write(token, file, data, offset, 0),
            Output::Sync { token, file } => {
                let Some(fd) = self.files.get(file.0).map(|f| f.fd.as_raw_fd()) else {
                    self.inputs.push_back(Input::Synced { token, result: Err(IoError::Os(libc::EBADF)) });
                    return Ok(());
                };
                let e = opcode::Fsync::new(types::Fd(fd)).flags(types::FsyncFlags::DATASYNC).build();
                // SAFETY: no pointers; `fd` stays open until after submit
                // (CloseFile defers the close through `closing`).
                unsafe { self.push(e, Op::Fsync { token }) }
            }
            Output::SyncFs { token } => self.syncfs(token),
            Output::Allocate { token, file, len } => self.allocate(token, file, len),
            Output::Read { token, file, offset, len } => {
                // Capacity only: the kernel fills it, nothing is zeroed
                // first.
                let want = (len as usize).min(IO_MAX);
                self.read(token, file, plinth_core::buf::take(want), offset, want, true)
            }
            Output::CloseFile { file } => {
                if let Some(f) = self.files.remove(file.0) {
                    self.closing.push(f.fd);
                }
                Ok(())
            }
            Output::List { token, path } => {
                let result = self.list(&path);
                self.inputs.push_back(Input::Listed { token, result });
                Ok(())
            }
            Output::Remove { token, path } => self.unlink(token, &path, 0),
            Output::RemoveDir { token, path } => {
                // Made again for the next file in it.
                self.made_dirs.remove(Path::new(&path));
                self.unlink(token, &path, libc::AT_REMOVEDIR)
            }
            Output::Rename { token, from, to } => match (checked(&from), checked(&to)) {
                (Ok(f), Ok(t)) => {
                    if let Err(err) = self.make_parents(&to) {
                        self.inputs.push_back(Input::Done { token, result: Err(err) });
                        return Ok(());
                    }
                    // A directory: made again for the next file in it.
                    self.made_dirs.remove(Path::new(&from));
                    let d = types::Fd(self.dir.as_raw_fd());
                    let e = opcode::RenameAt::new(d, f.as_ptr(), d, t.as_ptr()).build();
                    // SAFETY: both paths are owned by the op; dir fd as above.
                    unsafe { self.push(e, Op::Rename { token, _from: f, _to: t }) }
                }
                (Err(err), _) | (_, Err(err)) => {
                    self.inputs.push_back(Input::Done { token, result: Err(err) });
                    Ok(())
                }
            },
            Output::SyncDir { token, path } => {
                let p = if path.is_empty() { Ok(CString::from(c".")) } else { checked(&path) };
                match p {
                    Ok(p) => {
                        let flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC;
                        let e = opcode::OpenAt::new(types::Fd(self.dir.as_raw_fd()), p.as_ptr()).flags(flags).build();
                        // SAFETY: path owned by the op; dir fd as above.
                        unsafe { self.push(e, Op::DirOpen { token, _path: p }) }
                    }
                    Err(err) => {
                        self.inputs.push_back(Input::Done { token, result: Err(err) });
                        Ok(())
                    }
                }
            }
            Output::SetTimer { token, at } => {
                self.add_timer(at, Timer::Machine(token));
                Ok(())
            }
        }
    }

    fn allocate(&mut self, token: Token, file: FileId, len: u64) -> io::Result<()> {
        let Some(f) = self.files.get_mut(file.0) else {
            self.inputs.push_back(Input::Allocated { token, result: Err(IoError::Os(libc::EBADF)) });
            return Ok(());
        };
        #[cfg(feature = "log-grow")]
        if !f.memory && token.tag == plinth_core::io::tag::LOG {
            f.log_reservation = len;
        }
        if !f.memory || len <= RESERVE_PIECE || len > RESERVE_QUEUE_BYTES - self.reserve_bytes {
            let fd = f.fd.as_raw_fd();
            return self.fallocate(fd, 0, len, Op::Allocate { token });
        }
        self.reserve_bytes += len;
        self.reservations.push_back(Reservation { token, file, len, next: 0 });
        if self.reservations.len() == 1 {
            self.reserve_piece()?;
        }
        Ok(())
    }

    fn reserve_piece(&mut self) -> io::Result<()> {
        let Some(r) = self.reservations.front_mut() else { return Ok(()) };
        let token = r.token;
        // A close and reuse of the same slot invalidates the old generation.
        let Some(fd) = self.files.get(r.file.0).map(|f| f.fd.as_raw_fd()) else {
            return self.reserved(token, Err(IoError::Os(libc::EBADF)));
        };
        // With little free space let the kernel try the whole range in
        // one call, so a request that cannot fit leaves no prefix behind.
        let offset = r.next;
        let whole = offset == 0 && filesystem(fd).is_none_or(|st| {
            let free = st.f_bavail.saturating_mul(u64::try_from(st.f_bsize).unwrap_or(0));
            free / 2 < r.len
        });
        let bytes = if whole { r.len } else { (r.len - offset).min(RESERVE_PIECE) };
        r.next += bytes;
        self.fallocate(fd, offset, bytes, Op::Reserve { token })
    }

    fn fallocate(&mut self, fd: RawFd, offset: u64, len: u64, op: Op) -> io::Result<()> {
        // Reserve blocks without moving the real end of the data. A
        // write can run ahead of any piece, even on the same file.
        let e = opcode::Fallocate::new(types::Fd(fd), len).offset(offset).mode(libc::FALLOC_FL_KEEP_SIZE).build();
        // SAFETY: no pointers. CloseFile keeps the fd in `closing` until
        // after submit. Each later piece looks up the file again.
        unsafe { self.push(e, op) }
    }

    fn reserved(&mut self, token: Token, result: Result<(), IoError>) -> io::Result<()> {
        let Some(r) = self.reservations.front().filter(|r| r.token == token) else {
            return Err(io::Error::other("unexpected reservation completion"));
        };
        if result.is_err() || r.next == r.len {
            self.reserve_bytes -= r.len;
            self.reservations.pop_front();
            self.inputs.push_back(Input::Allocated { token, result });
        }
        if !self.reservations.is_empty() {
            let at = if self.load.has_room() { Mono(0) } else { mono_now().plus_ms(RESERVE_GAP_MS) };
            self.add_timer(at, Timer::Reserve);
        }
        Ok(())
    }

    fn add_timer(&mut self, at: Mono, t: Timer) {
        self.next_timer += 1;
        self.timers.insert((at, self.next_timer), t);
    }

    fn arm_accept(&mut self, i: usize) -> io::Result<()> {
        let Some((_, l)) = self.listeners.get(i) else { return Ok(()) };
        let e = opcode::Accept::new(types::Fd(l.as_raw_fd()), std::ptr::null_mut(), std::ptr::null_mut())
            .flags(libc::SOCK_CLOEXEC)
            .build();
        // SAFETY: null address pointers are allowed (peer address not
        // wanted); the listener lives as long as the executor.
        unsafe { self.push(e, Op::Accept { listener: i }) }
    }

    fn connect(&mut self, token: Token, addr: &str) -> io::Result<()> {
        // Only literal "ip:port" addresses: name resolution would block the
        // loop. The helper hands out addresses from etcd as literals.
        let Ok(sa) = addr.parse::<SocketAddr>() else {
            self.inputs.push_back(Input::ConnectFailed { token });
            return Ok(());
        };
        let addr = Box::new(SockAddr::new(sa));
        // The engine only connects to peers (clients and the helper connect
        // to it).
        let fd = match peer_socket(addr.domain()) {
            Ok(fd) => fd,
            Err(_) => {
                self.inputs.push_back(Input::ConnectFailed { token });
                return Ok(());
            }
        };
        let (ptr, len) = addr.ptr_len();
        let e = opcode::Connect::new(types::Fd(fd.as_raw_fd()), ptr, len).build();
        // SAFETY: the address is boxed in the op, the socket fd is owned by
        // the op; both live until the completion.
        unsafe { self.push(e, Op::Connect { token, fd, _addr: addr }) }
    }

    /// A new connection; `client`: accepted on the client listener.
    fn add_conn(&mut self, fd: OwnedFd, client: bool) -> io::Result<ConnId> {
        set_nodelay(fd.as_raw_fd());
        set_keepalive(fd.as_raw_fd());
        let conn = Conn {
            fd,
            sending: false,
            polling: false,
            closing: false,
            queue: SendQueue::default(),
            pump: false,
            due: None,
            spare: None,
            client,
            recvs: 0,
            queued_at: 0,
            put_off: VecDeque::new(),
            put_off_bytes: 0,
        };
        let id = ConnId(self.conns.insert(conn).ok_or_else(|| io::Error::other("connection table full"))?);
        if client {
            self.clients += 1;
        }
        self.arm_recv(id)?;
        Ok(id)
    }

    /// Arm the connection's multishot receive: each result lands in a
    /// buffer the kernel picks from the receive ring, and the one SQE keeps
    /// serving until a completion without `more`.
    fn arm_recv(&mut self, conn: ConnId) -> io::Result<()> {
        if self.recv_ring.is_none() || self.multishot == Multishot::Refused {
            return self.arm_recv_one(conn, alloc_recv_buf(self.recv_bytes));
        }
        #[cfg(test)]
        if self.refuse_multishot && self.multishot == Multishot::Unproven {
            // As a kernel before 6.0: the receive completes at once.
            return self.recv_done(conn, -libc::EINVAL, 0, false);
        }
        let Some(c) = self.conns.get(conn.0) else { return Ok(()) };
        let e = opcode::RecvMulti::new(types::Fd(c.fd.as_raw_fd()), RECV_GROUP).build();
        // SAFETY: no pointer of ours: the kernel writes into ring buffers,
        // owned by `recv_ring`, which is dropped after the ring. The socket
        // stays open until after the submit that carries this entry
        // (closes go through `closing`).
        unsafe { self.push(e, Op::Recv { conn }) }
    }

    /// Without a receive ring: one receive into `buf`'s spare capacity
    /// (emptied first; never zero-filled: the completion sets the length to
    /// what the kernel wrote).
    fn arm_recv_one(&mut self, conn: ConnId, mut buf: Vec<u8>) -> io::Result<()> {
        let Some(c) = self.conns.get(conn.0) else { return Ok(()) };
        let fd = c.fd.as_raw_fd();
        buf.clear();
        buf.reserve(self.recv_bytes);
        let len = u32::try_from(buf.capacity()).unwrap_or(u32::MAX);
        let e = opcode::Recv::new(types::Fd(fd), buf.as_mut_ptr(), len).build();
        // SAFETY: the kernel writes at most `len` bytes, all inside the
        // buffer's allocation (`len` <= its capacity). The allocation is
        // owned by the op (heap memory, not moved by moving the Vec); the
        // socket stays open until after the submit that carries this entry
        // (closes go through `closing`).
        unsafe { self.push(e, Op::RecvOne { conn, buf }) }
    }

    /// A single-shot receive of `conn` ended: hand the bytes on (a short
    /// receive copied, a long one with its buffer) and arm the next.
    fn recv_one_done(&mut self, conn: ConnId, mut buf: Vec<u8>, res: i32) -> io::Result<()> {
        self.stats.received();
        if !self.conns.contains(conn.0) {
            plinth_core::buf::recycle(buf);
            return Ok(());
        }
        if res > 0 {
            // The kernel wrote `res` bytes, at most the length we passed
            // (the capacity); the `min` only guards that.
            let n = (res.unsigned_abs() as usize).min(buf.capacity());
            // SAFETY: the first `n` bytes of the allocation were written by
            // this recv (its result), so they are initialised, and `n` is
            // within the capacity.
            unsafe { buf.set_len(n) };
            if self.is_client(conn) {
                // The receive asked for the whole capacity.
                self.stats.client_received(n, n >= buf.capacity());
            }
            let data = if n < self.recv_bytes / 4 {
                copy_recv_slice(&buf)
            } else {
                std::mem::replace(&mut buf, alloc_recv_buf(self.recv_bytes))
            };
            self.queue_received(conn, data);
            self.arm_recv_one(conn, buf)
        } else if res == -libc::EINTR || res == -libc::EAGAIN {
            self.arm_recv_one(conn, buf)
        } else {
            plinth_core::buf::recycle(buf);
            self.close_conn(conn);
            Ok(())
        }
    }

    /// Queue received bytes for the machine, with the time this turn's
    /// wait returned (the turn lag starts there).
    fn queue_received(&mut self, conn: ConnId, data: Vec<u8>) {
        if let Some(c) = self.conns.get_mut(conn.0).filter(|c| !c.client) {
            if c.recvs % DELAY_ACKS_EVERY == 0 {
                delay_acks(c.fd.as_raw_fd());
            }
            c.recvs = c.recvs.wrapping_add(1);
        }
        self.inputs.push_back(Input::Received { conn, data });
        self.received_at.push_back(self.awake_at);
    }

    /// True if `conn` is open and came from the client listener.
    fn is_client(&self, conn: ConnId) -> bool {
        self.conns.get(conn.0).is_some_and(|c| c.client)
    }

    /// One receive result of `conn` (`more`: its multishot stays armed).
    /// The ring buffer, if any, goes back first, even if the connection is
    /// gone.
    fn recv_done(&mut self, conn: ConnId, res: i32, flags: u32, more: bool) -> io::Result<()> {
        self.stats.received();
        let data = match io_uring::cqueue::buffer_select(flags) {
            Some(bid) => self.recv_ring.as_mut().and_then(|r| r.take(bid, usize::try_from(res).unwrap_or(0))),
            None => None,
        };
        if !self.conns.contains(conn.0) {
            return Ok(());
        }
        if let Some(data) = data.filter(|d| !d.is_empty()) {
            if self.is_client(conn) {
                // A multishot receive fills at most one ring buffer.
                self.stats.client_received(data.len(), data.len() >= self.recv_bytes);
            }
            self.queue_received(conn, data);
        }
        if res > 0 {
            self.multishot = Multishot::Works;
        }
        if more {
            return Ok(());
        }
        if res == -libc::EINVAL && self.multishot != Multishot::Works {
            // Kernel 5.19 registers the buffer ring but has no multishot
            // receive: every one fails at once. Receive single-shot from
            // now on (this connection and all later ones). Connections that
            // armed one before the first refusal came back get theirs too,
            // after the switch: each falls back the same way. The ring stays
            // registered: a multishot of another connection may still be
            // armed and write into it.
            if self.multishot == Multishot::Unproven {
                self.multishot = Multishot::Refused;
                eprintln!("WARN receives: single-shot (multishot receive refused: EINVAL)");
            }
            return self.arm_recv(conn);
        }
        // The multishot ended: out of ring buffers, interrupted, or ended by
        // the kernel after data: arm it again. End of stream or an error:
        // close (`close_conn`'s shutdown is also what ends a multishot).
        if res > 0 || res == -libc::ENOBUFS || res == -libc::EINTR || res == -libc::EAGAIN {
            self.stats.recv_rearmed();
            self.arm_recv(conn)
        } else {
            self.close_conn(conn);
            Ok(())
        }
    }

    /// Queue `data` for `conn`; `bulk`: a `SendBulk` buffer, which waits
    /// behind every `Send` buffer and is dropped at the cap.
    fn send(&mut self, conn: ConnId, data: Vec<u8>, bulk: bool) -> io::Result<()> {
        let Some(c) = self.conns.get_mut(conn.0) else { return Ok(()) };
        if data.is_empty() || c.closing {
            // Closed by the machine: its `Closed` is on the way.
            return Ok(());
        }
        let client = c.client;
        let len = data.len();
        let was_empty = c.queue.is_empty();
        match c.queue.push(data, bulk, client) {
            Pushed::Queued => {}
            Pushed::Dropped => {
                // Bulk between engines that does not drain: dropped, the
                // connection and its control frames stay up.
                self.stats.bulk_dropped();
                return Ok(());
            }
            Pushed::Full => {
                // A reader that does not read: drop it.
                self.close_conn(conn);
                return Ok(());
            }
        }
        if was_empty {
            c.queued_at = self.handle_at;
        }
        let sending_or_pump = c.sending || c.pump;
        let unsent = c.queue.unsent();
        let bufs = c.queue.bufs();
        if client && !bulk {
            self.client_buf_bytes = self.client_buf_bytes.saturating_add(len);
            if self.client_buf_bytes > self.client_buf_max {
                self.shed_client_buffers();
                if !self.conns.contains(conn.0) {
                    return Ok(());
                }
            }
        }
        if sending_or_pump {
            // Sent after the send in flight, or at the end of this turn.
            return Ok(());
        }
        // Not sending, so every unsent byte is in the queue.
        if send_at_once(self.send_coalesce_us, unsent, bufs) {
            self.mark_pump(conn);
        } else if let Some(c) = self.conns.get_mut(conn.0).filter(|c| c.due.is_none()) {
            let due = mono_now().plus_us(self.send_coalesce_us);
            c.due = Some(due);
            self.held.push_back((conn, due));
        }
        Ok(())
    }

    /// Close the slow client connection(s) holding the most queued reply +
    /// `put_off` bytes until total client buffer bytes are back within
    /// `client_buf_max`. Runs only on global overload.
    fn shed_client_buffers(&mut self) {
        while self.client_buf_bytes > self.client_buf_max {
            let victim = self
                .conns
                .iter()
                .filter(|(_, c)| c.client)
                .map(|(id, c)| (ConnId(id), c.queue.plain_bytes.saturating_add(c.put_off_bytes)))
                .filter(|&(_, bytes)| bytes > 0)
                .max_by_key(|&(_, bytes)| bytes);
            let Some((conn, _)) = victim else { break };
            self.close_conn(conn);
        }
    }

    /// Start the connection's queued sends before the next wait (unless a
    /// send is in flight: its completion marks it again). A hold ends.
    fn mark_pump(&mut self, conn: ConnId) {
        let Some(c) = self.conns.get_mut(conn.0) else { return };
        if !c.sending && !c.pump && !c.queue.is_empty() {
            c.pump = true;
            c.due = None;
            self.to_pump.push(conn);
        }
    }

    /// Mark the held connections whose deadline has come. No clock reading
    /// while nothing is held.
    fn release_held(&mut self) {
        if self.held.is_empty() {
            return;
        }
        let now = mono_now();
        while let Some((conn, due)) = take_due(&mut self.held, now) {
            if self.conns.get(conn.0).is_some_and(|c| c.due == Some(due)) {
                self.mark_pump(conn);
            }
        }
    }

    /// Start the sends of every marked connection.
    fn flush_sends(&mut self) -> io::Result<()> {
        self.release_held();
        let mut pump = std::mem::take(&mut self.to_pump);
        let mut result = Ok(());
        for conn in pump.drain(..) {
            if let Some(c) = self.conns.get_mut(conn.0) {
                c.pump = false;
            }
            if result.is_ok() {
                result = self.pump_send(conn);
            }
        }
        // Keep the allocation (nothing marks a connection while pumping).
        pump.append(&mut self.to_pump);
        self.to_pump = pump;
        result
    }

    /// One `sendmsg` with as much of the queue as `SEND_BATCH_BYTES` and
    /// `SEND_IOVS_MAX` allow, `Send` buffers first: the frames of a whole
    /// loop pass in one send, without joining them into one buffer first.
    fn pump_send(&mut self, conn: ConnId) -> io::Result<()> {
        let Some(c) = self.conns.get_mut(conn.0) else { return Ok(()) };
        if c.sending || c.queue.is_empty() {
            return Ok(());
        }
        if c.client {
            self.stats.send_wait(mono_now().0.saturating_sub(c.queued_at));
        }
        let mut batch = c.spare.take().unwrap_or_else(SendBatch::new);
        (batch.len, batch.bulk_len) = c.queue.take(SEND_BATCH_BYTES, SEND_IOVS_MAX, &mut batch.bufs);
        c.sending = true;
        let fd = c.fd.as_raw_fd();
        self.stats.send_started(batch.bufs.len(), batch.len);
        self.push_send(conn, fd, batch)
    }

    /// Send the rest of `batch`. `MSG_DONTWAIT` makes the request no-wait
    /// in the kernel (io_uring/net.c sets `REQ_F_NOWAIT`): on a full socket
    /// it completes at once, short or with `EAGAIN`, instead of arming an
    /// internal poll that may fall back to an io-wq worker thread. The loop
    /// then waits for room itself (`wait_room`), so a send never blocks a
    /// worker.
    fn push_send(&mut self, conn: ConnId, fd: RawFd, mut batch: SendBatch) -> io::Result<()> {
        let client = self.conns.get(conn.0).is_some_and(|c| c.client);
        batch.aim(if client { CLIENT_SEND_PIECE_BYTES } else { usize::MAX });
        let flags = (libc::MSG_NOSIGNAL | libc::MSG_DONTWAIT) as u32;
        let e = opcode::SendMsg::new(types::Fd(fd), &*batch.msg).flags(flags).build();
        // SAFETY: `msg` points at `iov`, `iov` into `bufs`: heap memory
        // owned by the op until its completion (moving the batch into the
        // op moves none of it); fd as in recv.
        unsafe { self.push(e, Op::Send { conn, batch }) }
    }

    /// The machine closes `conn`. Frames it queued before (in this turn,
    /// or held by the coalescing window) go out first: the connection
    /// closes once they are sent. A closing connection never waits for
    /// room: a full socket (a peer that does not read) closes it at once,
    /// with what did not fit, so `Closed` always follows soon.
    fn close_after_sends(&mut self, conn: ConnId) {
        let Some(c) = self.conns.get_mut(conn.0) else { return };
        let drained = c.queue.is_empty() && !c.sending;
        if drained || c.polling {
            self.close_conn(conn);
            return;
        }
        c.closing = true;
        // Sent before the next wait (or after the send in flight).
        self.mark_pump(conn);
    }

    /// The socket is full: wait for room with a one-shot poll, then send
    /// the rest of `batch`. A closing connection closes instead.
    fn wait_room(&mut self, conn: ConnId, fd: RawFd, batch: SendBatch) -> io::Result<()> {
        let Some(c) = self.conns.get_mut(conn.0) else { return Ok(()) };
        if c.closing {
            self.close_conn(conn);
            return Ok(());
        }
        c.polling = true;
        self.stats.send_would_block();
        let e = opcode::PollAdd::new(types::Fd(fd), libc::POLLOUT as u32).build();
        // SAFETY: no pointers (the batch only rides along); fd as in recv.
        unsafe { self.push(e, Op::SendPoll { conn, batch }) }
    }

    /// Close a connection and tell the machine (once).
    fn close_conn(&mut self, conn: ConnId) {
        if let Some(c) = self.conns.remove(conn.0) {
            if c.client {
                self.clients = self.clients.saturating_sub(1);
                self.client_buf_bytes = self.client_buf_bytes.saturating_sub(c.queue.plain_bytes.saturating_add(c.put_off_bytes));
            }
            if !c.put_off.is_empty() {
                for data in c.put_off {
                    plinth_core::buf::recycle(data);
                }
                self.drop_received(conn);
            }
            shutdown(c.fd.as_raw_fd());
            self.closing.push(c.fd);
            self.inputs.push_back(Input::Closed { conn });
        }
    }

    /// Discard queued receives of `conn` (and their timestamps) so nothing
    /// sent after dropped `put_off` bytes is handed to the machine.
    fn drop_received(&mut self, conn: ConnId) {
        for _ in 0..self.inputs.len() {
            let Some(input) = self.inputs.pop_front() else { break };
            match input {
                Input::Received { conn: id, data } => {
                    let at = self.received_at.pop_front();
                    if id == conn {
                        plinth_core::buf::recycle(data);
                    } else {
                        self.inputs.push_back(Input::Received { conn: id, data });
                        if let Some(at) = at {
                            self.received_at.push_back(at);
                        }
                    }
                }
                other => self.inputs.push_back(other),
            }
        }
    }

    fn unlink(&mut self, token: Token, path: &str, flags: i32) -> io::Result<()> {
        match checked(path) {
            Ok(p) => {
                let e = opcode::UnlinkAt::new(types::Fd(self.dir.as_raw_fd()), p.as_ptr()).flags(flags).build();
                // SAFETY: the path is owned by the op; the dir fd lives as
                // long as the executor.
                unsafe { self.push(e, Op::Unlink { token, _path: p }) }
            }
            Err(err) => {
                self.inputs.push_back(Input::Done { token, result: Err(err) });
                Ok(())
            }
        }
    }

    /// Create the parent directories of `path` (blocking `mkdir`, only the
    /// first time a directory is seen: io_uring's `mkdirat` would need one
    /// chained operation per level, and new directories are rare — one per
    /// group or file kind).
    fn make_parents(&mut self, path: &str) -> Result<(), IoError> {
        let Some(parent) = Path::new(path).parent() else { return Ok(()) };
        if parent.as_os_str().is_empty() || self.made_dirs.contains(parent) {
            return Ok(());
        }
        std::fs::create_dir_all(self.data_dir.join(parent)).map_err(|e| std_error(&e))?;
        if self.made_dirs.len() >= MADE_DIRS_MAX {
            self.made_dirs.clear();
        }
        self.made_dirs.insert(parent.to_path_buf());
        Ok(())
    }

    fn open(&mut self, token: Token, path: &str, create: bool) -> io::Result<()> {
        let p = match checked(path) {
            Ok(p) => p,
            Err(err) => {
                self.inputs.push_back(Input::Opened { token, result: Err(err) });
                return Ok(());
            }
        };
        let mut flags = libc::O_RDWR | libc::O_CLOEXEC;
        if create {
            if let Err(err) = self.make_parents(path) {
                self.inputs.push_back(Input::Opened { token, result: Err(err) });
                return Ok(());
            }
            flags |= libc::O_CREAT;
        }
        let e = opcode::OpenAt::new(types::Fd(self.dir.as_raw_fd()), p.as_ptr()).flags(flags).mode(0o644).build();
        // SAFETY: the path is owned by the op; the dir fd lives as long as
        // the executor.
        unsafe { self.push(e, Op::Open { token, _path: p }) }
    }

    fn write(&mut self, token: Token, file: FileId, buf: Vec<u8>, offset: u64, done: usize) -> io::Result<()> {
        let Some(f) = self.files.get(file.0) else {
            self.inputs.push_back(Input::Written { token, result: Err(IoError::Os(libc::EBADF)) });
            return Ok(());
        };
        if done >= buf.len() {
            // Written: the buffer goes back to the pool (WAL and file
            // writers take theirs from it).
            plinth_core::buf::recycle(buf);
            self.inputs.push_back(Input::Written { token, result: Ok(()) });
            return Ok(());
        }
        let fd = f.fd.as_raw_fd();
        #[cfg(feature = "log-grow")]
        if done == 0 && offset < f.log_reservation {
            // Avoid a file length change on every fdatasync. Ordinary
            // fallocate can only extend the file, never truncate or overwrite
            // a racing append. A failed hint leaves normal appends intact.
            let last = offset.saturating_add(buf.len() as u64 - 1);
            let start = last / LOG_GROW_BYTES * LOG_GROW_BYTES;
            if offset <= start && start < f.log_reservation {
                let len = LOG_GROW_BYTES.min(f.log_reservation - start);
                let grow = opcode::Fallocate::new(types::Fd(fd), len).offset(start).build();
                // SAFETY: no pointers. The fd remains open through submission.
                unsafe { self.push(grow, Op::GrowLog)? };
            }
        }
        let rest = &buf[done..];
        let len = rest.len().min(IO_MAX) as u32;
        let e = opcode::Write::new(types::Fd(fd), rest.as_ptr(), len).offset(offset + done as u64).build();
        // SAFETY: the pointer is into `buf`, owned by the op; the file fd
        // stays open until after the submit carrying this entry.
        unsafe { self.push(e, Op::Write { token, file, buf, offset, done }) }
    }

    /// Read into `buf`'s spare capacity until it holds `want` bytes (at
    /// most its capacity) or the file ends.
    ///
    /// `nowait`: ask with `RWF_NOWAIT`, so bytes in the page cache are
    /// copied inline; a page-cache miss comes back as `EAGAIN` and is
    /// asked again without it (the kernel then reads the disk: an async
    /// buffered read on ext4/xfs, else an io-wq worker). The flag counts
    /// hits and misses. A file on a memory filesystem is read by the loop
    /// itself (`read_inline`).
    fn read(&mut self, token: Token, file: FileId, mut buf: Vec<u8>, offset: u64, want: usize, nowait: bool) -> io::Result<()> {
        let Some(f) = self.files.get(file.0) else {
            self.inputs.push_back(Input::Read { token, result: Err(IoError::Os(libc::EBADF)) });
            return Ok(());
        };
        let (fd, memory, nowait) = (f.fd.as_raw_fd(), f.memory, nowait && f.nowait);
        if memory {
            self.read_inline(token, fd, buf, offset, want);
            return Ok(());
        }
        let got = buf.len();
        let rest = buf.spare_capacity_mut();
        let len = want.saturating_sub(got).min(rest.len());
        if len == 0 {
            self.inputs.push_back(Input::Read { token, result: Ok(buf) });
            return Ok(());
        }
        let ptr = rest.as_mut_ptr().cast::<u8>();
        let flags = if nowait { libc::RWF_NOWAIT } else { 0 };
        let e = opcode::Read::new(types::Fd(fd), ptr, len as u32).offset(offset + got as u64).rw_flags(flags).build();
        // SAFETY: the pointer is to `len` bytes of `buf`'s spare capacity
        // (heap memory owned by the op, never read before the kernel
        // writes it); fd as in write.
        unsafe { self.push(e, Op::Read { token, file, buf, offset, want, nowait }) }
    }

    /// Read a file on a memory filesystem with `pread` on the loop thread.
    /// io_uring cannot read such a file without waiting (tmpfs has no
    /// nowait reads), so it would hand every read to an io-wq worker; the
    /// copy itself never waits for a disk.
    fn read_inline(&mut self, token: Token, fd: RawFd, mut buf: Vec<u8>, offset: u64, want: usize) {
        self.stats.read_inline();
        let result = pread_into(fd, &mut buf, offset, want).map(|()| buf);
        self.inputs.push_back(Input::Read { token, result });
    }

    /// List a directory. io_uring has no `getdents`; directory listings
    /// happen only at start-up and when a leader loads (a handful per group),
    /// so a blocking `readdir` is acceptable here.
    fn list(&self, path: &str) -> Result<Vec<String>, IoError> {
        checked(path)?;
        let rd = std::fs::read_dir(self.data_dir.join(path)).map_err(|e| std_error(&e))?;
        let mut names = Vec::new();
        for entry in rd {
            let entry = entry.map_err(|e| std_error(&e))?;
            if let Ok(name) = entry.file_name().into_string() {
                names.push(name);
            }
        }
        names.sort();
        Ok(names)
    }

    // ----- completions ----------------------------------------------------

    fn complete(&mut self, op: Op, res: i32, flags: u32) -> io::Result<()> {
        let err = || io_error(-res);
        match op {
            Op::Accept { listener } => {
                if res >= 0 {
                    // SAFETY: a non-negative accept result is a new fd that
                    // nothing else owns.
                    let fd = unsafe { OwnedFd::from_raw_fd(res) };
                    let kind = self.listeners.get(listener).map(|(k, _)| *k).unwrap_or(Listener::Client);
                    let client = matches!(kind, Listener::Client);
                    if client && self.clients >= self.client_conns_max {
                        // Over the cap: closed at once (no operation names
                        // it yet), before it takes a descriptor the logs
                        // and reads need. Peer and helper links are not
                        // capped.
                        self.clients_refused += 1;
                        drop(fd);
                    } else {
                        let conn = self.add_conn(fd, client)?;
                        self.inputs.push_back(Input::Accepted { conn, listener: kind });
                    }
                    self.arm_accept(listener)?;
                } else {
                    // EMFILE and friends: try again shortly instead of spinning.
                    let at = mono_now().plus_ms(ACCEPT_RETRY_MS);
                    self.add_timer(at, Timer::Accept(listener));
                }
            }
            Op::Connect { token, fd, _addr: _ } => {
                if res == 0 {
                    let conn = self.add_conn(fd, false)?;
                    self.inputs.push_back(Input::Connected { token, conn });
                } else {
                    self.closing.push(fd);
                    self.inputs.push_back(Input::ConnectFailed { token });
                }
            }
            Op::Recv { conn } => self.recv_done(conn, res, flags, false)?,
            Op::RecvOne { conn, buf } => self.recv_one_done(conn, buf, res)?,
            Op::Send { conn, mut batch } => {
                let Some(c) = self.conns.get_mut(conn.0) else { return Ok(()) };
                let fd = c.fd.as_raw_fd();
                if res > 0 {
                    let went = res.unsigned_abs() as usize;
                    batch.sent = batch.sent.saturating_add(went);
                    if batch.sent < batch.len {
                        // A whole piece went: the next one goes in the
                        // next turn. Short: the socket filled up.
                        if went == batch.aimed {
                            return self.push_send(conn, fd, batch);
                        }
                        return self.wait_room(conn, fd, batch);
                    }
                    c.queue.sent(batch.len, batch.bulk_len);
                    let plain_sent = batch.len.saturating_sub(batch.bulk_len);
                    let client = c.client;
                    c.sending = false;
                    batch.clear();
                    c.spare = Some(batch);
                    let closing_done = c.closing && c.queue.is_empty();
                    if client {
                        self.client_buf_bytes = self.client_buf_bytes.saturating_sub(plain_sent);
                    }
                    if closing_done {
                        // The last frame queued before the close went out.
                        self.close_conn(conn);
                        return Ok(());
                    }
                    self.mark_pump(conn);
                    self.resume(conn);
                } else if res == -libc::EAGAIN {
                    return self.wait_room(conn, fd, batch);
                } else if res == -libc::EINTR {
                    return self.push_send(conn, fd, batch);
                } else {
                    self.close_conn(conn);
                }
            }
            Op::SendPoll { conn, batch } => {
                let Some(c) = self.conns.get_mut(conn.0) else { return Ok(()) };
                c.polling = false;
                let fd = c.fd.as_raw_fd();
                if res >= 0 || res == -libc::EINTR {
                    // Room, or an error the send itself then reports.
                    return self.push_send(conn, fd, batch);
                }
                self.close_conn(conn);
            }
            Op::Open { token, .. } => {
                if res < 0 {
                    self.inputs.push_back(Input::Opened { token, result: Err(err()) });
                    return Ok(());
                }
                // SAFETY: a non-negative openat result is a new fd.
                let fd = unsafe { OwnedFd::from_raw_fd(res) };
                match file_size(fd.as_raw_fd()) {
                    Ok(size) => {
                        // A full table drops (closes) `fd`.
                        let memory = on_memory_fs(fd.as_raw_fd());
                        let result = match self.files.insert(File { fd, memory, nowait: true, #[cfg(feature = "log-grow")] log_reservation: 0 }) {
                            Some(id) => Ok((FileId(id), size)),
                            None => Err(IoError::Os(libc::EMFILE)),
                        };
                        self.inputs.push_back(Input::Opened { token, result });
                    }
                    // No operation uses `fd` yet: dropping it closes it.
                    Err(e) => self.inputs.push_back(Input::Opened { token, result: Err(std_error(&e)) }),
                }
            }
            Op::Write { token, file, buf, offset, done } => {
                if res < 0 && res != -libc::EINTR && res != -libc::EAGAIN {
                    plinth_core::buf::recycle(buf);
                    self.inputs.push_back(Input::Written { token, result: Err(err()) });
                } else if res == 0 && done < buf.len() {
                    // No progress on a regular file: treat as out of space.
                    plinth_core::buf::recycle(buf);
                    self.inputs.push_back(Input::Written { token, result: Err(IoError::NoSpace) });
                } else {
                    self.write(token, file, buf, offset, done + res.max(0) as usize)?;
                }
            }
            Op::Fsync { token } => {
                #[cfg(test)]
                let res = if self.fail_syncs { -libc::EIO } else { res };
                let result = if res < 0 { Err(io_error(-res)) } else { Ok(()) };
                self.synced(token, result);
            }
            Op::Syncfs { token } => {
                let result = self.syncer.answered(res).map_err(io_error);
                self.synced(token, result);
            }
            #[cfg(feature = "log-grow")]
            Op::GrowLog => {} // A hint only. The write and its sync report their own results.
            Op::Allocate { token } => {
                let result = if res < 0 { Err(err()) } else { Ok(()) };
                self.inputs.push_back(Input::Allocated { token, result });
            }
            Op::Reserve { token } => self.reserved(token, if res < 0 { Err(err()) } else { Ok(()) })?,
            Op::Read { token, file, mut buf, offset, want, nowait } => {
                if nowait && (res == -libc::EAGAIN || res == -libc::EOPNOTSUPP) {
                    if res == -libc::EOPNOTSUPP {
                        // The filesystem has no nowait reads: ask plainly
                        // from now on.
                        if let Some(f) = self.files.get_mut(file.0) {
                            f.nowait = false;
                        }
                    } else {
                        self.stats.read_disk();
                    }
                    self.read(token, file, buf, offset, want, false)?;
                } else if res < 0 && res != -libc::EINTR && res != -libc::EAGAIN {
                    plinth_core::buf::recycle(buf);
                    self.inputs.push_back(Input::Read { token, result: Err(err()) });
                } else if res == 0 {
                    // End of file: return what there is.
                    self.inputs.push_back(Input::Read { token, result: Ok(buf) });
                } else {
                    // The kernel wrote `res` bytes, at most the length we
                    // passed; the `min` only guards that.
                    let asked = want.saturating_sub(buf.len()).min(buf.capacity() - buf.len());
                    let n = (res.max(0) as usize).min(asked);
                    // SAFETY: the kernel wrote `n` bytes into the spare
                    // capacity right after `len` (see `read`), so they are
                    // initialised and within the capacity.
                    unsafe { buf.set_len(buf.len() + n) };
                    if nowait && res > 0 {
                        self.stats.read_cached();
                    }
                    self.read(token, file, buf, offset, want, true)?;
                }
            }
            Op::Unlink { token, .. } | Op::Rename { token, .. } => {
                let result = if res < 0 { Err(err()) } else { Ok(()) };
                self.inputs.push_back(Input::Done { token, result });
            }
            Op::DirOpen { token, .. } => {
                if res < 0 {
                    self.inputs.push_back(Input::Done { token, result: Err(err()) });
                    return Ok(());
                }
                // SAFETY: a non-negative openat result is a new fd.
                let fd = unsafe { OwnedFd::from_raw_fd(res) };
                let e = opcode::Fsync::new(types::Fd(fd.as_raw_fd())).build();
                // SAFETY: no pointers; the fd is owned by the op.
                unsafe { self.push(e, Op::DirSync { token, _fd: fd })? };
            }
            Op::DirSync { token, _fd } => {
                let result = if res < 0 { Err(err()) } else { Ok(()) };
                self.inputs.push_back(Input::Done { token, result });
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_are_checked() {
        assert!(checked("log/1/00000000000000000001.log").is_ok());
        assert!(checked("snap/2/x.tmp").is_ok());
        for bad in ["", "/etc/passwd", "../x", "a/../b", "a//b", "./a", "a/.", "a\0b"] {
            assert!(checked(bad).is_err(), "{:?}", bad);
        }
    }

    #[test]
    fn errno_mapping() {
        assert_eq!(io_error(libc::ENOENT), IoError::NotFound);
        assert_eq!(io_error(libc::ENOSPC), IoError::NoSpace);
        assert_eq!(io_error(libc::EIO), IoError::Os(libc::EIO));
    }

    #[test]
    fn clocks_move() {
        let a = mono_now();
        let b = mono_now();
        assert!(b >= a && a.0 > 0);
        assert!(wall_ms() > 1_600_000_000_000);
    }

    #[test]
    fn seeds_differ() {
        let (a, b) = (os_seed(), os_seed());
        assert!(a.is_ok() && b.is_ok());
        assert_ne!(a.ok(), b.ok());
    }

    #[test]
    fn peer_sockets_bound_unacknowledged_data() {
        let fd = peer_socket(libc::AF_INET).expect("socket");
        let mut ms: libc::c_uint = 0;
        let mut len = std::mem::size_of::<libc::c_uint>() as libc::socklen_t;
        // SAFETY: `fd` is open; `ms` and `len` are live and sized as stated.
        let r = unsafe {
            libc::getsockopt(fd.as_raw_fd(), libc::IPPROTO_TCP, libc::TCP_USER_TIMEOUT, (&mut ms as *mut libc::c_uint).cast(), &mut len)
        };
        assert_eq!(r, 0);
        assert_eq!(ms, PEER_USER_TIMEOUT_MS);
    }

    #[test]
    fn take_bufs_stops_at_the_byte_and_buffer_caps() {
        let mut q: VecDeque<Vec<u8>> = VecDeque::new();
        let mut out = Vec::new();
        assert_eq!(take_bufs(&mut q, 10, 8, &mut out), 0);
        q.extend([vec![1u8; 4], vec![2; 4], vec![3; 4]]);
        // 4 + 4 fit in 10, the third would not.
        assert_eq!(take_bufs(&mut q, 10, 8, &mut out), 8);
        assert_eq!((out.len(), q.len()), (2, 1));
        // A buffer bigger than the cap still goes, alone.
        out.clear();
        q.push_back(vec![4; 50]);
        assert_eq!(take_bufs(&mut q, 10, 8, &mut out), 4);
        out.clear();
        assert_eq!(take_bufs(&mut q, 10, 8, &mut out), 50);
        assert!(q.is_empty());
        // The buffer cap.
        out.clear();
        q.extend([vec![1u8; 1], vec![2; 1], vec![3; 1]]);
        assert_eq!(take_bufs(&mut q, 100, 2, &mut out), 2);
        assert_eq!(q.len(), 1);
    }

    /// The buffers of one `take`, as their first bytes.
    fn firsts(out: &[Vec<u8>]) -> Vec<u8> {
        out.iter().map(|b| b[0]).collect()
    }

    /// A `Send` buffer queued after bulk backlog goes into the next send
    /// ahead of it; bulk buffers keep their order; a send already taken is
    /// not reordered.
    #[test]
    fn control_buffers_pass_queued_bulk_in_order() {
        let mut q = SendQueue::default();
        let mut out = Vec::new();
        for b in [1u8, 2, 3] {
            assert_eq!(q.push(vec![b; 4], true, false), Pushed::Queued);
        }
        assert_eq!(q.push(vec![9; 4], false, false), Pushed::Queued);
        assert_eq!((q.bufs(), q.unsent()), (4, 16));
        // The control buffer first, then bulk in order, within the caps.
        assert_eq!(q.take(12, 8, &mut out), (12, 8));
        assert_eq!(firsts(&out), vec![9, 1, 2]);
        // In flight: a new control buffer passes the bulk still queued
        // (3), not the bytes already taken.
        assert_eq!(q.push(vec![4; 4], true, false), Pushed::Queued);
        assert_eq!(q.push(vec![8; 4], false, false), Pushed::Queued);
        q.sent(12, 8);
        assert_eq!(q.unsent(), 12);
        out.clear();
        assert_eq!(q.take(100, 8, &mut out), (12, 8));
        assert_eq!(firsts(&out), vec![8, 3, 4]);
        q.sent(12, 8);
        assert!(q.is_empty());
        assert_eq!(q.unsent(), 0);
        // The buffer cap counts both lanes; a big control buffer still
        // goes alone and leaves no byte room for bulk.
        q.push(vec![5; 50], false, false);
        q.push(vec![6; 1], true, false);
        out.clear();
        assert_eq!(q.take(10, 8, &mut out), (50, 0));
        out.clear();
        q.push(vec![7; 1], false, false);
        assert_eq!(q.take(100, 1, &mut out), (1, 0), "one buffer: the control one");
        assert_eq!(firsts(&out), vec![7]);
        assert_eq!(q.bufs(), 1, "the bulk buffer waits");
        assert!(q.held() >= 1);
    }

    /// Bulk that would take the unsent bytes past `SEND_QUEUE_MAX` is
    /// dropped and the connection kept: control buffers still queue and go
    /// first. Only control bytes past the cap mean a reader that does not
    /// read.
    #[test]
    fn bulk_past_the_cap_is_dropped_and_control_still_flows() {
        let mut q = SendQueue::default();
        let half = SEND_QUEUE_MAX / 2;
        assert_eq!(q.push(vec![1; half], true, false), Pushed::Queued);
        assert_eq!(q.push(vec![2; half], true, false), Pushed::Queued);
        assert_eq!(q.push(vec![3; 1], true, false), Pushed::Dropped);
        assert_eq!(q.push(vec![4; 100], false, false), Pushed::Queued, "control queues past full bulk");
        assert_eq!(q.unsent(), SEND_QUEUE_MAX + 100);
        let mut out = Vec::new();
        assert_eq!(q.take(1, 8, &mut out), (100, 0));
        assert_eq!(firsts(&out), vec![4]);
        q.sent(100, 0);
        // Still full of bulk: more bulk is dropped, until some goes out.
        assert_eq!(q.push(vec![5; 1], true, false), Pushed::Dropped);
        out.clear();
        assert_eq!(q.take(1, 8, &mut out), (half, half));
        q.sent(half, half);
        assert_eq!(q.push(vec![6; 1], true, false), Pushed::Queued);
        // Control bytes alone past the cap: too slow.
        let mut q = SendQueue::default();
        assert_eq!(q.push(vec![1; SEND_QUEUE_MAX], false, false), Pushed::Queued);
        assert_eq!(q.push(vec![2; 1], false, false), Pushed::Full);
        // A client asked for them: however many one push brings, it is too
        // slow only for what waited before.
        let mut q = SendQueue::default();
        assert_eq!(q.push(vec![1; CLIENT_SEND_MAX + 1], false, true), Pushed::Queued);
        assert_eq!(q.push(vec![2; 1], false, true), Pushed::Full);
        assert_eq!(q.unsent(), CLIENT_SEND_MAX + 1, "what is refused does not count");
    }

    /// The counter moves with allocations (only with `alloc-count`, which
    /// installs `Counting` as the global allocator).
    #[cfg(feature = "alloc-count")]
    #[test]
    fn allocations_are_counted() {
        let before = allocations().unwrap_or(0);
        let b = std::hint::black_box(Box::new([0u8; 64]));
        drop(b);
        assert!(allocations().unwrap_or(0) > before);
    }

    #[cfg(not(feature = "alloc-count"))]
    #[test]
    fn allocations_are_not_counted_without_the_feature() {
        assert_eq!(allocations(), None);
    }

    #[test]
    fn pread_into_fills_capacity_up_to_want_or_the_end() {
        use std::os::unix::fs::FileExt as _;
        let path = std::env::temp_dir().join(format!("plinth-runtime-pread-{}", std::process::id()));
        let f = std::fs::File::create(&path).expect("file");
        f.write_all_at(&[7u8; 100], 0).expect("write");
        let f = std::fs::File::open(&path).expect("open");
        let fd = f.as_raw_fd();
        // Part of the file, after bytes already there.
        let mut buf = Vec::with_capacity(40);
        buf.push(1);
        assert_eq!(pread_into(fd, &mut buf, 10, 30), Ok(()));
        assert_eq!(buf.len(), 30);
        assert!(buf[1..].iter().all(|&b| b == 7));
        // Up to the end of the file.
        let mut buf = Vec::with_capacity(64);
        assert_eq!(pread_into(fd, &mut buf, 90, 64), Ok(()));
        assert_eq!(buf, vec![7u8; 10]);
        // Nothing asked.
        let mut buf = Vec::new();
        assert_eq!(pread_into(fd, &mut buf, 0, 0), Ok(()));
        // An offset beyond `off_t`, a closed descriptor.
        let mut buf = Vec::with_capacity(8);
        assert_eq!(pread_into(fd, &mut buf, u64::MAX, 8), Err(IoError::Os(libc::EINVAL)));
        assert_eq!(pread_into(-1, &mut buf, 0, 8), Err(IoError::Os(libc::EBADF)));
        assert!(!on_memory_fs(-1), "fstatfs fails: not memory");
        drop(f);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn unsent_iovecs_skip_what_went_out() {
        let bufs = vec![vec![1u8; 3], vec![2u8; 4], vec![3u8; 2]];
        let mut iov = Vec::new();
        let lens = |iov: &Vec<libc::iovec>| iov.iter().map(|v| v.iov_len).collect::<Vec<_>>();
        unsent_iovecs(&bufs, 0, usize::MAX, &mut iov);
        assert_eq!(lens(&iov), vec![3, 4, 2]);
        // Part of the second buffer went out: it starts inside it.
        unsent_iovecs(&bufs, 5, usize::MAX, &mut iov);
        assert_eq!(lens(&iov), vec![2, 2]);
        assert_eq!(iov[0].iov_base as *const u8, bufs[1][2..].as_ptr());
        // A whole buffer went out.
        unsent_iovecs(&bufs, 3, usize::MAX, &mut iov);
        assert_eq!(lens(&iov), vec![4, 2]);
        unsent_iovecs(&bufs, 9, usize::MAX, &mut iov);
        assert!(iov.is_empty());
        // A piece: at most `max` bytes, cut inside a buffer.
        assert_eq!(unsent_iovecs(&bufs, 1, 4, &mut iov), 4);
        assert_eq!(lens(&iov), vec![2, 2]);
        assert_eq!(unsent_iovecs(&bufs, 0, 3, &mut iov), 3);
        assert_eq!(lens(&iov), vec![3]);
        assert_eq!(unsent_iovecs(&bufs, 7, 100, &mut iov), 2, "less than a piece is left");
        assert_eq!(unsent_iovecs(&bufs, 0, 0, &mut iov), 0);
        assert!(iov.is_empty());
        // The batch aims its header at them.
        let mut b = SendBatch::new();
        b.bufs = bufs.clone();
        b.len = 9;
        b.sent = 8;
        b.aim(usize::MAX);
        assert_eq!((b.msg.msg_iovlen, b.msg.msg_iov as *const libc::iovec), (1, b.iov.as_ptr()));
        b.clear();
        assert_eq!((b.bufs.len(), b.len, b.sent, b.bytes()), (0, 0, 0, 0));
        // A sent buffer of a pooled size is taken again.
        let sent = plinth_core::buf::take(256);
        let at = sent.as_ptr();
        b.bufs.push(sent);
        b.clear();
        let again = plinth_core::buf::take(256);
        assert_eq!(again.as_ptr(), at);
    }

    #[test]
    fn sends_are_held_only_with_a_window_and_below_a_full_send() {
        // No window: every turn's sends go at its end, as before.
        assert!(send_at_once(0, 1, 1));
        // A window holds a small queue...
        assert!(!send_at_once(100, 1, 1));
        assert!(!send_at_once(100, SEND_BATCH_BYTES - 1, SEND_IOVS_MAX - 1));
        // ...but not one that fills a send, by bytes or by buffers.
        assert!(send_at_once(100, SEND_BATCH_BYTES, 1));
        assert!(send_at_once(100, 1, SEND_IOVS_MAX));
    }

    #[test]
    fn held_sends_come_due_in_order_at_their_deadline() {
        let mut held = VecDeque::from([(ConnId(1), Mono(100)), (ConnId(2), Mono(150))]);
        assert_eq!(take_due(&mut held, Mono(99)), None);
        assert_eq!(take_due(&mut held, Mono(100)), Some((ConnId(1), Mono(100))));
        assert_eq!(take_due(&mut held, Mono(120)), None);
        assert_eq!(take_due(&mut held, Mono(500)), Some((ConnId(2), Mono(150))));
        assert_eq!(take_due(&mut held, Mono(500)), None);
    }

    #[test]
    fn the_wait_wakes_for_the_earliest_held_deadline() {
        assert_eq!(wake_at(None, None), None);
        assert_eq!(wake_at(Some(Mono(10)), None), Some(Mono(10)));
        assert_eq!(wake_at(None, Some(Mono(7))), Some(Mono(7)));
        assert_eq!(wake_at(Some(Mono(10)), Some(Mono(7))), Some(Mono(7)));
        assert_eq!(wake_at(Some(Mono(5)), Some(Mono(7))), Some(Mono(5)));
    }

    #[test]
    fn the_wait_sleeps_only_with_nothing_left_to_do() {
        let now = Mono(1_000);
        // Work left: never sleep, whatever the deadline.
        assert_eq!(wait_for(true, None, now), WaitFor::Nothing);
        assert_eq!(wait_for(true, Some(Mono(5_000)), now), WaitFor::Nothing);
        // A deadline that came: no sleep (and no zero-length kernel timer).
        assert_eq!(wait_for(false, Some(now), now), WaitFor::Nothing);
        assert_eq!(wait_for(false, Some(Mono(0)), now), WaitFor::Nothing);
        // A later one: sleep until it.
        assert_eq!(wait_for(false, Some(Mono(1_500)), now), WaitFor::Ns(500));
        // None: until a completion.
        assert_eq!(wait_for(false, None, now), WaitFor::Completion);
    }

    #[test]
    fn the_engine_receive_ring_is_8_mib_and_powers_of_two_round_down() {
        let ring = RecvRingSize::ENGINE;
        assert_eq!((ring.buffers, ring.buffers as usize * ring.buffer_bytes), (512, 8 << 20));
        assert_eq!(pow2_at_most(ring.buffers), ring.buffers);
        assert_eq!((pow2_at_most(0), pow2_at_most(1), pow2_at_most(3), pow2_at_most(u16::MAX)), (1, 1, 2, 1 << 15));
    }

    #[test]
    fn fd_limit_is_raised_to_the_hard_limit() {
        let l = raise_fd_limit().expect("rlimit");
        assert!(l.soft >= l.old_soft);
        if l.hard != libc::RLIM_INFINITY {
            assert_eq!(l.soft, l.hard);
        }
        // A second call finds it raised and changes nothing.
        let again = raise_fd_limit().expect("rlimit");
        assert_eq!((again.old_soft, again.soft), (l.soft, l.soft));
    }

    /// The count is printed from the engine's loop: listing the directory held
    /// it up for a tenth of a second at 100,000 open files.
    #[test]
    fn open_files_are_counted_without_listing_them() {
        // /proc/self/fd includes other tests' sockets and files. A close
        // between the two counts can hide one of the files we open here.
        const CHILD: &str = "PLINTH_FD_COUNT_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
                .args(["--exact", "uring::tests::open_files_are_counted_without_listing_them"])
                .env(CHILD, "1")
                .output()
                .expect("run file count test in its own process");
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(output.status.success() && stdout.contains("1 passed"), "{stdout}\n{}", String::from_utf8_lossy(&output.stderr));
            return;
        }
        raise_fd_limit().expect("rlimit");
        // Linux tells since 6.2.
        let Some(before) = process_fds() else { return };
        assert!(before >= 3, "stdin, stdout, stderr at least");
        let files: Vec<_> = (0..1_000).map(|_| std::fs::File::open("/dev/null").expect("open")).collect();
        assert!(process_fds().is_some_and(|n| n >= before + files.len()));
        let quickest = |f: &dyn Fn() -> Option<usize>| {
            let took = |_| {
                let began = std::time::Instant::now();
                std::hint::black_box(f());
                began.elapsed()
            };
            (0..20).map(took).min().expect("some")
        };
        let listing = quickest(&|| Some(std::fs::read_dir("/proc/self/fd").ok()?.count()));
        let counting = quickest(&process_fds);
        assert!(counting * 10 < listing, "{counting:?}, a listing takes {listing:?}");
    }

    #[test]
    #[cfg(all(target_os = "linux", target_env = "gnu", not(feature = "mimalloc")))]
    fn malloc_totals_see_allocations() {
        // black_box keeps the compiler from removing the unused buffer.
        let v = std::hint::black_box(vec![1u8; 4 << 20]);
        let Some(MallocTotals::Glibc { in_use, .. }) = malloc_totals() else { panic!("glibc") };
        assert!(in_use >= v.len(), "{}", in_use);
        drop(v);
    }

    #[test]
    #[cfg(feature = "mimalloc")]
    fn mimalloc_totals_are_real() {
        let v = std::hint::black_box(vec![1u8; 8 << 20]);
        let Some(MallocTotals::Mimalloc { committed, peak_committed }) = malloc_totals() else { panic!("mimalloc") };
        assert!(committed >= v.len(), "{}", committed);
        assert!(peak_committed >= committed);
        drop(v);
    }

    #[test]
    fn file_size_reads_the_open_file() {
        let path = std::env::temp_dir().join(format!("plinth-runtime-size-{}", std::process::id()));
        std::fs::write(&path, [7u8; 123]).expect("write");
        let f = std::fs::File::open(&path).expect("open");
        let size = file_size(f.as_raw_fd());
        let _ = std::fs::remove_file(&path);
        assert_eq!(size.expect("fstat"), 123);
    }

    #[test]
    fn iowq_limits_apply() {
        let mut ring = IoUring::new(8).expect("io_uring");
        // The worker pool exists once this thread has submitted something.
        let nop = opcode::Nop::new().build().user_data(1);
        // SAFETY: a nop points at nothing.
        unsafe { ring.submission().push(&nop) }.expect("queue space");
        ring.submit_and_wait(1).expect("submit");
        let before = set_iowq_limits(&ring, [3, 2]).expect("register");
        assert!(before[0] > 0, "kernel default bounded limit, got {:?}", before);
        assert_eq!(set_iowq_limits(&ring, [0, 0]).expect("query"), [3, 2]);
    }

    /// Echoes every received chunk back in three sends; opens one file at
    /// start; exits when the connection closes (or after 10 s).
    struct Echo {
        opened: Option<Result<(FileId, u64), IoError>>,
        /// `Allocated` results by token seq (3: the opened file, 4: an unknown file).
        allocated: Vec<(u64, Result<(), IoError>)>,
        /// `Read` results by token seq (5: within the file, 6: past its
        /// end, 7: an unknown file, 8: nothing asked).
        read: Vec<(u64, Result<Vec<u8>, IoError>)>,
        timed_out: bool,
        exit: bool,
    }

    impl Machine for Echo {
        fn handle(&mut self, now: Mono, _wall_ms: u64, input: Input, out: &mut Vec<Output>) {
            match input {
                Input::Start => {
                    out.push(Output::Open { token: Token { tag: 5, group: 0, seq: 1 }, path: "f".into(), create: false });
                    out.push(Output::SetTimer { token: Token { tag: 6, group: 0, seq: 2 }, at: now.plus_ms(10_000) });
                }
                Input::Opened { result, .. } => {
                    if let Ok((file, _)) = result {
                        out.push(Output::Allocate { token: Token { tag: 1, group: 0, seq: 3 }, file, len: ALLOC_BYTES });
                        out.push(Output::Allocate { token: Token { tag: 1, group: 0, seq: 4 }, file: FileId(999_999), len: 1 });
                        let read = |seq, file, offset, len| Output::Read { token: Token { tag: 1, group: 0, seq }, file, offset, len };
                        out.push(read(5, file, 10, 20));
                        out.push(read(6, file, 100, 50));
                        out.push(read(7, FileId(999_999), 0, 1));
                        out.push(read(8, file, 0, 0));
                    }
                    self.opened = Some(result);
                }
                Input::Allocated { token, result } => self.allocated.push((token.seq, result)),
                Input::Read { token, result } => self.read.push((token.seq, result)),
                Input::Received { conn, data } => {
                    let third = data.len() / 3;
                    for part in [&data[..third], &data[third..2 * third], &data[2 * third..]] {
                        out.push(Output::Send { conn, data: part.to_vec() });
                    }
                }
                Input::Closed { .. } => self.exit = true,
                Input::Timer { .. } => {
                    self.timed_out = true;
                    self.exit = true;
                }
                _ => {}
            }
        }

        fn should_exit(&self) -> bool {
            self.exit
        }
    }

    impl StatsSource for Echo {
        fn stats_lines(&mut self) -> Vec<String> {
            Vec::new()
        }
    }

    /// Bytes the loopback test reserves in its file.
    const ALLOC_BYTES: u64 = 1 << 20;

    /// The executor end to end over loopback: big and small receives (hand
    /// off and copy) through a two-buffer receive ring that runs dry (the
    /// multishot receive ends with `ENOBUFS` and is armed again), several
    /// sends per input in one `sendmsg`, and an open answered with the
    /// file's size from `fstat`. A kernel that refuses the ring runs the
    /// single-shot path here too. The file is on tmpfs: the loop reads it
    /// itself.
    #[test]
    fn loopback_echo_and_open() {
        echo_and_open(RecvRingSize { buffers: 2, buffer_bytes: 1 << 10 }, "ring", Path::new("/dev/shm"), false);
    }

    /// The ring registers but the first multishot receive fails with
    /// `EINVAL` (kernel 5.19): the connection stays open and the echo
    /// runs single-shot.
    #[test]
    fn loopback_echo_after_multishot_is_refused() {
        echo_and_open(RecvRingSize { buffers: 2, buffer_bytes: 1 << 10 }, "refused", Path::new("/dev/shm"), true);
    }

    /// The same with the receive ring off: single-shot receives, as on a
    /// kernel that refuses the ring. Runs on every kernel. The file is on
    /// a disk filesystem where there is one: reads ask `RWF_NOWAIT` first.
    #[test]
    fn loopback_echo_and_open_with_single_shot_receives() {
        echo_and_open(RecvRingSize { buffers: 0, buffer_bytes: 1 << 10 }, "single", Path::new("/var/tmp"), false);
    }

    fn echo_and_open(recv: RecvRingSize, name: &str, root: &Path, refuse_multishot: bool) {
        use std::io::{Read as _, Write as _};
        let root = if root.is_dir() { root.to_path_buf() } else { std::env::temp_dir() };
        let dir = root.join(format!("plinth-runtime-echo-{}-{}", name, std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        std::fs::write(dir.join("f"), [1u8; 123]).expect("file");
        {
            // Drop the file's pages where that is possible, so a nowait read
            // may miss and be asked again (advisory: the bytes are checked,
            // not the miss count).
            let f = std::fs::File::open(dir.join("f")).expect("open");
            f.sync_all().expect("sync");
            // SAFETY: plain advice on an open descriptor; no memory is passed.
            let _ = unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        }
        let echo = Echo { opened: None, allocated: Vec::new(), read: Vec::new(), timed_out: false, exit: false };
        let mut exec = Executor::new(echo, &dir, &[(Listener::Client, "127.0.0.1:0".to_string())], [0, 0], recv, 0, usize::MAX).expect("executor");
        exec.refuse_multishot = refuse_multishot;
        let multishot = exec.recv_ring.is_some();
        if recv.buffers == 0 {
            assert!(!multishot, "the ring was forced off");
        }
        let addr = exec.listeners[0].1.local_addr().expect("bound");
        let sent: Vec<u8> = (0..40_005u32).map(|i| (i % 251) as u8).collect();
        let to_send = sent.clone();
        let client = std::thread::spawn(move || -> std::io::Result<Vec<u8>> {
            let mut s = std::net::TcpStream::connect(addr)?;
            s.write_all(&to_send[..40_000])?;
            // A separate small receive on the other side.
            std::thread::sleep(std::time::Duration::from_millis(50));
            s.write_all(&to_send[40_000..])?;
            let mut back = vec![0u8; to_send.len()];
            s.read_exact(&mut back)?;
            Ok(back)
        });
        exec.run().expect("run");
        let (opened, timed_out) = (exec.machine.opened.take(), exec.machine.timed_out);
        let mut allocated = std::mem::take(&mut exec.machine.allocated);
        let mut read = std::mem::take(&mut exec.machine.read);
        let rearms = exec.stats.rearms();
        let (recvs, recv_max, lags, send_waits) = exec.stats.client_counts();
        let refused = exec.multishot == Multishot::Refused;
        let (cached, disk, inline) = exec.stats.reads();
        let memory = std::fs::File::open(dir.join("f")).map(|f| on_memory_fs(f.as_raw_fd())).unwrap_or(false);
        // False if the filesystem refused `RWF_NOWAIT` (then reads ask plainly).
        let nowait = exec.files.values().all(|f| f.nowait);
        // Every ring buffer is back in the ring: both available to the
        // kernel (the head query needs kernel 6.8; skipped before).
        let head = exec.ring.submitter().register_buf_ring_head(RECV_GROUP).ok();
        let available = exec.recv_ring.as_ref().zip(head).map(|(r, h)| r.tail.wrapping_sub(h as u16));
        drop(exec);
        let meta = std::fs::metadata(dir.join("f"));
        let back = client.join().expect("client thread");
        let _ = std::fs::remove_dir_all(&dir);
        assert!(!timed_out, "the connection never closed");
        assert_eq!(back.expect("echo"), sent);
        // Client stats: every receive with bytes became one input (its turn
        // lag), none above the 1 KiB buffer, and the echo was sent.
        assert!(recvs >= 2 && lags == recvs, "receives {} turn lags {}", recvs, lags);
        assert!((1..=1 << 10).contains(&recv_max), "{}", recv_max);
        assert!(send_waits >= 1);
        assert!(!multishot || refused || rearms >= 1, "the two-buffer ring never ran dry");
        assert!(!refuse_multishot || !multishot || refused, "the refusal did not switch to single-shot");
        // Reads 5 and 6 (8 asks for nothing, 7 names no file).
        if memory {
            assert_eq!((cached, disk, inline), (0, 0, 3), "memory fs: the loop reads");
        } else {
            assert!(inline == 0 && (!nowait || cached + disk >= 2), "{} cached, {} disk, {} inline", cached, disk, inline);
        }
        assert!(available.is_none_or(|n| n == 2), "a ring buffer was not given back: {:?}", available);
        assert!(matches!(opened, Some(Ok((_, 123)))), "{:?}", opened);
        allocated.sort_by_key(|(seq, _)| *seq);
        assert_eq!(allocated, vec![(3, Ok(())), (4, Err(IoError::Os(libc::EBADF)))]);
        // Reads fill uninitialised capacity: exactly the bytes asked for,
        // or up to the end of the file.
        read.sort_by_key(|(seq, _)| *seq);
        assert_eq!(read, vec![(5, Ok(vec![1u8; 20])), (6, Ok(vec![1u8; 23])), (7, Err(IoError::Os(libc::EBADF))), (8, Ok(Vec::new()))]);
        // Blocks reserved, size unchanged (FALLOC_FL_KEEP_SIZE).
        use std::os::unix::fs::MetadataExt as _;
        let meta = meta.expect("metadata");
        assert_eq!(meta.len(), 123);
        assert!(meta.blocks() * 512 >= ALLOC_BYTES, "{} blocks", meta.blocks());
    }

    /// Sends `FLOOD_BYTES` to the first connection at once, in 1 MiB
    /// buffers, then closes it if `close` is set; exits when it closes (or
    /// after 10 s).
    struct Flood {
        close: bool,
        timed_out: bool,
        exit: bool,
    }

    /// More than loopback socket buffers hold while the reader sleeps,
    /// less than `SEND_QUEUE_MAX`.
    const FLOOD_BYTES: usize = 8 << 20;

    fn flood_byte(i: usize) -> u8 {
        (i % 241) as u8
    }

    impl Machine for Flood {
        fn handle(&mut self, now: Mono, _wall_ms: u64, input: Input, out: &mut Vec<Output>) {
            match input {
                Input::Start => out.push(Output::SetTimer { token: Token { tag: 6, group: 0, seq: 1 }, at: now.plus_ms(10_000) }),
                Input::Accepted { conn, .. } => {
                    for start in (0..FLOOD_BYTES).step_by(1 << 20) {
                        let data = (start..start + (1 << 20)).map(flood_byte).collect();
                        out.push(Output::Send { conn, data });
                    }
                    if self.close {
                        out.push(Output::Close { conn });
                    }
                }
                Input::Closed { .. } => self.exit = true,
                Input::Timer { .. } => {
                    self.timed_out = true;
                    self.exit = true;
                }
                _ => {}
            }
        }

        fn should_exit(&self) -> bool {
            self.exit
        }
    }

    impl StatsSource for Flood {
        fn stats_lines(&mut self) -> Vec<String> {
            Vec::new()
        }
    }

    /// A reader that sleeps while the engine sends more than the socket
    /// holds: sends complete short or with `EAGAIN` (never parked in an
    /// io-wq worker), wait for room with a poll, and every byte arrives in
    /// order once the reader reads.
    #[test]
    fn a_full_socket_waits_for_room_and_loses_nothing() {
        use std::io::Read as _;
        let dir = std::env::temp_dir().join(format!("plinth-runtime-flood-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let flood = Flood { close: false, timed_out: false, exit: false };
        let mut exec = Executor::new(flood, &dir, &[(Listener::Client, "127.0.0.1:0".to_string())], [0, 0], RecvRingSize::SMALL, 0, usize::MAX).expect("executor");
        let addr = exec.listeners[0].1.local_addr().expect("bound");
        let client = std::thread::spawn(move || -> std::io::Result<bool> {
            let mut s = std::net::TcpStream::connect(addr)?;
            std::thread::sleep(std::time::Duration::from_millis(300));
            let mut back = vec![0u8; FLOOD_BYTES];
            s.read_exact(&mut back)?;
            Ok(back.iter().enumerate().all(|(i, b)| *b == flood_byte(i)))
        });
        exec.run().expect("run");
        let (timed_out, waited) = (exec.machine.timed_out, exec.stats.would_block());
        drop(exec);
        let same = client.join().expect("client thread");
        let _ = std::fs::remove_dir_all(&dir);
        assert!(!timed_out, "the connection never closed");
        assert!(same.expect("read"), "bytes lost or out of order");
        assert!(waited >= 1, "the socket never filled");
    }

    /// Answers every byte received with `ANSWER_BYTES` of that byte, those of
    /// one receive in one buffer; exits when the connection closes (or after
    /// 20 s).
    struct Answers {
        asked: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        timed_out: bool,
        exit: bool,
    }

    const ANSWER_BYTES: usize = 3 << 20;

    impl Machine for Answers {
        fn handle(&mut self, now: Mono, _wall_ms: u64, input: Input, out: &mut Vec<Output>) {
            match input {
                Input::Start => out.push(Output::SetTimer { token: Token { tag: 6, group: 0, seq: 1 }, at: now.plus_ms(20_000) }),
                Input::Received { conn, data } => {
                    self.asked.fetch_add(data.len(), std::sync::atomic::Ordering::SeqCst);
                    let mut answers = Vec::with_capacity(data.len() * ANSWER_BYTES);
                    for b in data {
                        answers.resize(answers.len() + ANSWER_BYTES, b);
                    }
                    out.push(Output::Send { conn, data: answers });
                }
                Input::Closed { .. } => self.exit = true,
                Input::Timer { .. } => {
                    self.timed_out = true;
                    self.exit = true;
                }
                _ => {}
            }
        }

        fn should_exit(&self) -> bool {
            self.exit
        }
    }

    impl StatsSource for Answers {
        fn stats_lines(&mut self) -> Vec<String> {
            Vec::new()
        }
    }

    /// Runs `Answers` against `client`, given the connection and the count
    /// of bytes asked so far; what it returned, and whether the time ran out.
    fn answered<T: Send + 'static>(name: &str, client: impl FnOnce(std::net::TcpStream, &std::sync::atomic::AtomicUsize) -> T + Send + 'static) -> (T, bool) {
        let dir = std::env::temp_dir().join(format!("plinth-runtime-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let asked = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let machine = Answers { asked: asked.clone(), timed_out: false, exit: false };
        let mut exec = Executor::new(machine, &dir, &[(Listener::Client, "127.0.0.1:0".to_string())], [0, 0], RecvRingSize::SMALL, 0, usize::MAX).expect("executor");
        let addr = exec.listeners[0].1.local_addr().expect("bound");
        let client = std::thread::spawn(move || client(std::net::TcpStream::connect(addr).expect("connect"), &asked));
        exec.run().expect("run");
        let timed_out = exec.machine.timed_out;
        drop(exec);
        let got = client.join().expect("client thread");
        let _ = std::fs::remove_dir_all(&dir);
        (got, timed_out)
    }

    /// The answers to `asks`, whole and in order.
    fn read_answers(s: &mut std::net::TcpStream, asks: &[u8]) -> std::io::Result<bool> {
        use std::io::Read as _;
        let mut back = vec![0u8; ANSWER_BYTES];
        for a in asks {
            s.read_exact(&mut back)?;
            if back.iter().any(|b| b != a) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// One receive full of requests whose answers together pass
    /// `SEND_QUEUE_MAX`: a client that reads gets them all.
    #[test]
    fn a_burst_of_large_answers_does_not_close_a_client_that_reads() {
        use std::io::Write as _;
        let asks: Vec<u8> = (1..=(SEND_QUEUE_MAX / ANSWER_BYTES + 2) as u8).collect();
        let (got, timed_out) = answered("burst", move |mut s, _| {
            s.write_all(&asks)?;
            read_answers(&mut s, &asks)
        });
        assert!(!timed_out, "the connection never closed");
        assert!(got.expect("closed before its answers were read"), "answers lost or out of order");
    }

    /// A client that goes on asking while it does not read: its requests wait
    /// until it reads, then they are answered in their order.
    #[test]
    fn a_client_that_asks_faster_than_it_reads_waits() {
        use std::io::Write as _;
        let asks: Vec<u8> = (1..=60).collect();
        let (got, timed_out) = answered("faster", move |mut s, asked| {
            s.set_nodelay(true)?;
            for a in &asks {
                s.write_all(&[*a])?;
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
            let before = asked.load(std::sync::atomic::Ordering::SeqCst);
            read_answers(&mut s, &asks).map(|same| (same, before))
        });
        assert!(!timed_out, "the connection never closed");
        let (same, before) = got.expect("closed before its answers were read");
        assert!(same, "answers lost or out of order");
        // `CLIENT_PAUSE_BYTES`, what the sockets hold, and a receive or two.
        assert!(before < 20, "{before} of 60 requests taken in while nothing was read");
    }

    /// A client that sends without end and reads nothing is closed.
    #[test]
    fn a_client_that_never_reads_is_closed() {
        use std::io::Write as _;
        let (sent, timed_out) = answered("never", move |mut s, _| {
            s.write_all(&[1; 8]).expect("the first requests");
            std::thread::sleep(std::time::Duration::from_millis(200));
            let more = vec![2u8; 1 << 20];
            (0..64).find(|_| s.write_all(&more).is_err())
        });
        assert!(!timed_out, "the connection never closed");
        assert!(sent.is_some(), "64 MiB of requests taken in");
    }

    /// A connection closed while its frames fill the socket (a reader that
    /// does not read) does not wait for room: what fit goes out, in order,
    /// and it closes at once.
    #[test]
    fn a_closing_connection_does_not_wait_for_room() {
        use std::io::Read as _;
        let dir = std::env::temp_dir().join(format!("plinth-runtime-flood-close-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let flood = Flood { close: true, timed_out: false, exit: false };
        let mut exec = Executor::new(flood, &dir, &[(Listener::Client, "127.0.0.1:0".to_string())], [0, 0], RecvRingSize::SMALL, 0, usize::MAX).expect("executor");
        let addr = exec.listeners[0].1.local_addr().expect("bound");
        let client = std::thread::spawn(move || -> std::io::Result<Vec<u8>> {
            let mut s = std::net::TcpStream::connect(addr)?;
            std::thread::sleep(std::time::Duration::from_millis(1_000));
            let mut back = Vec::new();
            s.read_to_end(&mut back)?;
            Ok(back)
        });
        let start = std::time::Instant::now();
        exec.run().expect("run");
        let (took, timed_out) = (start.elapsed(), exec.machine.timed_out);
        drop(exec);
        let back = client.join().expect("client thread").expect("read");
        let _ = std::fs::remove_dir_all(&dir);
        assert!(!timed_out, "the connection never closed");
        // The reader starts after 1 s: a close that waited for room would
        // take that long.
        assert!(took < std::time::Duration::from_millis(800), "waited for the reader: {:?}", took);
        assert!(!back.is_empty() && back.len() <= FLOOD_BYTES);
        assert!(back.iter().enumerate().all(|(i, b)| *b == flood_byte(i)), "bytes out of order");
    }

    /// Queues `BULK_FLOOD_BUFS` 1 MiB `SendBulk` buffers to the first
    /// connection (more than `SEND_QUEUE_MAX`), then one small `Send`;
    /// exits when the connection closes (or after 10 s).
    struct BulkFlood {
        timed_out: bool,
        exit: bool,
    }

    const BULK_FLOOD_BUFS: usize = 24;
    const MARK: [u8; 16] = [0xEE; 16];

    impl Machine for BulkFlood {
        fn handle(&mut self, now: Mono, _wall_ms: u64, input: Input, out: &mut Vec<Output>) {
            match input {
                Input::Start => out.push(Output::SetTimer { token: Token { tag: 6, group: 0, seq: 1 }, at: now.plus_ms(10_000) }),
                Input::Accepted { conn, .. } => {
                    for i in 0..BULK_FLOOD_BUFS {
                        let start = i << 20;
                        out.push(Output::SendBulk { conn, data: (start..start + (1 << 20)).map(flood_byte).collect() });
                    }
                    out.push(Output::Send { conn, data: MARK.to_vec() });
                }
                Input::Closed { .. } => self.exit = true,
                Input::Timer { .. } => {
                    self.timed_out = true;
                    self.exit = true;
                }
                _ => {}
            }
        }

        fn should_exit(&self) -> bool {
            self.exit
        }
    }

    impl StatsSource for BulkFlood {
        fn stats_lines(&mut self) -> Vec<String> {
            Vec::new()
        }
    }

    /// Bulk past `SEND_QUEUE_MAX` to a reader that sleeps is dropped, not
    /// the connection: the reader gets the control frame queued last
    /// first, then the first 16 MiB of bulk whole and in order; the
    /// connection closes only when the reader closes it.
    #[test]
    fn bulk_backlog_drops_bulk_and_keeps_the_connection() {
        use std::io::Read as _;
        let dir = std::env::temp_dir().join(format!("plinth-runtime-bulk-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let flood = BulkFlood { timed_out: false, exit: false };
        let mut exec = Executor::new(flood, &dir, &[(Listener::Client, "127.0.0.1:0".to_string())], [0, 0], RecvRingSize::SMALL, 0, usize::MAX).expect("executor");
        let addr = exec.listeners[0].1.local_addr().expect("bound");
        let client = std::thread::spawn(move || -> std::io::Result<Vec<u8>> {
            let mut s = std::net::TcpStream::connect(addr)?;
            std::thread::sleep(std::time::Duration::from_millis(300));
            let mut back = vec![0u8; MARK.len() + SEND_QUEUE_MAX];
            s.read_exact(&mut back)?;
            Ok(back)
        });
        exec.run().expect("run");
        let (timed_out, dropped) = (exec.machine.timed_out, exec.stats.bulk_drops());
        drop(exec);
        let back = client.join().expect("client thread").expect("read");
        let _ = std::fs::remove_dir_all(&dir);
        assert!(!timed_out, "the reader's close never arrived");
        assert_eq!(dropped, (BULK_FLOOD_BUFS - (SEND_QUEUE_MAX >> 20)) as u64);
        assert_eq!(back[..MARK.len()], MARK, "the control frame went first");
        assert!(back[MARK.len()..].iter().enumerate().all(|(i, b)| *b == flood_byte(i)), "bulk bytes lost or out of order");
    }

    /// Sends one frame when a connection comes and a second from a timer
    /// 20 ms later, then closes the connection if `close` is set; exits when
    /// it closes (or after 10 s).
    struct Coalesce {
        close: bool,
        conn: Option<ConnId>,
        timed_out: bool,
        exit: bool,
    }

    /// The two frames, as the client reads them.
    const COALESCED: [u8; 7] = [1, 2, 3, 4, 5, 6, 7];

    impl Machine for Coalesce {
        fn handle(&mut self, now: Mono, _wall_ms: u64, input: Input, out: &mut Vec<Output>) {
            match input {
                Input::Start => out.push(Output::SetTimer { token: Token { tag: 6, group: 0, seq: 1 }, at: now.plus_ms(10_000) }),
                Input::Accepted { conn, .. } => {
                    self.conn = Some(conn);
                    out.push(Output::Send { conn, data: COALESCED[..3].to_vec() });
                    out.push(Output::SetTimer { token: Token { tag: 6, group: 0, seq: 2 }, at: now.plus_ms(20) });
                }
                Input::Timer { token } if token.seq == 2 => {
                    let Some(conn) = self.conn else { return };
                    out.push(Output::Send { conn, data: COALESCED[3..].to_vec() });
                    if self.close {
                        out.push(Output::Close { conn });
                    }
                }
                Input::Closed { .. } => self.exit = true,
                Input::Timer { .. } => {
                    self.timed_out = true;
                    self.exit = true;
                }
                _ => {}
            }
        }

        fn should_exit(&self) -> bool {
            self.exit
        }
    }

    impl StatsSource for Coalesce {
        fn stats_lines(&mut self) -> Vec<String> {
            Vec::new()
        }
    }

    /// Run `Coalesce` with a send coalescing window; returns what the
    /// client read until the engine closed (or the client had all frames),
    /// how long after connecting the last byte came, and the send ops.
    fn coalesce(window_us: u64, close: bool) -> (Vec<u8>, std::time::Duration, u64) {
        use std::io::Read as _;
        let dir = std::env::temp_dir().join(format!("plinth-runtime-coalesce-{}-{}", close, std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let machine = Coalesce { close, conn: None, timed_out: false, exit: false };
        let listen = [(Listener::Client, "127.0.0.1:0".to_string())];
        let mut exec = Executor::new(machine, &dir, &listen, [0, 0], RecvRingSize::SMALL, window_us, usize::MAX).expect("executor");
        let addr = exec.listeners[0].1.local_addr().expect("bound");
        let client = std::thread::spawn(move || -> std::io::Result<(Vec<u8>, std::time::Duration)> {
            let start = std::time::Instant::now();
            let mut s = std::net::TcpStream::connect(addr)?;
            let mut back = Vec::new();
            if close {
                s.read_to_end(&mut back)?;
            } else {
                back.resize(COALESCED.len(), 0);
                s.read_exact(&mut back)?;
            }
            // Dropping the stream closes it: the engine exits.
            Ok((back, start.elapsed()))
        });
        exec.run().expect("run");
        let (timed_out, sends) = (exec.machine.timed_out, exec.stats.send_ops());
        drop(exec);
        let (back, took) = client.join().expect("client thread").expect("read");
        let _ = std::fs::remove_dir_all(&dir);
        assert!(!timed_out, "the connection never closed");
        (back, took, sends)
    }

    /// Both frames, queued 20 ms apart, go out in one `sendmsg` once the
    /// window has passed: the wait woke for the held deadline (long before
    /// the 10 s timers).
    #[test]
    fn held_frames_go_out_together_when_the_window_ends() {
        let (back, took, sends) = coalesce(200_000, false);
        assert_eq!(back, COALESCED);
        assert_eq!(sends, 1, "the frames went out separately");
        assert!(took >= std::time::Duration::from_millis(200), "sent before the window ended: {:?}", took);
        assert!(took < std::time::Duration::from_secs(5), "the wait did not wake for the deadline: {:?}", took);
    }

    /// A connection closed while its frames are held sends them first.
    #[test]
    fn a_closed_connection_sends_its_held_frames() {
        let (back, took, _) = coalesce(10_000_000, true);
        assert_eq!(back, COALESCED);
        assert!(took < std::time::Duration::from_secs(5), "held until the window ended: {:?}", took);
    }

    /// Without a coalescing window (the default) a frame queued in the
    /// same turn as the close still goes out before it.
    #[test]
    fn a_close_right_after_a_send_sends_it_first() {
        let (back, took, _) = coalesce(0, true);
        assert_eq!(back, COALESCED);
        assert!(took < std::time::Duration::from_secs(5), "{:?}", took);
    }

    /// Sends `PIECES_BYTES` (several client pieces and a rest) in one
    /// buffer and then one more byte when a connection comes; exits when it
    /// closes (or after 10 s).
    struct Pieces {
        timed_out: bool,
        exit: bool,
    }

    const PIECES_BYTES: usize = 3 * CLIENT_SEND_PIECE_BYTES + 5;

    fn pieces_byte(i: usize) -> u8 {
        (i % 251) as u8
    }

    impl Machine for Pieces {
        fn handle(&mut self, now: Mono, _wall_ms: u64, input: Input, out: &mut Vec<Output>) {
            match input {
                Input::Start => out.push(Output::SetTimer { token: Token { tag: 6, group: 0, seq: 1 }, at: now.plus_ms(10_000) }),
                Input::Accepted { conn, .. } => {
                    out.push(Output::Send { conn, data: (0..PIECES_BYTES).map(pieces_byte).collect() });
                    out.push(Output::Send { conn, data: vec![pieces_byte(PIECES_BYTES)] });
                }
                Input::Closed { .. } => self.exit = true,
                Input::Timer { .. } => {
                    self.timed_out = true;
                    self.exit = true;
                }
                _ => {}
            }
        }

        fn should_exit(&self) -> bool {
            self.exit
        }
    }

    impl StatsSource for Pieces {
        fn stats_lines(&mut self) -> Vec<String> {
            Vec::new()
        }
    }

    /// A client send larger than a piece goes out piece by piece, whole
    /// and in order, and the frame queued after it follows it.
    #[test]
    fn a_large_client_send_goes_out_whole_in_pieces() {
        use std::io::Read as _;
        let dir = std::env::temp_dir().join(format!("plinth-runtime-pieces-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let listen = [(Listener::Client, "127.0.0.1:0".to_string())];
        let mut exec = Executor::new(Pieces { timed_out: false, exit: false }, &dir, &listen, [0, 0], RecvRingSize::SMALL, 0, usize::MAX).expect("executor");
        let addr = exec.listeners[0].1.local_addr().expect("bound");
        let client = std::thread::spawn(move || -> std::io::Result<Vec<u8>> {
            let mut s = std::net::TcpStream::connect(addr)?;
            let mut back = vec![0u8; PIECES_BYTES + 1];
            s.read_exact(&mut back)?;
            Ok(back)
        });
        exec.run().expect("run");
        let timed_out = exec.machine.timed_out;
        drop(exec);
        let back = client.join().expect("client thread").expect("read");
        let _ = std::fs::remove_dir_all(&dir);
        assert!(!timed_out, "the connection never closed");
        assert!(back.iter().enumerate().all(|(i, b)| *b == pieces_byte(i)), "the bytes came whole and in order");
    }

    /// Sends `SEND_IOVS_MAX` one-byte frames when a connection comes, and
    /// one more from a timer `REFILL_MS` later; exits when it closes (or
    /// after 10 s).
    struct Refill {
        conn: Option<ConnId>,
        timed_out: bool,
        exit: bool,
    }

    const REFILL_MS: u64 = 200;

    impl Machine for Refill {
        fn handle(&mut self, now: Mono, _wall_ms: u64, input: Input, out: &mut Vec<Output>) {
            match input {
                Input::Start => out.push(Output::SetTimer { token: Token { tag: 6, group: 0, seq: 1 }, at: now.plus_ms(10_000) }),
                Input::Accepted { conn, .. } => {
                    self.conn = Some(conn);
                    for _ in 0..SEND_IOVS_MAX {
                        out.push(Output::Send { conn, data: vec![1] });
                    }
                    out.push(Output::SetTimer { token: Token { tag: 6, group: 0, seq: 2 }, at: now.plus_ms(REFILL_MS) });
                }
                Input::Timer { token } if token.seq == 2 => {
                    if let Some(conn) = self.conn {
                        out.push(Output::Send { conn, data: vec![2] });
                    }
                }
                Input::Closed { .. } => self.exit = true,
                Input::Timer { .. } => {
                    self.timed_out = true;
                    self.exit = true;
                }
                _ => {}
            }
        }

        fn should_exit(&self) -> bool {
            self.exit
        }
    }

    impl StatsSource for Refill {
        fn stats_lines(&mut self) -> Vec<String> {
            Vec::new()
        }
    }

    /// A queue that fills a send (`SEND_IOVS_MAX` buffers) goes at once,
    /// whatever the window; the hold it ended leaves its deadline in the
    /// list, and that stale entry must not release the next hold early: the
    /// frame queued `REFILL_MS` later waits a whole window of its own.
    #[test]
    fn a_full_send_goes_at_once_and_its_old_deadline_releases_nothing() {
        use std::io::Read as _;
        const WINDOW_MS: u64 = 400;
        let dir = std::env::temp_dir().join(format!("plinth-runtime-refill-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let machine = Refill { conn: None, timed_out: false, exit: false };
        let listen = [(Listener::Client, "127.0.0.1:0".to_string())];
        let mut exec = Executor::new(machine, &dir, &listen, [0, 0], RecvRingSize::SMALL, WINDOW_MS * 1_000, usize::MAX).expect("executor");
        let addr = exec.listeners[0].1.local_addr().expect("bound");
        let client = std::thread::spawn(move || -> std::io::Result<(std::time::Duration, std::time::Duration)> {
            let start = std::time::Instant::now();
            let mut s = std::net::TcpStream::connect(addr)?;
            let mut full = vec![0u8; SEND_IOVS_MAX];
            s.read_exact(&mut full)?;
            let first = start.elapsed();
            let mut one = [0u8; 1];
            s.read_exact(&mut one)?;
            Ok((first, start.elapsed() - first))
        });
        exec.run().expect("run");
        let timed_out = exec.machine.timed_out;
        drop(exec);
        let (first, gap) = client.join().expect("client thread").expect("read");
        let _ = std::fs::remove_dir_all(&dir);
        assert!(!timed_out, "the connection never closed");
        let ms = std::time::Duration::from_millis;
        assert!(first < ms(WINDOW_MS / 2), "the full send was held: {:?}", first);
        // Queued at REFILL_MS, so due at REFILL_MS + WINDOW_MS; the stale
        // deadline (WINDOW_MS) would send it after about WINDOW_MS - REFILL_MS.
        assert!(gap >= ms(REFILL_MS + WINDOW_MS - 100), "released by the stale deadline: {:?}", gap);
        assert!(gap < ms(5_000), "the wait did not wake for the deadline: {:?}", gap);
    }

    /// Takes what comes; exits when a connection closes (or after 10 s).
    struct Sink {
        exit: bool,
    }

    impl Machine for Sink {
        fn handle(&mut self, now: Mono, _wall_ms: u64, input: Input, out: &mut Vec<Output>) {
            match input {
                Input::Start => out.push(Output::SetTimer { token: Token { tag: 6, group: 0, seq: 1 }, at: now.plus_ms(10_000) }),
                Input::Closed { .. } | Input::Timer { .. } => self.exit = true,
                _ => {}
            }
        }

        fn should_exit(&self) -> bool {
            self.exit
        }
    }

    impl StatsSource for Sink {
        fn stats_lines(&mut self) -> Vec<String> {
            Vec::new()
        }
    }

    /// The packets `s` has received (`tcp_info.tcpi_segs_in`, which libc's
    /// struct does not have).
    fn packets_in(s: &std::net::TcpStream) -> u32 {
        const SEGS_IN_AT: usize = 140;
        let mut info = [0u8; 256];
        let mut len = info.len() as libc::socklen_t;
        // SAFETY: the kernel writes at most `len` bytes into the live array.
        let r = unsafe { libc::getsockopt(s.as_raw_fd(), libc::IPPROTO_TCP, libc::TCP_INFO, info.as_mut_ptr().cast(), &mut len) };
        assert!(r == 0 && len as usize >= SEGS_IN_AT + 4, "no tcpi_segs_in");
        u32::from_ne_bytes(info[SEGS_IN_AT..SEGS_IN_AT + 4].try_into().expect("4 bytes"))
    }

    /// Small frames that flow one way on a peer link, each received on its
    /// own, are not answered with one ACK packet each, not even after a
    /// quiet spell let the kernel's delayed ACK timer fire.
    #[test]
    fn a_peer_link_does_not_acknowledge_every_receive() {
        use std::io::Write as _;
        const FRAMES: u32 = 400;
        let dir = std::env::temp_dir().join(format!("plinth-runtime-acks-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let listen = [(Listener::Peer, "127.0.0.1:0".to_string())];
        let mut exec = Executor::new(Sink { exit: false }, &dir, &listen, [0, 0], RecvRingSize::SMALL, 0, usize::MAX).expect("executor");
        let addr = exec.listeners[0].1.local_addr().expect("bound");
        let peer = std::thread::spawn(move || -> std::io::Result<u32> {
            let mut s = std::net::TcpStream::connect(addr)?;
            s.set_nodelay(true)?;
            for i in 0..FRAMES {
                s.write_all(&[7; 100])?;
                // The kernel holds an ACK for every other frame: after one of
                // two in a row its timer fires.
                let quiet = i == FRAMES / 4 || i == FRAMES / 4 + 1;
                std::thread::sleep(std::time::Duration::from_micros(if quiet { 100_000 } else { 300 }));
            }
            Ok(packets_in(&s))
        });
        exec.run().expect("run");
        let receives = exec.stats.receives();
        drop(exec);
        let acks = peer.join().expect("peer thread").expect("sends");
        let _ = std::fs::remove_dir_all(&dir);
        assert!(receives > u64::from(FRAMES) * 3 / 4, "the frames came together: {receives} receives");
        assert!(acks < FRAMES * 3 / 4, "{acks} packets answered {FRAMES} frames");
    }

    /// Keeps setting immediate timers (like a node whose load generator
    /// always has work) while one file open is pending.
    struct Spinner {
        timers: u32,
        opened: bool,
    }

    /// Timers before the spinner gives up on its open.
    const SPIN_TIMERS_MAX: u32 = 100_000;

    impl Machine for Spinner {
        fn handle(&mut self, _now: Mono, _wall_ms: u64, input: Input, out: &mut Vec<Output>) {
            let again = Output::SetTimer { token: Token { tag: 6, group: 0, seq: 1 }, at: Mono(0) };
            match input {
                Input::Start => {
                    out.push(Output::Open { token: Token { tag: 5, group: 0, seq: 2 }, path: "f".into(), create: false });
                    out.push(again);
                }
                Input::Timer { .. } => {
                    self.timers += 1;
                    out.push(again);
                }
                Input::Opened { .. } => self.opened = true,
                _ => {}
            }
        }

        fn should_exit(&self) -> bool {
            self.opened || self.timers >= SPIN_TIMERS_MAX
        }
    }

    impl StatsSource for Spinner {
        fn stats_lines(&mut self) -> Vec<String> {
            Vec::new()
        }
    }

    /// Immediate timers set on every turn must not keep the ring from being
    /// submitted and reaped (the loop used to `continue` after any timer).
    #[test]
    fn immediate_timers_do_not_starve_io() {
        let dir = std::env::temp_dir().join(format!("plinth-runtime-spin-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        std::fs::write(dir.join("f"), [1u8; 3]).expect("file");
        let spinner = Spinner { timers: 0, opened: false };
        let mut exec = Executor::new(spinner, &dir, &[], [0, 0], RecvRingSize::SMALL, 0, usize::MAX).expect("executor");
        exec.run().expect("run");
        let (opened, timers) = (exec.machine.opened, exec.machine.timers);
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
        assert!(opened, "the open never completed after {} immediate timers", timers);
    }

    /// Always has spare-time work (like a follower copy far behind) and
    /// counts it; opens a file and sets a 20 ms timer at start. Every
    /// input is handled before the next spare slice.
    struct Spare {
        slices: u64,
        /// Each slice works (spins) this long.
        slice_ns: u64,
        /// Time spent in slices, and in the longest one.
        spent_ns: u64,
        longest_ns: u64,
        /// Slices run while an input was ready to handle.
        slices_with_input_ready: u64,
        opened: bool,
        timer_fired: bool,
        started: Option<Mono>,
    }

    impl Machine for Spare {
        fn handle(&mut self, now: Mono, _wall_ms: u64, input: Input, out: &mut Vec<Output>) {
            match input {
                Input::Start => {
                    self.started = Some(now);
                    out.push(Output::Open { token: Token { tag: 5, group: 0, seq: 2 }, path: "f".into(), create: false });
                    out.push(Output::SetTimer { token: Token { tag: 6, group: 0, seq: 1 }, at: now.plus_ms(20) });
                }
                Input::Timer { .. } => self.timer_fired = true,
                Input::Opened { .. } => self.opened = true,
                _ => {}
            }
        }

        fn should_exit(&self) -> bool {
            self.opened && self.timer_fired
        }

        fn wants_idle(&self) -> bool {
            true
        }

        fn idle(&mut self, now: Mono, _wall_ms: u64, _out: &mut Vec<Output>) {
            self.slices += 1;
            while mono_now().since(now) < self.slice_ns {}
            let took = mono_now().since(now);
            self.spent_ns += took;
            self.longest_ns = self.longest_ns.max(took);
            // A due timer is an input ready to handle.
            if self.started.is_some_and(|s| now.since(s) > 1_000_000_000) {
                self.slices_with_input_ready += 1;
            }
        }
    }

    impl StatsSource for Spare {
        fn stats_lines(&mut self) -> Vec<String> {
            Vec::new()
        }
    }

    /// Works `work_us` on a timer every millisecond for `run_ms`; counts the
    /// spare-time slices it gets after its first `settle_ms`, and the
    /// `Input::Load`s.
    struct Busy {
        work_us: u64,
        run_ms: u64,
        settle_ms: u64,
        started: Option<Mono>,
        done: bool,
        slices_after: u64,
        /// The last slice after `settle_ms`, and the longest gap between two.
        last_slice: Option<Mono>,
        longest_gap_ns: u64,
        /// What each `Input::Load` said.
        loads: Vec<bool>,
    }

    impl Machine for Busy {
        fn handle(&mut self, now: Mono, _wall_ms: u64, input: Input, out: &mut Vec<Output>) {
            let start = *self.started.get_or_insert(now);
            if matches!(input, Input::Start | Input::Timer { .. }) {
                while mono_now().since(now) < self.work_us * 1_000 {}
                self.done = now.since(start) >= self.run_ms * 1_000_000;
                out.push(Output::SetTimer { token: Token { tag: 6, group: 0, seq: 1 }, at: now.plus_ms(1) });
            } else if let Input::Load { busy } = input {
                self.loads.push(busy);
            }
        }

        fn should_exit(&self) -> bool {
            self.done
        }

        fn wants_idle(&self) -> bool {
            true
        }

        fn idle(&mut self, now: Mono, _wall_ms: u64, _out: &mut Vec<Output>) {
            while mono_now().since(now) < 20_000 {}
            if self.started.is_some_and(|s| now.since(s) > self.settle_ms * 1_000_000) {
                self.slices_after += 1;
                if let Some(last) = self.last_slice {
                    self.longest_gap_ns = self.longest_gap_ns.max(now.since(last));
                }
                self.last_slice = Some(now);
            }
        }
    }

    impl StatsSource for Busy {
        fn stats_lines(&mut self) -> Vec<String> {
            Vec::new()
        }
    }

    /// Runs a loop that works `work_us` of every millisecond for 3 s.
    fn busy_loop(work_us: u64) -> Busy {
        let dir = std::env::temp_dir().join(format!("plinth-runtime-busy-{}-{work_us}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let busy = Busy { work_us, run_ms: 3_000, settle_ms: 1_500, started: None, done: false, slices_after: 0, last_slice: None, longest_gap_ns: 0, loads: Vec::new() };
        let mut exec = Executor::new(busy, &dir, &[], [0, 0], RecvRingSize::SMALL, 0, usize::MAX).expect("executor");
        exec.run().expect("run");
        let _ = std::fs::remove_dir_all(&dir);
        exec.machine
    }

    /// A loop busy above `SPARE_BUSY_MAX_PCT` gets no spare-time slices,
    /// though it waits between its turns; one well below gets them all
    /// along.
    #[test]
    fn spare_time_work_runs_only_while_the_loop_has_room() {
        assert_eq!(busy_loop(850).slices_after, 0, "slices in a loop 85 % busy");
        let quiet = busy_loop(100);
        assert!(quiet.slices_after > 0, "no slices in a loop 10 % busy");
        let gap = quiet.longest_gap_ns;
        assert!(gap < 500_000_000, "a loop 10 % busy went {gap} ns without a slice");
    }

    /// The machine hears once that its loop became busy, and nothing while
    /// it stays quiet.
    #[test]
    fn the_machine_hears_when_its_loop_becomes_busy() {
        assert_eq!(busy_loop(850).loads, [true]);
        assert!(busy_loop(100).loads.is_empty());
    }

    /// Spare-time work runs only when the loop would sleep: endless spare
    /// work never delays the machine's file opens or its timer.
    #[test]
    fn spare_time_work_yields_to_inputs_and_timers() {
        let dir = std::env::temp_dir().join(format!("plinth-runtime-spare-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        std::fs::write(dir.join("f"), [1u8; 3]).expect("file");
        let spare = Spare { slices: 0, slice_ns: 0, spent_ns: 0, longest_ns: 0, slices_with_input_ready: 0, opened: false, timer_fired: false, started: None };
        let mut exec = Executor::new(spare, &dir, &[], [0, 0], RecvRingSize::SMALL, 0, usize::MAX).expect("executor");
        let start = std::time::Instant::now();
        exec.run().expect("run");
        let took = start.elapsed();
        let m = &exec.machine;
        let (slices, late) = (m.slices, m.slices_with_input_ready);
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
        assert!(slices > 0, "no spare time while waiting 20 ms");
        assert_eq!(late, 0, "spare work ran past the timer");
        assert!(took < std::time::Duration::from_secs(1), "the timer waited for spare work: {took:?}");
    }

    /// Spare-time work gets at most the time the loop would have slept
    /// (`SPARE_SHARE_DIV`): endless work of 800 us slices (longer than a
    /// probe sleep) over a 20 ms wait.
    #[test]
    fn spare_time_work_takes_at_most_its_share_of_the_time_the_loop_would_sleep() {
        let dir = std::env::temp_dir().join(format!("plinth-runtime-spare-share-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        std::fs::write(dir.join("f"), [1u8; 3]).expect("file");
        let spare = Spare { slices: 0, slice_ns: 800_000, spent_ns: 0, longest_ns: 0, slices_with_input_ready: 0, opened: false, timer_fired: false, started: None };
        let mut exec = Executor::new(spare, &dir, &[], [0, 0], RecvRingSize::SMALL, 0, usize::MAX).expect("executor");
        let start = std::time::Instant::now();
        exec.run().expect("run");
        let took = start.elapsed().as_nanos() as u64;
        let (slices, spent, longest) = (exec.machine.slices, exec.machine.spent_ns, exec.machine.longest_ns);
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
        assert!(slices > 0, "no spare time while waiting 20 ms");
        // Its share of the time the loop did not spend in slices, give or
        // take the one slice that may run past it (longer than 800 us when
        // the thread was preempted).
        let share = (took - spent.min(took)) / SPARE_SHARE_DIV;
        assert!(spent <= share + longest, "spare work took {spent} ns of {took} ns (longest slice {longest} ns)");
    }

    /// Reads a memory-fs file in an endless chain (each answer asks the
    /// next read, answered inline) and waits for a second open through the
    /// ring: the drain bound lets the open complete.
    struct Chain {
        reads: u32,
        file: Option<FileId>,
        second: bool,
    }

    /// Chained reads before the test gives up on the second open.
    const CHAIN_READS_MAX: u32 = 1_000_000;

    impl Machine for Chain {
        fn handle(&mut self, _now: Mono, _wall_ms: u64, input: Input, out: &mut Vec<Output>) {
            let read = |file| Output::Read { token: Token { tag: 1, group: 0, seq: 3 }, file, offset: 0, len: 3 };
            match input {
                Input::Start => out.push(Output::Open { token: Token { tag: 5, group: 0, seq: 1 }, path: "f".into(), create: false }),
                Input::Opened { token, result: Ok((file, _)) } if token.seq == 1 => {
                    self.file = Some(file);
                    out.push(read(file));
                    out.push(Output::Open { token: Token { tag: 5, group: 0, seq: 2 }, path: "f".into(), create: false });
                }
                Input::Opened { .. } => self.second = true,
                Input::Read { .. } => {
                    self.reads += 1;
                    if let Some(file) = self.file {
                        out.push(read(file));
                    }
                }
                _ => {}
            }
        }

        fn should_exit(&self) -> bool {
            self.second || self.reads >= CHAIN_READS_MAX
        }
    }

    impl StatsSource for Chain {
        fn stats_lines(&mut self) -> Vec<String> {
            Vec::new()
        }
    }

    #[test]
    fn inline_read_chains_do_not_starve_io() {
        let root = Path::new("/dev/shm");
        if !root.is_dir() {
            return;
        }
        let dir = root.join(format!("plinth-runtime-chain-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        std::fs::write(dir.join("f"), [1u8; 3]).expect("file");
        let chain = Chain { reads: 0, file: None, second: false };
        let mut exec = Executor::new(chain, &dir, &[], [0, 0], RecvRingSize::SMALL, 0, usize::MAX).expect("executor");
        exec.run().expect("run");
        let (second, reads) = (exec.machine.second, exec.machine.reads);
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
        assert!(second, "the second open never completed after {} chained reads", reads);
    }

    /// Makes a file in a directory, removes the directory with the file in
    /// it, then the file, then the directory, and makes another file there.
    #[derive(Default)]
    struct DirGone {
        /// The result of each step.
        done: Vec<Result<(), IoError>>,
    }

    impl Machine for DirGone {
        fn handle(&mut self, _now: Mono, _wall_ms: u64, input: Input, out: &mut Vec<Output>) {
            match input {
                Input::Start => {}
                Input::Opened { result, .. } => self.done.push(result.map(|_| ())),
                Input::Done { result, .. } => self.done.push(result),
                _ => return,
            }
            let token = Token { tag: 5, group: 0, seq: self.done.len() as u64 };
            out.extend(match self.done.len() {
                0 => Some(Output::Open { token, path: "d/1/a".into(), create: true }),
                1 | 3 => Some(Output::RemoveDir { token, path: "d/1".into() }),
                2 => Some(Output::Remove { token, path: "d/1/a".into() }),
                4 => Some(Output::Open { token, path: "d/1/b".into(), create: true }),
                _ => None,
            });
        }

        fn should_exit(&self) -> bool {
            self.done.len() >= 5
        }
    }

    impl StatsSource for DirGone {
        fn stats_lines(&mut self) -> Vec<String> {
            Vec::new()
        }
    }

    #[test]
    fn only_an_empty_directory_goes_and_it_is_made_again() {
        let dir = std::env::temp_dir().join(format!("plinth-runtime-dir-gone-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let mut exec = Executor::new(DirGone::default(), &dir, &[], [0, 0], RecvRingSize::SMALL, 0, usize::MAX).expect("executor");
        exec.run().expect("run");
        let done = std::mem::take(&mut exec.machine.done);
        drop(exec);
        let left = dir.join("d/1/b").is_file() && !dir.join("d/1/a").exists();
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(done, [Ok(()), Err(IoError::Os(libc::ENOTEMPTY)), Ok(()), Ok(()), Ok(())]);
        assert!(left, "the second file is there, the first is not");
    }

    /// An executor running `Spinner` (never run here) with no listeners.
    fn idle_executor(name: &str, recv: RecvRingSize) -> (Executor<Spinner>, PathBuf) {
        idle_executor_in(&std::env::temp_dir(), name, recv)
    }

    fn idle_executor_in(root: &Path, name: &str, recv: RecvRingSize) -> (Executor<Spinner>, PathBuf) {
        let dir = root.join(format!("plinth-runtime-{}-{}", name, std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let exec = Executor::new(Spinner { timers: 0, opened: false }, &dir, &[], [0, 0], recv, 0, usize::MAX).expect("executor");
        (exec, dir)
    }

    /// A connected loopback socket (the server end) and its client end.
    fn socket_pair() -> (OwnedFd, std::net::TcpStream) {
        let l = TcpListener::bind("127.0.0.1:0").expect("bind");
        let client = std::net::TcpStream::connect(l.local_addr().expect("addr")).expect("connect");
        let (server, _) = l.accept().expect("accept");
        (server.into(), client)
    }

    /// A host that lost power says nothing: the kernel has to find out, or
    /// an idle connection from it stays open for good.
    #[test]
    fn a_connection_is_probed_while_idle() {
        let (mut exec, dir) = idle_executor("keepalive", RecvRingSize { buffers: 2, buffer_bytes: 1 << 10 });
        let (fd, _client) = socket_pair();
        let conn = exec.add_conn(fd, true).expect("conn");
        let fd = exec.conns.get(conn.0).expect("open").fd.as_raw_fd();
        let get = |level, name| {
            let mut v: libc::c_int = 0;
            let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
            // SAFETY: `fd` is open; `v` and `len` are live and sized as stated.
            let r = unsafe { libc::getsockopt(fd, level, name, (&mut v as *mut libc::c_int).cast(), &mut len) };
            assert_eq!(r, 0);
            v
        };
        assert_eq!(get(libc::SOL_SOCKET, libc::SO_KEEPALIVE), 1);
        let found_s = get(libc::IPPROTO_TCP, libc::TCP_KEEPIDLE) + get(libc::IPPROTO_TCP, libc::TCP_KEEPINTVL) * get(libc::IPPROTO_TCP, libc::TCP_KEEPCNT);
        assert_eq!(found_s, 90, "seconds until a dead peer is found");
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Several connections armed multishot receives before the kernel's
    /// first refusal came back: each later refusal falls back to
    /// single-shot too, instead of closing its connection. After multishot
    /// proved itself, `EINVAL` is the connection's own error.
    #[test]
    fn every_multishot_refusal_falls_back_to_single_shot() {
        let (mut exec, dir) = idle_executor("einval", RecvRingSize { buffers: 2, buffer_bytes: 1 << 10 });
        let (a, _ca) = socket_pair();
        let (b, _cb) = socket_pair();
        let a = exec.add_conn(a, false).expect("conn a");
        let b = exec.add_conn(b, false).expect("conn b");
        exec.recv_done(a, -libc::EINVAL, 0, false).expect("first refusal");
        assert_eq!(exec.multishot, Multishot::Refused);
        exec.recv_done(b, -libc::EINVAL, 0, false).expect("second refusal");
        assert!(exec.conns.contains(a.0) && exec.conns.contains(b.0), "a refused multishot closed its connection");
        exec.multishot = Multishot::Works;
        exec.recv_done(b, -libc::EINVAL, 0, false).expect("an error");
        assert!(!exec.conns.contains(b.0), "a real error keeps the connection");
        assert!(matches!(exec.inputs.back(), Some(Input::Closed { conn }) if *conn == b));
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A full submission queue submits in the middle of a reap: ring
    /// buffers given back before it are published first, so a receive
    /// re-armed in that submit finds them.
    #[test]
    fn a_mid_reap_submit_publishes_given_back_buffers() {
        let (mut exec, dir) = idle_executor("publish", RecvRingSize { buffers: 2, buffer_bytes: 1 << 10 });
        let Some(r) = exec.recv_ring.as_mut() else {
            // The kernel refused the ring: nothing to publish.
            drop(exec);
            let _ = std::fs::remove_dir_all(&dir);
            return;
        };
        // A buffer given back (as a reap does), not yet published.
        assert!(r.take(0, 0).is_some());
        let local = r.tail;
        // One more entry than the queue holds forces a submit.
        for seq in 0..=u64::from(RING_ENTRIES) {
            let nop = opcode::Nop::new().build();
            // SAFETY: a nop points at nothing.
            unsafe { exec.push(nop, Op::Fsync { token: Token { tag: 1, group: 0, seq } }) }.expect("push");
        }
        let r = exec.recv_ring.as_ref().expect("ring");
        // SAFETY: `base` is the registered ring's first entry; the tail is a
        // u16 inside it that only this thread writes.
        let published = unsafe { std::ptr::read_volatile(types::BufRingEntry::tail(r.base)) };
        assert_eq!(published, local, "the given-back buffer was not published before the submit");
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Timers that come due while a full drain left inputs queued are
    /// handled first, in due order (they used to wait behind up to two
    /// drains of received bytes).
    #[test]
    fn due_timers_go_ahead_of_left_over_inputs() {
        let (mut exec, dir) = idle_executor("timers-first", RecvRingSize { buffers: 0, buffer_bytes: 1 << 10 });
        for _ in 0..2 * INPUTS_PER_DRAIN {
            exec.inputs.push_back(Input::Closed { conn: ConnId(1) });
        }
        let token = |seq| Token { tag: 6, group: 0, seq };
        exec.add_timer(Mono(2), Timer::Machine(token(2)));
        exec.add_timer(Mono(1), Timer::Machine(token(1)));
        exec.add_timer(mono_now().plus_ms(60_000), Timer::Machine(token(3)));
        exec.fire_timers().expect("fire");
        let seqs: Vec<u64> = exec
            .inputs
            .iter()
            .take(3)
            .map(|i| match i {
                Input::Timer { token } => token.seq,
                _ => 0,
            })
            .collect();
        assert_eq!(seqs, vec![1, 2, 0], "due timers first, in order; the later one stays");
        assert_eq!(exec.inputs.len(), 2 * INPUTS_PER_DRAIN + 2);
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Takes `slow_us` for a closed connection and `slow_timer_us` for a
    /// timer. Timer 1 is due again at once each time, timer 2 every 20 ms.
    #[derive(Default)]
    struct Slow {
        slow_us: u64,
        slow_timer_us: u64,
        closed: u32,
        /// Connections closed when timer 2 first came.
        before_timer: Option<u32>,
        wakes: u32,
        exit_after: u32,
    }

    impl Machine for Slow {
        fn handle(&mut self, now: Mono, _wall_ms: u64, input: Input, out: &mut Vec<Output>) {
            let us = match input {
                Input::Closed { .. } => {
                    self.closed += 1;
                    self.slow_us
                }
                Input::Timer { token } => {
                    let at = if token.seq == 1 { Mono(0) } else { now.plus_ms(20) };
                    out.push(Output::SetTimer { token, at });
                    if token.seq == 1 {
                        self.wakes += 1;
                    } else {
                        self.before_timer.get_or_insert(self.closed);
                    }
                    self.slow_timer_us
                }
                _ => 0,
            };
            while mono_now().since(now) < us * 1_000 {}
        }

        fn should_exit(&self) -> bool {
            self.closed >= self.exit_after || self.wakes >= 1_000
        }
    }

    impl StatsSource for Slow {
        fn stats_lines(&mut self) -> Vec<String> {
            Vec::new()
        }
    }

    /// An executor of `machine` with `inputs` closed connections queued.
    fn slow_executor(name: &str, machine: Slow, inputs: usize) -> (Executor<Slow>, PathBuf) {
        let dir = std::env::temp_dir().join(format!("plinth-runtime-{}-{}", name, std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let mut exec = Executor::new(machine, &dir, &[], [0, 0], RecvRingSize { buffers: 0, buffer_bytes: 1 << 10 }, 0, usize::MAX).expect("executor");
        exec.inputs.extend((0..inputs).map(|_| Input::Closed { conn: ConnId(1) }));
        (exec, dir)
    }

    const TICK: Token = Token { tag: 6, group: 0, seq: 2 };

    /// Many slow inputs that came at once: a timer that comes due is handled
    /// after a drain's time, not after all of them.
    #[test]
    fn a_timer_does_not_wait_for_all_slow_inputs() {
        let (mut exec, dir) = slow_executor("slow-inputs", Slow { slow_us: 3_000, exit_after: 100, ..Slow::default() }, 100);
        exec.add_timer(mono_now().plus_ms(12), Timer::Machine(TICK));
        exec.run().expect("run");
        // Due within 4 of them, and a drain takes 4.
        assert!(exec.machine.before_timer.is_some_and(|n| n <= 9), "{:?} inputs first", exec.machine.before_timer);
        assert_eq!(exec.machine.closed, 100, "the others follow");
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Timers that alone take longer than a drain, turn after turn, leave
    /// the inputs their time.
    #[test]
    fn slow_timers_do_not_starve_the_inputs() {
        let (mut exec, dir) = slow_executor("slow-timers", Slow { slow_us: 3_000, slow_timer_us: 11_000, exit_after: 10, ..Slow::default() }, 10);
        exec.add_timer(Mono(1), Timer::Machine(Token { tag: 6, group: 0, seq: 1 }));
        exec.add_timer(Mono(2), Timer::Machine(TICK));
        exec.run().expect("run");
        assert_eq!(exec.machine.closed, 10);
        // At least one input goes in each turn, usually four.
        assert!(exec.machine.wakes <= 30, "{} wakes for 10 inputs", exec.machine.wakes);
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The time bound leaves no more waiting than the count does: a longer
    /// queue is worked off first.
    #[test]
    fn a_long_queue_is_worked_off_whatever_it_takes() {
        let (mut exec, dir) = slow_executor("long-queue", Slow { slow_us: 50, exit_after: u32::MAX, ..Slow::default() }, INPUTS_PER_DRAIN + 500);
        exec.drain_inputs().expect("drain");
        let left = exec.inputs.len();
        assert!(left < INPUTS_PER_DRAIN && left > 500, "{left} left: down to the bound, then for its time only");
        exec.drain_inputs().expect("drain");
        assert!(!exec.inputs.is_empty(), "its time only");
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn client_connections_get_a_quarter_of_the_fd_limit_unless_configured() {
        assert_eq!(client_conns_max(0, 1_024), 256);
        assert_eq!(client_conns_max(0, 1 << 20), 1 << 18);
        assert_eq!(client_conns_max(100, 1_024), 100);
        // Never 0: one client can always connect.
        assert_eq!((client_conns_max(0, 0), client_conns_max(0, 3)), (1, 1));
    }

    /// Counts accepted connections; exits when one closes (or after 10 s).
    struct Accepts {
        accepted: u32,
        timed_out: bool,
        exit: bool,
    }

    impl Machine for Accepts {
        fn handle(&mut self, now: Mono, _wall_ms: u64, input: Input, out: &mut Vec<Output>) {
            match input {
                Input::Start => out.push(Output::SetTimer { token: Token { tag: 6, group: 0, seq: 1 }, at: now.plus_ms(10_000) }),
                Input::Accepted { .. } => self.accepted += 1,
                Input::Closed { .. } => self.exit = true,
                Input::Timer { .. } => {
                    self.timed_out = true;
                    self.exit = true;
                }
                _ => {}
            }
        }

        fn should_exit(&self) -> bool {
            self.exit
        }
    }

    impl StatsSource for Accepts {
        fn stats_lines(&mut self) -> Vec<String> {
            Vec::new()
        }
    }

    /// With a cap of one client connection, a second one is closed at its
    /// accept (the machine never sees it); the first stays open.
    #[test]
    fn clients_over_the_cap_are_closed_at_accept() {
        use std::io::Read as _;
        let dir = std::env::temp_dir().join(format!("plinth-runtime-cap-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let machine = Accepts { accepted: 0, timed_out: false, exit: false };
        let listen = [(Listener::Client, "127.0.0.1:0".to_string())];
        let mut exec = Executor::new(machine, &dir, &listen, [0, 0], RecvRingSize::SMALL, 0, 1).expect("executor");
        let addr = exec.listeners[0].1.local_addr().expect("bound");
        let client = std::thread::spawn(move || -> std::io::Result<usize> {
            let first = std::net::TcpStream::connect(addr)?;
            let mut second = std::net::TcpStream::connect(addr)?;
            second.set_read_timeout(Some(std::time::Duration::from_secs(5)))?;
            let mut buf = [0u8; 1];
            // End of stream: the engine closed it.
            let n = second.read(&mut buf)?;
            // Closing the first ends the run.
            drop(first);
            Ok(n)
        });
        exec.run().expect("run");
        let (accepted, timed_out, clients, refused) = (exec.machine.accepted, exec.machine.timed_out, exec.clients, exec.clients_refused);
        drop(exec);
        let read = client.join().expect("client thread");
        let _ = std::fs::remove_dir_all(&dir);
        assert!(!timed_out, "the first connection never closed");
        assert_eq!(read.expect("the second connection was not closed"), 0);
        assert_eq!((accepted, refused), (1, 1));
        assert_eq!(clients, 0, "the closed first connection is no longer counted");
    }

    /// Descriptors of closed connections and files close before the loop
    /// sleeps, once the entries that may name them are submitted.
    #[test]
    fn closing_descriptors_close_before_the_wait() {
        let (mut exec, dir) = idle_executor("closing", RecvRingSize { buffers: 0, buffer_bytes: 1 << 10 });
        let mut ends = [0 as RawFd; 2];
        // SAFETY: pipe2 writes two descriptors into `ends`, a live array of two.
        assert_eq!(unsafe { libc::pipe2(ends.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) }, 0);
        // SAFETY: both are new descriptors owned by nothing else.
        let (read_end, write_end) = unsafe { (OwnedFd::from_raw_fd(ends[0]), OwnedFd::from_raw_fd(ends[1])) };
        exec.closing.push(write_end);
        // An entry not yet submitted (it might name the descriptor).
        let nop = opcode::Nop::new().build();
        // SAFETY: a nop points at nothing.
        unsafe { exec.push(nop, Op::Fsync { token: Token { tag: 1, group: 0, seq: 1 } }) }.expect("push");
        exec.release_closing().expect("release");
        assert!(exec.closing.is_empty());
        // The write end is closed: the read end reads end of file (0), not
        // `EAGAIN` (-1).
        let mut b = [0u8; 1];
        // SAFETY: reads at most one byte into `b`, a live one-byte array.
        let n = unsafe { libc::read(read_end.as_raw_fd(), b.as_mut_ptr().cast(), 1) };
        assert_eq!(n, 0, "the write end is still open");
        // Nothing to close: nothing happens.
        exec.release_closing().expect("release");
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// True while the pipe's write end is still open (non-blocking read returns
    /// `WouldBlock`); false once the write end has closed (read returns EOF 0).
    fn pipe_write_end_open(read_end: &OwnedFd) -> bool {
        let mut b = [0u8; 1];
        loop {
            // SAFETY: reads at most one byte into `b`, a live one-byte array.
            let n = unsafe { libc::read(read_end.as_raw_fd(), b.as_mut_ptr().cast(), 1) };
            if n == 0 {
                return false;
            }
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            assert!(n < 0 && err.kind() == io::ErrorKind::WouldBlock, "unexpected pipe read result: n={n}, err={err}");
            return true;
        }
    }

    /// Checks whether a descriptor in `closing` stays open across `wait()`
    /// while an SQE remains unsubmitted, and exits once the delayed write
    /// completes (or on timeout).
    struct DelayedClose {
        read_end: OwnedFd,
        open_before_submit: Option<bool>,
        closed_after_submit: Option<bool>,
        written_seen: bool,
        timed_out: bool,
        exit: bool,
    }

    impl Machine for DelayedClose {
        fn handle(&mut self, now: Mono, _wall_ms: u64, input: Input, out: &mut Vec<Output>) {
            match input {
                Input::Start => {
                    out.push(Output::SetTimer { token: Token { tag: 6, group: 0, seq: 99 }, at: now.plus_ms(5_000) });
                }
                Input::Allocated { token, .. } if matches!(token.seq, 1 | 2) => {
                    self.open_before_submit.get_or_insert_with(|| pipe_write_end_open(&self.read_end));
                }
                Input::Written { token, .. } if token.seq == 3 => {
                    self.closed_after_submit = Some(!pipe_write_end_open(&self.read_end));
                    self.written_seen = true;
                    self.exit = true;
                }
                Input::Timer { .. } => {
                    self.timed_out = true;
                    self.exit = true;
                }
                _ => {}
            }
        }

        fn should_exit(&self) -> bool {
            self.exit
        }
    }

    impl StatsSource for DelayedClose {
        fn stats_lines(&mut self) -> Vec<String> {
            Vec::new()
        }
    }

    /// Descriptors in `closing` must stay open across `wait()` when the
    /// submission queue still holds unsubmitted entries (for example after an
    /// early submission stop without `IORING_SETUP_SUBMIT_ALL`), and close once
    /// a later submit empties the queue.
    #[test]
    fn closing_descriptors_stay_open_when_wait_leaves_unsubmitted_sqes() {
        let dir = std::env::temp_dir().join(format!("plinth-runtime-closing-wait-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        std::fs::write(dir.join("out"), b"").expect("create");
        let file = std::fs::File::options().read(true).write(true).open(dir.join("out")).expect("open");
        let mut ends = [0 as RawFd; 2];
        // SAFETY: pipe2 writes two descriptors into `ends`, a live array of two.
        assert_eq!(unsafe { libc::pipe2(ends.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) }, 0);
        // SAFETY: both are new descriptors owned by nothing else.
        let (read_end, write_end) = unsafe { (OwnedFd::from_raw_fd(ends[0]), OwnedFd::from_raw_fd(ends[1])) };
        let machine = DelayedClose {
            read_end,
            open_before_submit: None,
            closed_after_submit: None,
            written_seen: false,
            timed_out: false,
            exit: false,
        };
        let mut exec = Executor::new(machine, &dir, &[], [0, 0], RecvRingSize { buffers: 0, buffer_bytes: 1 << 10 }, 0, usize::MAX).expect("executor");
        let file_id = FileId(exec.files.insert(File { fd: file.into(), memory: false, nowait: true, #[cfg(feature = "log-grow")] log_reservation: 0 }).expect("file slot"));
        // Two SQEs that fail `io_init_req` (unregistered personality): without
        // `IORING_SETUP_SUBMIT_ALL`, `release_closing()` stops after the first
        // and `wait()` stops after the second, leaving the trailing `Write`
        // unsubmitted when `wait()` returns.
        for seq in 1..=2 {
            let bad = opcode::Nop::new().build().personality(u16::MAX);
            // SAFETY: a nop points at nothing.
            unsafe { exec.push(bad, Op::Allocate { token: Token { tag: 1, group: 0, seq } }) }.expect("push bad");
        }
        exec.exec(Output::Write { token: Token { tag: 1, group: 0, seq: 3 }, file: file_id, offset: 0, data: b"hello".to_vec() }).expect("write");
        exec.exec(Output::CloseFile { file: file_id }).expect("close file");
        exec.closing.push(write_end);

        exec.run().expect("run");

        let (open_before_submit, closed_after_submit, written_seen, timed_out) = (
            exec.machine.open_before_submit,
            exec.machine.closed_after_submit,
            exec.machine.written_seen,
            exec.machine.timed_out,
        );
        drop(exec);
        let wrote = std::fs::read(dir.join("out")).expect("read out");
        let _ = std::fs::remove_dir_all(&dir);
        assert!(!timed_out, "delayed write never completed");
        assert!(written_seen, "delayed write completion was not delivered");
        assert_eq!(open_before_submit, Some(true), "closing fd was closed while SQEs were still unsubmitted");
        assert_eq!(wrote, b"hello", "unsubmitted write did not land because its fd closed early");
        assert_eq!(closed_after_submit, Some(true), "closing fd was not released after the submission queue emptied");
    }

    #[test]
    fn sockaddr_layout() {
        let v4 = SockAddr::new("127.0.0.1:80".parse().expect("literal"));
        assert_eq!(v4.domain(), libc::AF_INET);
        assert_eq!(v4.ptr_len().1 as usize, std::mem::size_of::<libc::sockaddr_in>());
        let v6 = SockAddr::new("[::1]:80".parse().expect("literal"));
        assert_eq!(v6.domain(), libc::AF_INET6);
    }

    // ----- periodic syncfs --------------------------

    fn syncfs_token(seq: u64) -> Token {
        Token { tag: plinth_core::io::tag::LOG, group: 0, seq }
    }

    fn reserve_file(exec: &mut Executor<Spinner>, dir: &Path, memory: bool, writable: bool) -> (FileId, std::fs::File) {
        let path = dir.join("reserve");
        let file = std::fs::File::options().create_new(true).read(true).write(true).open(&path).expect("create");
        let fd = if writable { file.try_clone().expect("copy") } else { std::fs::File::open(&path).expect("read only") };
        std::fs::remove_file(&path).expect("unlink");
        let id = exec.files.insert(File { fd: fd.into(), memory, nowait: true, #[cfg(feature = "log-grow")] log_reservation: 0 }).expect("room");
        (FileId(id), file)
    }

    fn reserve_step(exec: &mut Executor<Spinner>) {
        // Advance the executor's own timer. Avoid measuring a wall clock or
        // depending on how quickly the kernel runs the request.
        if exec.ops.len() == 0 {
            let (_, timer) = exec.timers.pop_first().expect("pending reservation");
            exec.add_timer(Mono(0), timer);
            exec.fire_timers().expect("timers");
            if exec.ops.len() == 0 {
                return;
            }
        }
        exec.ring.submitter().submit_and_wait(1).expect("submit");
        exec.reap().expect("reap");
    }

    fn reserve_finish(exec: &mut Executor<Spinner>, seq: u64, result: Result<(), IoError>) {
        for _ in 0..32 {
            if let Some(input) = exec.inputs.pop_front() {
                assert_eq!(input, Input::Allocated { token: syncfs_token(seq), result });
                return;
            }
            reserve_step(exec);
        }
        panic!("no reservation answer");
    }

    #[test]
    fn a_busy_loop_spaces_reservations_and_an_idle_loop_resumes_immediately() {
        let (mut exec, dir) = idle_executor("reserve-busy", RecvRingSize { buffers: 0, buffer_bytes: 1024 });
        let (file, _) = reserve_file(&mut exec, &dir, true, true);
        std::fs::remove_dir(dir).expect("cleanup");
        exec.load = LoopLoad::new(0);
        assert!(exec.load.worked(1_000_000_000, 900_000_000));
        let before = mono_now();
        exec.exec(Output::Allocate { token: syncfs_token(1), file, len: 3 * RESERVE_PIECE }).expect("exec");
        reserve_step(&mut exec);
        let (&(at, _), _) = exec.timers.first_key_value().expect("next part");
        assert!(at >= before.plus_ms(RESERVE_GAP_MS));
        assert!(exec.inputs.is_empty());
        assert!(exec.load.worked(2_000_000_000, 0));
        reserve_step(&mut exec);
        let (&(at, _), _) = exec.timers.first_key_value().expect("last part");
        assert_eq!(at, Mono(0));
        assert!(exec.inputs.is_empty());
        reserve_finish(&mut exec, 1, Ok(()));
        assert_eq!(exec.reserve_bytes, 0);
        assert!(exec.reservations.is_empty() && exec.timers.is_empty() && exec.inputs.is_empty());
    }

    #[test]
    fn a_full_reservation_queue_sends_the_overflow_directly_and_recovers() {
        let (mut exec, dir) = idle_executor("reserve-cap", RecvRingSize { buffers: 0, buffer_bytes: 1024 });
        // A read-only descriptor exercises the exact limit without using that space.
        let (bad, _) = reserve_file(&mut exec, &dir, true, false);
        let (good, _) = reserve_file(&mut exec, &dir, true, true);
        std::fs::remove_dir(dir).expect("cleanup");
        let len = 2 * RESERVE_PIECE;
        exec.exec(Output::Allocate { token: syncfs_token(1), file: bad, len: RESERVE_QUEUE_BYTES }).expect("large");
        exec.exec(Output::Allocate { token: syncfs_token(2), file: good, len }).expect("direct");
        assert_eq!(exec.reserve_bytes, RESERVE_QUEUE_BYTES);
        assert_eq!(exec.reservations.len(), 1);
        assert_eq!(exec.ops.len(), 2);
        // Either request can complete first.
        while exec.ops.len() > 0 {
            reserve_step(&mut exec);
        }
        assert_eq!(exec.inputs.len(), 2);
        assert!(exec.inputs.contains(&Input::Allocated { token: syncfs_token(1), result: Err(IoError::Os(libc::EBADF)) }));
        assert!(exec.inputs.contains(&Input::Allocated { token: syncfs_token(2), result: Ok(()) }));
        exec.inputs.clear();
        assert_eq!(exec.reserve_bytes, 0);
        assert!(exec.reservations.is_empty() && exec.timers.is_empty());
        exec.exec(Output::Allocate { token: syncfs_token(3), file: good, len }).expect("queued");
        assert_eq!(exec.reserve_bytes, len);
        reserve_finish(&mut exec, 3, Ok(()));
        assert_eq!(exec.reserve_bytes, 0);
        assert!(exec.reservations.is_empty() && exec.timers.is_empty() && exec.inputs.is_empty());
    }

    #[test]
    fn tmpfs_reservations_give_the_loop_a_turn() {
        use std::os::unix::fs::MetadataExt as _;
        let (mut exec, dir) = idle_executor("reserve-turn", RecvRingSize { buffers: 0, buffer_bytes: 1024 });
        let (file, f) = reserve_file(&mut exec, &dir, true, true);
        std::fs::remove_dir(dir).expect("cleanup");
        let token = syncfs_token(1);
        let len = (4 << 20) + 71;
        exec.exec(Output::Allocate { token, file, len }).expect("exec");
        reserve_step(&mut exec);
        assert!(exec.inputs.is_empty(), "large reservation finished in one operation");
        assert_eq!(exec.ops.len(), 0, "queued the next part before yielding");
        assert_eq!(exec.timers.len(), 1);
        // The machine can write ahead of the reservation. Later parts
        // must leave those bytes and the real file size alone.
        let write = syncfs_token(9);
        let offset = (2 << 20) + 3;
        exec.exec(Output::Write { token: write, file, offset, data: vec![5, 6, 7] }).expect("write");
        reserve_step(&mut exec);
        assert_eq!(exec.inputs.pop_front(), Some(Input::Written { token: write, result: Ok(()) }));
        assert_eq!(exec.timers.len(), 1);
        reserve_finish(&mut exec, 1, Ok(()));
        assert!(exec.timers.is_empty() && exec.inputs.is_empty() && exec.ops.len() == 0);
        let calls = exec.stats.op(OpKind::Allocate, token.tag);
        assert_eq!((calls.submitted, calls.completed, calls.failed), (5, 5, 0));
        let meta = f.metadata().expect("metadata");
        assert_eq!(meta.len(), offset + 3);
        assert!(meta.blocks() * 512 >= len);
        let mut bytes = [0; 3];
        std::os::unix::fs::FileExt::read_exact_at(&f, &mut bytes, offset).expect("read back");
        assert_eq!(bytes, [5, 6, 7]);
    }

    #[test]
    fn tmpfs_reservations_share_a_slot_and_check_the_generation() {
        use std::os::unix::fs::MetadataExt as _;
        let (mut exec, dir) = idle_executor("reserve-backlog", RecvRingSize { buffers: 0, buffer_bytes: 1024 });
        let (a, _) = reserve_file(&mut exec, &dir, true, true);
        let (b, _) = reserve_file(&mut exec, &dir, true, true);
        for (seq, file) in [(1, a), (2, b)] {
            exec.exec(Output::Allocate { token: syncfs_token(seq), file, len: 5 << 20 }).expect("exec");
        }
        exec.exec(Output::CloseFile { file: b }).expect("close");
        let (c, fresh) = reserve_file(&mut exec, &dir, true, true);
        std::fs::remove_dir(dir).expect("cleanup");
        assert_ne!(b, c);
        assert_eq!(b.0 & 0xffff_ffff, c.0 & 0xffff_ffff);
        assert_eq!(exec.ops.len(), 1, "concurrent large reservations");
        reserve_finish(&mut exec, 1, Ok(()));
        reserve_finish(&mut exec, 2, Err(IoError::Os(libc::EBADF)));
        assert_eq!(fresh.metadata().expect("stat").blocks(), 0);
        assert!(exec.timers.is_empty() && exec.inputs.is_empty() && exec.ops.len() == 0);
    }

    #[test]
    fn tmpfs_reservations_recheck_a_file_between_parts() {
        use std::os::unix::fs::MetadataExt as _;
        let (mut exec, dir) = idle_executor("reserve-part", RecvRingSize { buffers: 0, buffer_bytes: 1024 });
        let (file, _) = reserve_file(&mut exec, &dir, true, true);
        exec.exec(Output::Allocate { token: syncfs_token(1), file, len: 4 << 20 }).expect("exec");
        reserve_step(&mut exec);
        exec.exec(Output::CloseFile { file }).expect("close");
        let (other, fresh) = reserve_file(&mut exec, &dir, true, true);
        std::fs::remove_dir(dir).expect("cleanup");
        assert_ne!(file, other);
        assert!(exec.inputs.is_empty(), "no gap before the next part");
        reserve_finish(&mut exec, 1, Err(IoError::Os(libc::EBADF)));
        assert_eq!(fresh.metadata().expect("stat").blocks(), 0);
        assert!(exec.timers.is_empty() && exec.inputs.is_empty() && exec.ops.len() == 0);
    }

    #[test]
    fn tmpfs_reservations_report_one_error_and_continue() {
        let (mut exec, dir) = idle_executor("reserve-error", RecvRingSize { buffers: 0, buffer_bytes: 1024 });
        let (bad, _) = reserve_file(&mut exec, &dir, true, false);
        let (good, _) = reserve_file(&mut exec, &dir, true, true);
        std::fs::remove_dir(dir).expect("cleanup");
        for (seq, file) in [(1, bad), (2, good)] {
            exec.exec(Output::Allocate { token: syncfs_token(seq), file, len: 2 << 20 }).expect("exec");
        }
        assert_eq!(exec.ops.len(), 1, "started the next reservation before the first finished");
        reserve_finish(&mut exec, 1, Err(IoError::Os(libc::EBADF)));
        reserve_finish(&mut exec, 2, Ok(()));
        let calls = exec.stats.op(OpKind::Allocate, syncfs_token(1).tag);
        assert_eq!((calls.submitted, calls.completed, calls.failed), (3, 3, 1));
        assert!(exec.timers.is_empty() && exec.inputs.is_empty() && exec.ops.len() == 0);
    }

    #[test]
    fn only_reserved_disk_logs_grow_a_chunk_at_a_time() {
        use std::os::unix::fs::FileExt;
        for (memory, tag) in [(false, plinth_core::io::tag::LOG), (true, plinth_core::io::tag::LOG), (false, plinth_core::io::tag::WARM)] {
            let (mut exec, dir) = idle_executor("grow-log", RecvRingSize { buffers: 0, buffer_bytes: 1024 });
            let (file, f) = reserve_file(&mut exec, &dir, memory, true);
            let len = LOG_GROW_BYTES + 32;
            let token = Token { tag, group: 1, seq: 1 };
            exec.exec(Output::Allocate { token, file, len }).unwrap();
            while exec.inputs.is_empty() {
                reserve_step(&mut exec);
            }
            assert_eq!(exec.inputs.pop_front(), Some(Input::Allocated { token, result: Ok(()) }));
            assert_eq!(f.metadata().unwrap().len(), 0);
            let grow = cfg!(feature = "log-grow") && !memory && tag == plinth_core::io::tag::LOG;
            for (offset, expected) in [(0, LOG_GROW_BYTES), (2, LOG_GROW_BYTES), (LOG_GROW_BYTES - 1, len)] {
                exec.exec(Output::Write { token, file, offset, data: vec![7, 8] }).unwrap();
                while exec.ops.len() != 0 {
                    reserve_step(&mut exec);
                }
                assert_eq!(exec.inputs.pop_front(), Some(Input::Written { token, result: Ok(()) }));
                assert!(exec.inputs.is_empty());
                assert_eq!(f.metadata().unwrap().len(), if grow { expected } else { offset + 2 });
                let mut read = [0; 2];
                f.read_exact_at(&mut read, offset).unwrap();
                assert_eq!(read, [7, 8]);
            }
            std::fs::remove_dir(dir).unwrap();
        }
    }

    #[test]
    fn tmpfs_reservations_leave_small_and_disk_requests_whole() {
        let (mut exec, dir) = idle_executor("reserve-whole", RecvRingSize { buffers: 0, buffer_bytes: 1024 });
        for (seq, memory, len) in [(1, true, 1 << 20), (2, false, 5 << 20)] {
            let (file, _) = reserve_file(&mut exec, &dir, memory, true);
            exec.exec(Output::Allocate { token: syncfs_token(seq), file, len }).expect("exec");
            reserve_step(&mut exec);
            assert_eq!(exec.inputs.pop_front(), Some(Input::Allocated { token: syncfs_token(seq), result: Ok(()) }));
            assert!(exec.timers.is_empty() && exec.inputs.is_empty() && exec.ops.len() == 0);
        }
        let (file, _) = reserve_file(&mut exec, &dir, true, true);
        for len in [0, u64::MAX] {
            let token = syncfs_token(3);
            exec.exec(Output::Allocate { token, file, len }).expect("exec");
            reserve_step(&mut exec);
            assert!(matches!(exec.inputs.pop_front(), Some(Input::Allocated { token: t, result: Err(_) }) if t == token));
            assert!(exec.timers.is_empty() && exec.inputs.is_empty() && exec.ops.len() == 0);
        }
        std::fs::remove_dir(dir).expect("cleanup");
    }

    /// Submit and reap until a `Synced` input is queued; it, taken out.
    fn next_synced(exec: &mut Executor<Spinner>) -> (Token, Result<(), IoError>) {
        for _ in 0..1000 {
            if let Some(at) = exec.inputs.iter().position(|i| matches!(i, Input::Synced { .. })) {
                if let Some(Input::Synced { token, result }) = exec.inputs.remove(at) {
                    return (token, result);
                }
            }
            exec.ring.submitter().submit_and_wait(1).expect("submit");
            exec.reap().expect("reap");
        }
        panic!("no syncfs answer");
    }

    /// A held syncfs call: it reports `started`, and ends when `release`
    /// sends, with `result`.
    fn held_syncfs(errno: i32) -> (crate::syncfs::SyncCall, std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (started_tx, started) = std::sync::mpsc::channel();
        let (release, release_rx) = std::sync::mpsc::channel::<()>();
        let call: crate::syncfs::SyncCall = Box::new(move |_| {
            started_tx.send(()).ok();
            release_rx.recv().ok();
            if errno == 0 {
                Ok(())
            } else {
                Err(io::Error::from_raw_os_error(errno))
            }
        });
        (call, started, release)
    }

    /// The real syncfs, through the thread, answered as a ring completion
    /// and timed as its own op kind.
    #[test]
    fn a_syncfs_is_answered_through_the_ring() {
        let (mut exec, dir) = idle_executor("syncfs", RecvRingSize { buffers: 0, buffer_bytes: 1 << 10 });
        exec.exec(Output::SyncFs { token: syncfs_token(1) }).expect("exec");
        assert!(exec.ops.values().any(|f| f.kind == OpKind::Syncfs), "the answer's read is in flight");
        assert_eq!(next_synced(&mut exec), (syncfs_token(1), Ok(())));
        // A second one after the first ended runs too.
        exec.exec(Output::SyncFs { token: syncfs_token(2) }).expect("exec");
        assert_eq!(next_synced(&mut exec), (syncfs_token(2), Ok(())));
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// syncfs's writeback error reaches the engine as the sync's result.
    #[test]
    fn a_syncfs_error_is_the_syncs_result() {
        let (mut exec, dir) = idle_executor("syncfs-error", RecvRingSize { buffers: 0, buffer_bytes: 1 << 10 });
        exec.replace_syncfs(Box::new(|_| Err(io::Error::from_raw_os_error(libc::EIO))));
        exec.exec(Output::SyncFs { token: syncfs_token(1) }).expect("exec");
        assert_eq!(crate::failed_syncs(&dir), 0);
        assert_eq!(next_synced(&mut exec), (syncfs_token(1), Err(IoError::Os(libc::EIO))));
        assert_eq!(crate::failed_syncs(&dir), 1, "the next start knows");
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A failed syncfs caused by ENOSPC/EROFS still notes the failure for
    /// the next start even when `data_dir/FAILED-SYNCS` cannot be written.
    #[test]
    fn a_syncfs_enospc_is_noted_even_when_data_dir_cannot_write_marker() {
        let (mut exec, dir) = idle_executor("syncfs-enospc", RecvRingSize { buffers: 0, buffer_bytes: 1 << 10 });
        let _ = std::fs::remove_file(dir.join(crate::FAILED_SYNCS));
        std::fs::create_dir_all(dir.join(crate::FAILED_SYNCS)).expect("block data_dir marker");
        exec.replace_syncfs(Box::new(|_| Err(io::Error::from_raw_os_error(libc::ENOSPC))));
        exec.exec(Output::SyncFs { token: syncfs_token(1) }).expect("exec");
        assert_eq!(crate::failed_syncs(&dir), 0);
        assert_eq!(next_synced(&mut exec), (syncfs_token(1), Err(IoError::NoSpace)));
        assert_eq!(crate::failed_syncs(&dir), 1, "the next start knows despite unwritable data_dir");
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The kernel keeps what a failed sync could not write, and counts it
    /// as on disk: nothing may read it back.
    #[test]
    fn a_failed_sync_leaves_nothing_in_memory() {
        let disk = Path::new("/var/tmp");
        let root = if disk.is_dir() { disk.to_path_buf() } else { std::env::temp_dir() };
        let (mut exec, dir) = idle_executor_in(&root, "failed-sync", RecvRingSize { buffers: 0, buffer_bytes: 1 << 10 });
        std::fs::write(dir.join("log"), vec![7u8; 100_000]).expect("write");
        let f = std::fs::File::options().read(true).write(true).open(dir.join("log")).expect("open");
        let id = exec.files.insert(File { fd: f.try_clone().expect("fd").into(), memory: false, nowait: true, #[cfg(feature = "log-grow")] log_reservation: 0 }).expect("room");
        let sync = |exec: &mut Executor<Spinner>, seq| {
            exec.exec(Output::Sync { token: syncfs_token(seq), file: FileId(id) }).expect("exec");
            next_synced(exec).1
        };
        // How much of the file is in memory (`None`: not to be asked here).
        let cached = || {
            let mut buf = vec![0u8; 100_000];
            let iov = libc::iovec { iov_base: buf.as_mut_ptr().cast(), iov_len: buf.len() };
            // SAFETY: one live buffer of the length given; the call ends here.
            let n = unsafe { libc::preadv2(f.as_raw_fd(), &iov, 1, 0, libc::RWF_NOWAIT) };
            match (n, io::Error::last_os_error().raw_os_error()) {
                (-1, Some(libc::EAGAIN)) => Some(0),
                (-1, _) => None,
                _ => Some(n),
            }
        };
        let asked = !on_memory_fs(f.as_raw_fd()) && cached().is_some();
        assert_eq!(sync(&mut exec, 1), Ok(()));
        assert!(!asked || cached() == Some(100_000));
        assert_eq!(crate::failed_syncs(&dir), 0);
        exec.fail_syncs = true;
        assert_eq!(sync(&mut exec, 2), Err(IoError::Os(libc::EIO)));
        assert!(!asked || cached() == Some(0), "{:?}", cached());
        assert_eq!(sync(&mut exec, 3), Err(IoError::Os(libc::EIO)));
        assert_eq!(crate::failed_syncs(&dir), 2, "each start is told apart");
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The loop never waits for a running syncfs; a second asked while
    /// one runs is the engine's bug, refused at once.
    #[test]
    fn a_second_syncfs_while_one_runs_is_refused() {
        let (mut exec, dir) = idle_executor("syncfs-busy", RecvRingSize { buffers: 0, buffer_bytes: 1 << 10 });
        let (call, started, release) = held_syncfs(0);
        exec.replace_syncfs(call);
        exec.exec(Output::SyncFs { token: syncfs_token(1) }).expect("exec");
        exec.ring.submitter().submit().expect("submit");
        started.recv_timeout(std::time::Duration::from_secs(5)).expect("started");
        exec.exec(Output::SyncFs { token: syncfs_token(2) }).expect("exec");
        assert_eq!(next_synced(&mut exec), (syncfs_token(2), Err(IoError::Os(libc::EBUSY))));
        release.send(()).expect("release");
        assert_eq!(next_synced(&mut exec), (syncfs_token(1), Ok(())));
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Shutdown while a syncfs runs: dropping the executor waits for the
    /// call to end (the thread is joined), and does not hang.
    #[test]
    fn shutdown_with_a_syncfs_in_flight_waits_for_it() {
        let (mut exec, dir) = idle_executor("syncfs-stop", RecvRingSize { buffers: 0, buffer_bytes: 1 << 10 });
        let (call, started, release) = held_syncfs(0);
        exec.replace_syncfs(call);
        exec.exec(Output::SyncFs { token: syncfs_token(1) }).expect("exec");
        exec.ring.submitter().submit().expect("submit");
        started.recv_timeout(std::time::Duration::from_secs(5)).expect("started");
        let released = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let r = released.clone();
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(50));
            r.store(true, std::sync::atomic::Ordering::SeqCst);
            release.send(()).ok();
        });
        drop(exec);
        assert!(released.load(std::sync::atomic::Ordering::SeqCst), "dropped before the running call ended");
        releaser.join().expect("releaser");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Closing a paused client that already dropped `put_off` bytes discards
    /// its later queued `Input::Received` chunks so no hole appears in its
    /// TCP byte stream, while keeping other connections and non-paused
    /// write-then-close clients intact.
    #[test]
    fn closing_a_paused_client_drops_queued_receives_after_put_off() {
        let (mut exec, dir) = idle_executor("paused-close", RecvRingSize { buffers: 0, buffer_bytes: 1 << 10 });
        let drain = |exec: &mut Executor<Spinner>| {
            let mut got = Vec::new();
            let mut times = Vec::new();
            while let Some(i) = exec.next_input() {
                if matches!(i, Input::Received { .. }) {
                    times.push(exec.received_at.pop_front());
                }
                got.push(i);
            }
            (got, times)
        };

        // Case 1: `put_off_bytes > SEND_QUEUE_MAX` closes `conn` inside
        // `next_input`; a later queued chunk of `conn` must not follow.
        let (fd1, _c1) = socket_pair();
        let (fd2, _c2) = socket_pair();
        let conn = exec.add_conn(fd1, true).expect("conn");
        let other = exec.add_conn(fd2, true).expect("other");
        exec.conns.get_mut(conn.0).expect("open").queue.plain_bytes = CLIENT_PAUSE_BYTES + 1;
        exec.awake_at = 10;
        exec.queue_received(conn, vec![1; SEND_QUEUE_MAX + 1]);
        exec.awake_at = 20;
        exec.queue_received(other, vec![9; 4]);
        exec.awake_at = 30;
        exec.queue_received(conn, vec![2; 16]);
        let (got, times) = drain(&mut exec);
        assert_eq!(got.len(), 2, "later chunk of closed paused client leaked");
        assert!(matches!(&got[0], Input::Received { conn: id, data } if *id == other && data == &[9; 4]));
        assert!(matches!(&got[1], Input::Closed { conn: id } if *id == conn));
        assert_eq!(times, vec![Some(20)]);
        assert!(exec.received_at.is_empty());

        // Case 2: EOF / send error closes a client with non-empty `put_off`
        // while a later chunk is already queued in `inputs`.
        let (fd3, _c3) = socket_pair();
        let conn2 = exec.add_conn(fd3, true).expect("conn2");
        exec.conns.get_mut(conn2.0).expect("open").queue.plain_bytes = CLIENT_PAUSE_BYTES + 1;
        exec.awake_at = 40;
        exec.queue_received(conn2, vec![3; 16]);
        assert!(exec.next_input().is_none(), "first chunk put off");
        exec.awake_at = 50;
        exec.queue_received(conn2, vec![4; 16]);
        exec.close_conn(conn2);
        let (got, times) = drain(&mut exec);
        assert_eq!(got.len(), 1, "chunk after dropped put_off leaked on close");
        assert!(matches!(&got[0], Input::Closed { conn: id } if *id == conn2));
        assert!(times.is_empty());
        assert!(exec.received_at.is_empty());

        // Case 3: normal client (no `put_off`) that writes and closes still
        // has its final request delivered before `Closed`.
        let (fd4, _c4) = socket_pair();
        let conn3 = exec.add_conn(fd4, true).expect("conn3");
        exec.awake_at = 60;
        exec.queue_received(conn3, vec![5; 8]);
        exec.close_conn(conn3);
        let (got, times) = drain(&mut exec);
        assert_eq!(got.len(), 2);
        assert!(matches!(&got[0], Input::Received { conn: id, data } if *id == conn3 && data == &[5; 8]));
        assert!(matches!(&got[1], Input::Closed { conn: id } if *id == conn3));
        assert_eq!(times, vec![Some(60)]);
        assert!(exec.received_at.is_empty());

        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Global client queued-send + `put_off` bytes must be bounded across all
    /// client connections: exceeding the global cap closes the largest slow
    /// client(s) while leaving fast small-buffer clients open.
    #[test]
    fn global_client_buffer_cap_closes_largest_slow_client_and_keeps_fast_client() {
        let (mut exec, dir) = idle_executor("client-buf-cap", RecvRingSize { buffers: 0, buffer_bytes: 1 << 10 });
        let cap = 2 * CLIENT_SEND_MAX;
        let total_client_bytes = |exec: &Executor<Spinner>| -> usize {
            exec.conns
                .values()
                .filter(|c| c.client)
                .map(|c| c.queue.plain_bytes.saturating_add(c.put_off_bytes))
                .sum()
        };

        let (fd_fast, _c_fast) = socket_pair();
        let (fd1, _c1) = socket_pair();
        let (fd2, _c2) = socket_pair();
        let (fd3, _c3) = socket_pair();
        let fast = exec.add_conn(fd_fast, true).expect("fast");
        let s1 = exec.add_conn(fd1, true).expect("s1");
        let s2 = exec.add_conn(fd2, true).expect("s2");
        let s3 = exec.add_conn(fd3, true).expect("s3");

        // Each slow client stays well below per-client `CLIENT_SEND_MAX` (64 MiB),
        // but together s1 (56) + s2 (48) + s3 (40) = 144 MiB > 128 MiB global cap.
        exec.send(fast, vec![7; 1024], false).expect("fast send");
        exec.send(s1, vec![1; 56 << 20], false).expect("s1 send");
        exec.send(s2, vec![2; 48 << 20], false).expect("s2 send");
        exec.send(s3, vec![3; 40 << 20], false).expect("s3 send");

        assert!(exec.conns.contains(fast.0), "fast client must stay open");
        assert!(!exec.conns.contains(s1.0), "largest slow client must be closed on global cap overrun");
        assert!(total_client_bytes(&exec) <= cap, "client buffers {} exceed global cap {}", total_client_bytes(&exec), cap);
        assert!(matches!(exec.next_input(), Some(Input::Closed { conn }) if conn == s1), "s1 close must be delivered");
        assert!(exec.next_input().is_none());

        // `put_off` bytes on paused clients also count toward the global cap.
        let (fd4, _c4) = socket_pair();
        let s4 = exec.add_conn(fd4, true).expect("s4");
        exec.send(s4, vec![4; 39 << 20], false).expect("s4 send");
        assert!(exec.conns.contains(s2.0), "still under global cap before put_off");
        exec.awake_at = 10;
        exec.queue_received(s3, vec![5; 4 << 20]);
        let ev = exec.next_input();
        assert!(matches!(ev, Some(Input::Closed { conn }) if conn == s2), "put_off overflow must close largest slow client s2: {ev:?}");
        assert!(exec.next_input().is_none(), "paused client input must stay put off");

        assert!(exec.conns.contains(fast.0), "fast client must stay open after put_off shedding");
        assert!(!exec.conns.contains(s2.0), "next largest slow client must be closed when put_off overflows global cap");
        assert!(total_client_bytes(&exec) <= cap, "client buffers {} exceed global cap {} after put_off", total_client_bytes(&exec), cap);

        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Filling the submission queue past `RING_ENTRIES` while `io_uring_enter`
    /// returns transient errors (`EINTR`, `EBUSY`, `EAGAIN`) must retry (and
    /// drain ready CQEs on `EBUSY`/`EAGAIN`) rather than crashing the loop,
    /// while still propagating fatal errors.
    #[test]
    fn push_retries_transient_submit_errors_and_drains_cqes_on_full_sq() {
        let (mut exec, dir) = idle_executor("push-transient", RecvRingSize { buffers: 0, buffer_bytes: 1 << 10 });
        let batch = usize::try_from(RING_ENTRIES).expect("ring entries");
        // Push 3 full SQ batches without reaping: the first 2 batches fill the
        // 2 * RING_ENTRIES CQ ring, and the 3rd fills the SQ again.
        let total = batch * 3 + 1;
        for seq in 1..=(total as u64) {
            if seq == total as u64 {
                exec.inject_enter_errors.extend([libc::EINTR, libc::EBUSY, libc::EAGAIN]);
            }
            let nop = opcode::Nop::new().build();
            // SAFETY: a nop points at nothing.
            unsafe { exec.push(nop, Op::Allocate { token: Token { tag: 1, group: 0, seq } }) }
                .expect("push must survive transient errors");
        }
        assert!(exec.inject_enter_errors.is_empty(), "all transient errors must have been hit");
        assert!(
            exec.ring.completion().len() <= batch,
            "EBUSY/EAGAIN retry must drain ready CQEs from the full CQ ring"
        );
        while exec.ops.len() > 0 {
            exec.wait().expect("wait");
            exec.reap().expect("reap");
        }
        let mut seqs: Vec<u64> = exec
            .inputs
            .drain(..)
            .filter_map(|i| match i {
                Input::Allocated { token, result: Ok(()) } => Some(token.seq),
                _ => None,
            })
            .collect();
        seqs.sort_unstable();
        assert!(seqs.iter().copied().eq(1..=(total as u64)), "every pushed op must complete once");

        // A non-transient submit error (e.g. ENOMEM) must still propagate.
        for seq in 1..=(batch as u64) {
            let nop = opcode::Nop::new().build();
            // SAFETY: a nop points at nothing.
            unsafe { exec.push(nop, Op::Allocate { token: Token { tag: 1, group: 0, seq } }) }.expect("fill sq");
        }
        exec.inject_enter_errors.push_back(libc::ENOMEM);
        let nop = opcode::Nop::new().build();
        // SAFETY: a nop points at nothing.
        let err = unsafe { exec.push(nop, Op::Allocate { token: Token { tag: 1, group: 0, seq: batch as u64 + 1 } }) }
            .expect_err("fatal submit error must propagate");
        assert_eq!(err.raw_os_error(), Some(libc::ENOMEM));

        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `Executor::wait` must treat transient `EAGAIN` from `io_uring_enter`
    /// the same as `EINTR`/`EBUSY`, while still propagating fatal errors.
    #[test]
    fn wait_ignores_transient_eagain() {
        let (mut exec, dir) = idle_executor("wait-eagain", RecvRingSize { buffers: 0, buffer_bytes: 1 << 10 });
        exec.inject_enter_errors.push_back(libc::EAGAIN);
        exec.wait().expect("wait must ignore transient EAGAIN");
        assert!(exec.inject_enter_errors.is_empty());

        exec.inject_enter_errors.push_back(libc::ENOMEM);
        let err = exec.wait().expect_err("fatal wait error must propagate");
        assert_eq!(err.raw_os_error(), Some(libc::ENOMEM));

        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
