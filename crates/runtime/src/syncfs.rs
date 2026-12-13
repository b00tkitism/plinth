//! The engine's syncfs thread.
//!
//! Periodic mode makes every log write durable with one `syncfs` of the
//! data directory's filesystem per sync period, instead of one fdatasync
//! per log file. io_uring has no syncfs opcode, and the loop must never
//! block, so one thread per engine makes the call:
//!
//! - the loop asks with a `write(2)` of 1 to the `request` eventfd (an
//!   eventfd write does not block);
//! - the thread, blocked reading `request`, calls `syncfs`, stores its
//!   errno and writes 1 to the `done` eventfd;
//! - the loop has an io_uring read of `done` in flight (`Op::Syncfs`), so
//!   the answer arrives as an ordinary completion, timed by the loop
//!   stats as "syncfs".
//!
//! Nothing is allocated per call: the read lands in `answer`, boxed once
//! so its address never moves. At most one call runs (the engine waits
//! for the answer before it asks again). Dropping the thread waits for a
//! running call to end.

// Syscalls on raw descriptors (`syncfs`, eventfd read/write).
#![allow(unsafe_code)]

use std::io;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd, RawFd};
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;

/// The call the thread makes on the directory (`syncfs` outside tests).
pub(crate) type SyncCall = Box<dyn FnMut(BorrowedFd<'_>) -> io::Result<()> + Send>;

/// `syncfs(2)` of the filesystem holding `fd`.
pub(crate) fn syncfs(fd: BorrowedFd<'_>) -> io::Result<()> {
    // SAFETY: plain syscall on a descriptor borrowed for the call.
    if unsafe { libc::syncfs(fd.as_raw_fd()) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// What the thread and the loop share.
struct Shared {
    /// The last call's errno (0: it succeeded). Stored before `done` is
    /// written, read after its read completed.
    errno: AtomicI32,
    stop: AtomicBool,
}

pub(crate) struct SyncThread {
    request: OwnedFd,
    done: OwnedFd,
    /// Where the loop's read of `done` lands (8 bytes, fixed address).
    answer: Box<u64>,
    /// A call was asked for and its answer has not been reaped.
    running: bool,
    shared: Arc<Shared>,
    thread: Option<JoinHandle<()>>,
}

fn eventfd() -> io::Result<OwnedFd> {
    // SAFETY: plain syscall; a non-negative result is a new descriptor we own.
    let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` is a fresh descriptor nobody else owns.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

/// Add 1 to an eventfd's counter.
fn signal(fd: BorrowedFd<'_>) -> io::Result<()> {
    let one: u64 = 1;
    // SAFETY: writes 8 bytes from a live u64.
    let n = unsafe { libc::write(fd.as_raw_fd(), (&one as *const u64).cast(), 8) };
    if n == 8 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Block until an eventfd's counter is non-zero, and reset it.
fn wait(fd: BorrowedFd<'_>) -> io::Result<()> {
    let mut v: u64 = 0;
    loop {
        // SAFETY: reads 8 bytes into a live u64.
        let n = unsafe { libc::read(fd.as_raw_fd(), (&mut v as *mut u64).cast(), 8) };
        if n == 8 {
            return Ok(());
        }
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted {
            return Err(e);
        }
    }
}

impl SyncThread {
    /// Start the thread; `dir` is the data directory (its own descriptor:
    /// a writeback error is reported once to each open file of the
    /// filesystem, so a long-lived one sees every error since it opened).
    pub(crate) fn spawn(dir: OwnedFd, mut call: SyncCall) -> io::Result<Self> {
        let request = eventfd()?;
        let done = eventfd()?;
        let shared = Arc::new(Shared { errno: AtomicI32::new(0), stop: AtomicBool::new(false) });
        let (req, fin, sh) = (request.try_clone()?, done.try_clone()?, shared.clone());
        let thread = std::thread::Builder::new().name("syncfs".into()).spawn(move || loop {
            if wait(req.as_fd()).is_err() || sh.stop.load(Ordering::Acquire) {
                return;
            }
            let errno = match call(dir.as_fd()) {
                Ok(()) => 0,
                Err(e) => e.raw_os_error().unwrap_or(libc::EIO),
            };
            sh.errno.store(errno, Ordering::Release);
            if signal(fin.as_fd()).is_err() {
                return;
            }
        })?;
        Ok(Self { request, done, answer: Box::new(0), running: false, shared, thread: Some(thread) })
    }

    pub(crate) fn running(&self) -> bool {
        self.running
    }

    /// The descriptor and buffer the loop's read of the answer uses.
    pub(crate) fn answer_target(&mut self) -> (RawFd, *mut u8) {
        (self.done.as_raw_fd(), (&mut *self.answer as *mut u64).cast())
    }

    /// Ask for one call; its answer completes the read of `done`.
    pub(crate) fn ask(&mut self) -> io::Result<()> {
        signal(self.request.as_fd())?;
        self.running = true;
        Ok(())
    }

    /// The read of `done` completed with `res`: the call's result.
    pub(crate) fn answered(&mut self, res: i32) -> Result<(), i32> {
        self.running = false;
        if res < 0 {
            return Err(-res);
        }
        match self.shared.errno.load(Ordering::Acquire) {
            0 => Ok(()),
            e => Err(e),
        }
    }
}

impl Drop for SyncThread {
    /// Stop the thread, after a running call ends.
    fn drop(&mut self) {
        self.shared.stop.store(true, Ordering::Release);
        let _ = signal(self.request.as_fd());
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    fn dir() -> OwnedFd {
        std::fs::File::open(std::env::temp_dir()).expect("dir").into()
    }

    #[test]
    fn the_real_syncfs_succeeds_on_a_directory() {
        syncfs(dir().as_fd()).expect("syncfs");
    }

    /// One request, one call, one answer with the call's errno.
    #[test]
    fn a_call_answers_through_the_done_eventfd() {
        let (tx, rx) = mpsc::channel();
        let call: SyncCall = Box::new(move |_| {
            tx.send(()).ok();
            Err(io::Error::from_raw_os_error(libc::EIO))
        });
        let mut t = SyncThread::spawn(dir(), call).expect("spawn");
        t.ask().expect("ask");
        assert!(t.running());
        rx.recv_timeout(Duration::from_secs(5)).expect("called");
        wait(t.done.as_fd()).expect("answered");
        assert_eq!(t.answered(8), Err(libc::EIO));
        assert!(!t.running());
    }

    /// Dropping the thread while a call runs waits for the call to end.
    #[test]
    fn drop_waits_for_a_running_call() {
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let ended = Arc::new(AtomicBool::new(false));
        let e = ended.clone();
        let call: SyncCall = Box::new(move |_| {
            started_tx.send(()).ok();
            release_rx.recv().ok();
            e.store(true, Ordering::SeqCst);
            Ok(())
        });
        let mut t = SyncThread::spawn(dir(), call).expect("spawn");
        t.ask().expect("ask");
        started_rx.recv_timeout(Duration::from_secs(5)).expect("started");
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            release_tx.send(()).ok();
        });
        drop(t);
        assert!(ended.load(Ordering::SeqCst), "dropped before the running call ended");
        releaser.join().expect("releaser");
    }

    /// An idle thread stops at once on drop.
    #[test]
    fn drop_stops_an_idle_thread() {
        let t = SyncThread::spawn(dir(), Box::new(|_| Ok(()))).expect("spawn");
        drop(t);
    }
}
