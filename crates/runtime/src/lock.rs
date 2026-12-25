//! The data folder lock: one engine process per data folder.
//!
//! At start the engine takes an exclusive `flock` on the file `LOCK` in its
//! data folder and writes its PID there. A second process given the same
//! folder finds the lock held and refuses to start, naming the PID in the
//! file. The kernel drops the lock when the process exits, however it
//! exits, so a stale lock never needs handling: a `LOCK` file left behind
//! is simply locked again.

// `flock(2)` on the lock file's descriptor.
#![allow(unsafe_code)]

use plinth_core::control::ENGINE_LOCK;
use std::fs::File;
use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::path::Path;
use std::time::Duration;

/// How often the lock is tried, and the pause in between: the helper of a new
/// data folder looks at it for a moment (`plinth_helper::disk`).
const TRIES: u32 = 10;
const PAUSE: Duration = Duration::from_millis(20);

/// The held lock: kept open for the life of the process.
pub(crate) struct DirLock {
    _file: File,
}

/// Lock data folder `dir` for this process, or say which process holds it.
pub(crate) fn lock_data_dir(dir: &Path) -> Result<DirLock, String> {
    let path = dir.join(ENGINE_LOCK);
    let mut file = std::fs::OpenOptions::new().read(true).write(true).create(true).truncate(false).open(&path).map_err(|e| format!("opening {}: {}", path.display(), e))?;
    // SAFETY: plain syscall on a descriptor this function owns.
    let lock = || unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0;
    let taken = lock()
        || (1..TRIES).any(|_| {
            std::thread::sleep(PAUSE);
            lock()
        });
    if !taken {
        let err = std::io::Error::last_os_error();
        if err.kind() != std::io::ErrorKind::WouldBlock {
            return Err(format!("locking {}: {}", path.display(), err));
        }
        let mut text = String::new();
        let holder = match file.read_to_string(&mut text) {
            Ok(_) if !text.trim().is_empty() => format!("pid {}", text.trim()),
            _ => "a process that has not written its pid yet".to_string(),
        };
        return Err(format!("data folder {} is in use by another engine ({}, in {}): refusing to start", dir.display(), holder, path.display()));
    }
    let pid = format!("{}\n", std::process::id());
    file.set_len(0).and_then(|()| file.write_all(pid.as_bytes())).map_err(|e| format!("writing {}: {}", path.display(), e))?;
    Ok(DirLock { _file: file })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A second open of the same folder, while the first holds it, is
    /// refused and names the holder's PID; once the holder is gone the
    /// folder locks again.
    #[test]
    fn a_second_open_of_the_same_folder_is_refused() {
        let dir = std::env::temp_dir().join(format!("plinth-runtime-lock-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let first = lock_data_dir(&dir).expect("the first open locks");
        let pid = std::process::id();
        assert_eq!(std::fs::read_to_string(dir.join(ENGINE_LOCK)).expect("lock file").trim(), pid.to_string());
        let err = lock_data_dir(&dir).err().expect("a second open is refused");
        assert!(err.contains(&format!("pid {pid}")), "names the holder: {err}");
        drop(first);
        let again = lock_data_dir(&dir).expect("free again once the holder is gone");
        // Someone looks at it while the engine starts.
        let look = std::thread::spawn(move || {
            std::thread::sleep(PAUSE);
            drop(again);
        });
        drop(lock_data_dir(&dir).expect("a moment later"));
        look.join().expect("looked");
        std::fs::remove_dir_all(&dir).expect("cleanup");
    }
}
