//! The room on the engine's disk (docs/DESIGN.md, "A disk that fills up"):
//! measured once a second, told to the engine (`link`) and kept in the DC's
//! etcd for the planner.

use crate::coord::Coord;
use plinth_core::control::DiskSpace;
use std::time::Duration;
use tokio::sync::watch;

/// How often the room is measured, and an etcd write that failed is tried
/// again.
const EVERY: Duration = Duration::from_secs(1);
/// The most free space the marks ask for: 5 % of a large disk is far more
/// than what still goes on at `Stop` needs (snapshots, merges).
const LOW_MAX: u64 = 100 << 30;
const STOP_MAX: u64 = 50 << 30;

/// Free shares of the disk, in percent, below which its level is `Low` and
/// `Stop` (at most `LOW_MAX` and `STOP_MAX` bytes).
#[derive(Clone, Copy, Debug)]
pub struct Marks {
    /// Nothing new is placed on the engine.
    pub low_pct: u8,
    /// The engine gives its leaderships away; see `DiskSpace::Stop`.
    pub stop_pct: u8,
}

impl Marks {
    /// The level of a disk with `free` of `total` bytes free that was at
    /// `was`. A level is left a tenth above its mark: it does not flap.
    fn level(self, free: u64, total: u64, was: DiskSpace) -> DiskSpace {
        let below = |pct: u8, max: u64, level: DiskSpace| {
            let mark = (u128::from(total) * u128::from(pct) / 100).min(u128::from(max));
            u128::from(free) < if was >= level { mark + mark / 10 } else { mark }
        };
        if below(self.stop_pct, STOP_MAX, DiskSpace::Stop) {
            DiskSpace::Stop
        } else if below(self.low_pct, LOW_MAX, DiskSpace::Low) {
            DiskSpace::Low
        } else {
            DiskSpace::Ok
        }
    }

    /// The level of the disk under `dir` at the helper's start.
    pub fn first(self, dir: &str) -> DiskSpace {
        room(dir).map_or(DiskSpace::Ok, |(free, total)| self.level(free, total, DiskSpace::Ok))
    }
}

/// The bytes free for the engine and all it could use, on the file system
/// that holds `dir`.
fn room(dir: &str) -> std::io::Result<(u64, u64)> {
    let s = rustix::fs::statvfs(dir)?;
    let used = s.f_blocks.saturating_sub(s.f_bfree);
    Ok((s.f_bavail.saturating_mul(s.f_frsize), used.saturating_add(s.f_bavail).saturating_mul(s.f_frsize)))
}

/// Measure the disk under `dir` for as long as anyone reads `level`.
pub async fn watch(dir: String, marks: Marks, level: watch::Sender<DiskSpace>) {
    // The last level logged: one that is not `Ok` at the start is, too.
    let mut said = DiskSpace::Ok;
    while !level.is_closed() {
        let at = dir.clone();
        match tokio::task::spawn_blocking(move || room(&at)).await {
            Ok(Ok((free, total))) => {
                let was = *level.borrow();
                let now = marks.level(free, total, was);
                let mib = free >> 20;
                if now > said {
                    eprintln!("plinth-helper: ALARM: the disk of {dir} is filling up: {mib} MiB free, level {now:?}");
                } else if now < said {
                    eprintln!("plinth-helper: the disk of {dir} has room again: {mib} MiB free, level {now:?}");
                }
                said = now;
                if now != was {
                    level.send_replace(now);
                }
            }
            // The last level stands: an unreadable disk is not a full one.
            Ok(Err(e)) => eprintln!("plinth-helper: room on the disk of {dir}: {e}"),
            Err(_) => return,
        }
        tokio::time::sleep(EVERY).await;
    }
}

/// Keep `key` at this engine's level: no key while there is room.
pub async fn publish<K: Coord>(etcd: K, key: String, mut level: watch::Receiver<DiskSpace>) {
    loop {
        let now = *level.borrow_and_update();
        let done = match now {
            DiskSpace::Ok => etcd.delete(&key).await,
            DiskSpace::Low => etcd.put(&key, plinth_directory::view::SPACE_LOW).await,
            DiskSpace::Stop => etcd.put(&key, plinth_directory::view::SPACE_STOP).await,
        };
        match done {
            Ok(()) => {
                if level.changed().await.is_err() {
                    return;
                }
            }
            Err(e) => {
                eprintln!("plinth-helper: the disk's level: {e}");
                tokio::time::sleep(EVERY).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coord::MemCoord;

    const MARKS: Marks = Marks { low_pct: 10, stop_pct: 5 };

    /// The levels of a disk of `total` bytes as its free space goes
    /// through `free`.
    fn levels(total: u64, free: &[u64]) -> Vec<DiskSpace> {
        let mut at = DiskSpace::Ok;
        free.iter()
            .map(|f| {
                at = MARKS.level(*f, total, at);
                at
            })
            .collect()
    }

    #[test]
    fn a_level_is_entered_below_its_mark_and_left_a_tenth_above_it() {
        use DiskSpace::{Low, Ok, Stop};
        assert_eq!(levels(1_000, &[500, 100, 99, 100, 109, 110, 100]), vec![Ok, Ok, Low, Low, Low, Ok, Ok]);
        assert_eq!(levels(1_000, &[50, 49, 50, 54, 55, 109, 110]), vec![Low, Stop, Stop, Stop, Low, Low, Ok]);
        assert_eq!(levels(1_000, &[0, 1_000]), vec![Stop, Ok], "straight up and down");
    }

    #[test]
    fn a_large_disk_is_low_by_bytes_not_by_its_share() {
        use DiskSpace::{Low, Ok, Stop};
        let gib = |n: u64| n << 30;
        assert_eq!(levels(gib(30_000), &[gib(101), gib(99), gib(109), gib(51), gib(49), gib(54), gib(56), gib(111)]), vec![Ok, Low, Low, Low, Stop, Stop, Low, Ok]);
    }

    #[test]
    fn a_disk_without_blocks_or_marks_at_zero_never_stop_anything() {
        assert_eq!(MARKS.level(0, 0, DiskSpace::Ok), DiskSpace::Ok);
        let off = Marks { low_pct: 0, stop_pct: 0 };
        assert_eq!(off.level(0, 1_000, DiskSpace::Ok), DiskSpace::Ok);
    }

    #[test]
    fn the_room_of_a_directory_is_read() {
        let (free, total) = room("/").unwrap();
        assert!(total > 0 && free <= total);
        assert!(room("/no/such/directory").is_err());
    }

    /// Wait until `key` reads `want`.
    async fn reads(etcd: &MemCoord, key: &str, want: Option<&str>) {
        for _ in 0..500 {
            if etcd.get(key).await.unwrap().as_deref() == want {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("{key} never read {want:?}");
    }

    #[tokio::test]
    async fn the_record_follows_the_level() {
        let etcd = std::sync::Arc::new(MemCoord::new());
        // Left by the engine's life before.
        etcd.put("/t/space/1", "stop").await.unwrap();
        let (tx, rx) = watch::channel(DiskSpace::Ok);
        tokio::spawn(publish(etcd.clone(), "/t/space/1".into(), rx));
        reads(&etcd, "/t/space/1", None).await;
        tx.send_replace(DiskSpace::Low);
        reads(&etcd, "/t/space/1", Some("low")).await;
        tx.send_replace(DiskSpace::Stop);
        reads(&etcd, "/t/space/1", Some("stop")).await;
        tx.send_replace(DiskSpace::Ok);
        reads(&etcd, "/t/space/1", None).await;
    }

    #[tokio::test]
    async fn the_disk_is_measured_and_a_full_one_is_told() {
        let (tx, mut rx) = watch::channel(DiskSpace::Ok);
        // Never `Stop` at 0, and `Low` unless 200 % (or `LOW_MAX`) are free.
        let marks = Marks { low_pct: 200, stop_pct: 0 };
        let dir = std::env::temp_dir().to_string_lossy().into_owned();
        if marks.first(&dir) == DiskSpace::Ok {
            return;
        }
        tokio::spawn(watch(dir, marks, tx));
        tokio::time::timeout(Duration::from_secs(5), rx.changed()).await.unwrap().unwrap();
        assert_eq!(*rx.borrow(), DiskSpace::Low);
    }
}
