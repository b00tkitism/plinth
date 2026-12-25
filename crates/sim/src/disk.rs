//! A simulated disk for one node.
//!
//! Model (strict on purpose, so the engine must do what a real disk needs):
//! - File data written but not yet synced (`Sync`) may be lost on a power loss.
//!   A power loss keeps a random prefix of the unsynced writes, in order, and may
//!   tear the last kept write (only a prefix of its bytes survives).
//! - `SyncFs` (periodic mode's syncfs) makes every write that completed
//!   before it was issued durable, in every file, when it completes; a
//!   power loss before then may lose them. Writes completing while it runs
//!   are not covered. It makes no name durable.
//! - Creating, renaming and removing files is durable only after `SyncDir`.
//!   Namespace changes form one ordered journal: `SyncDir(d)` makes every
//!   change up to the last one touching `d` durable; a power loss keeps a
//!   random prefix of the rest. The helper's own installs and removals
//!   (`put_durable`, `remove_durable`) are durable at once but make no
//!   engine change durable (they used to drain the journal and
//!   hid a missing `SyncDir`).
//! - The world applies an engine operation's effect when it completes, not
//!   when it is submitted, so operations in flight together land in any
//!   order (as io_uring may run them). File operations act on the inode the
//!   file id named at submission (`inode_of`): the kernel keeps an open file
//!   alive for an operation in flight even if the id is closed meanwhile.
//! - Two kinds of crash: a process crash (`process_crash`) closes the files
//!   and keeps everything written (it is in the page cache, still unsynced);
//!   a power loss (`power_loss`) loses what was not synced.

use plinth_core::io::{FileId, IoError};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::{BTreeMap, BTreeSet};

/// errno for a bad file descriptor.
const EBADF: i32 = 9;
/// `EOPNOTSUPP`, what `fallocate` returns where it is not supported.
pub(crate) const EOPNOTSUPP: i32 = 95;
/// errno for a failed read.
const EIO: i32 = 5;
/// errno for an invalid argument (bad path).
const EINVAL: i32 = 22;
const ENOTEMPTY: i32 = 39;

#[derive(Clone, Debug, Default)]
struct Inode {
    /// What reads see.
    data: Vec<u8>,
    /// What survives a crash for sure.
    durable: Vec<u8>,
    /// Writes since the last sync, in order: (disk write number, offset,
    /// bytes).
    unsynced: Vec<(u64, u64, Vec<u8>)>,
    /// The block the disk cannot read, and so cannot write a part of
    /// either: only a write of all of it makes it good again.
    unreadable: std::ops::Range<u64>,
}

/// A disk block, and the smaller sector a lost write leaves as zeros.
const BLOCK: usize = 4096;
const SECTOR: usize = 512;

#[derive(Clone, Debug, PartialEq, Eq)]
enum NsOp {
    Create { path: String, inode: u64 },
    Remove { path: String },
    /// Its files are gone already.
    RemoveDir { path: String },
    Rename { from: String, to: String },
}

impl NsOp {
    fn touches(&self, dir: &str) -> bool {
        match self {
            NsOp::Create { path, .. } | NsOp::Remove { path } | NsOp::RemoveDir { path } => parent(path) == dir,
            NsOp::Rename { from, to } => parent(from) == dir || parent(to) == dir,
        }
    }

    fn apply(&self, names: &mut BTreeMap<String, u64>) {
        match self {
            NsOp::Create { path, inode } => {
                names.insert(path.clone(), *inode);
            }
            NsOp::Remove { path } => {
                names.remove(path);
            }
            NsOp::RemoveDir { .. } => {}
            NsOp::Rename { from, to } => {
                rename(names, from, to);
            }
        }
    }
}

/// Rename a file, or a directory with every file in it; false if there is
/// neither.
fn rename(names: &mut BTreeMap<String, u64>, from: &str, to: &str) -> bool {
    if let Some(i) = names.remove(from) {
        names.insert(to.to_string(), i);
        return true;
    }
    let dir = format!("{from}/");
    let below: Vec<String> = names.range(dir.clone()..).map(|(p, _)| p.clone()).take_while(|p| p.starts_with(&dir)).collect();
    for path in &below {
        if let Some(i) = names.remove(path) {
            names.insert(format!("{to}/{}", &path[dir.len()..]), i);
        }
    }
    !below.is_empty()
}

/// The directory part of a relative path ("" for top-level files).
fn parent(path: &str) -> &str {
    path.rsplit_once('/').map(|(d, _)| d).unwrap_or("")
}

fn valid_path(path: &str) -> bool {
    !path.is_empty() && !path.starts_with('/') && path.split('/').all(|c| !c.is_empty() && c != "." && c != "..")
}

/// One node's disk.
#[derive(Clone, Debug, Default)]
pub struct SimDisk {
    names: BTreeMap<String, u64>,
    /// Names as of the last journal entry folded in.
    durable_names: BTreeMap<String, u64>,
    /// Namespace changes not folded into `durable_names` yet, in order,
    /// each with "durable" (it survives a power loss for sure).
    journal: Vec<(NsOp, bool)>,
    inodes: BTreeMap<u64, Inode>,
    open: BTreeMap<u64, u64>,
    next_inode: u64,
    next_file: u64,
    /// Open file ids of block files (`runs/.../*.blk`), to count reads.
    open_blocks: BTreeSet<u64>,
    /// The path each open file id was opened by (crash points name a
    /// write or sync by it).
    open_paths: BTreeMap<u64, String>,
    /// When set, writes fail with `NoSpace` (fault injection).
    pub full: bool,
    /// Writes made so far: each unsynced write's number (`syncfs_mark`).
    writes: u64,
}

impl SimDisk {
    /// An empty disk.
    pub fn new() -> Self {
        Self::default()
    }

    /// Open (and maybe create) a file; returns its id and length.
    pub fn open(&mut self, path: &str, create: bool) -> Result<(FileId, u64), IoError> {
        if !valid_path(path) {
            return Err(IoError::Os(EINVAL));
        }
        let inode = match self.names.get(path) {
            Some(i) => *i,
            None if create => {
                self.next_inode += 1;
                let i = self.next_inode;
                self.inodes.insert(i, Inode::default());
                self.names.insert(path.to_string(), i);
                self.journal.push((NsOp::Create { path: path.to_string(), inode: i }, false));
                i
            }
            None => return Err(IoError::NotFound),
        };
        self.next_file += 1;
        self.open.insert(self.next_file, inode);
        self.open_paths.insert(self.next_file, path.to_string());
        if plinth_core::cold::FileId::parse(path).is_some() {
            self.open_blocks.insert(self.next_file);
        }
        let len = self.inodes.get(&inode).map(|n| n.data.len() as u64).unwrap_or(0);
        Ok((FileId(self.next_file), len))
    }

    /// The inode an open file id names (what an operation submitted now
    /// acts on, even if the id is closed before it completes).
    pub fn inode_of(&self, file: FileId) -> Result<u64, IoError> {
        self.open.get(&file.0).copied().ok_or(IoError::Os(EBADF))
    }

    fn node_mut(&mut self, inode: u64) -> Result<&mut Inode, IoError> {
        self.inodes.get_mut(&inode).ok_or(IoError::Os(EBADF))
    }

    /// Write at an offset (zero-filling any gap).
    pub fn write(&mut self, file: FileId, offset: u64, data: &[u8]) -> Result<(), IoError> {
        if self.full {
            return Err(IoError::NoSpace);
        }
        let inode = self.inode_of(file)?;
        self.write_inode(inode, offset, data)
    }

    /// `write` on an inode resolved earlier (`inode_of`).
    pub fn write_inode(&mut self, inode: u64, offset: u64, data: &[u8]) -> Result<(), IoError> {
        if self.full {
            return Err(IoError::NoSpace);
        }
        self.writes += 1;
        let n = self.writes;
        let node = self.node_mut(inode)?;
        let end = offset.saturating_add(data.len() as u64);
        if offset < node.unreadable.end && node.unreadable.start < end {
            if node.unreadable.start < offset || end < node.unreadable.end {
                return Err(IoError::Os(EIO));
            }
            node.unreadable = 0..0;
        }
        write_at(&mut node.data, offset, data);
        node.unsynced.push((n, offset, data.to_vec()));
        Ok(())
    }

    /// Reserve space for `[0, len)` (`fallocate` with `KEEP_SIZE`): only a
    /// hint, so it never changes size or contents. Fails like the real call
    /// on a closed file (`EBADF`) or a full disk (`ENOSPC`).
    pub fn allocate(&mut self, file: FileId, _len: u64) -> Result<(), IoError> {
        let inode = self.inode_of(file)?;
        self.allocate_inode(inode)
    }

    /// `allocate` on an inode resolved earlier.
    pub fn allocate_inode(&mut self, inode: u64) -> Result<(), IoError> {
        self.node_mut(inode)?;
        if self.full {
            return Err(IoError::NoSpace);
        }
        Ok(())
    }

    /// Make the file's data durable.
    pub fn sync(&mut self, file: FileId) -> Result<(), IoError> {
        let inode = self.inode_of(file)?;
        self.sync_inode(inode)
    }

    /// `sync` on an inode resolved earlier: what was written to it by now
    /// becomes durable (a write still in flight is not covered).
    pub fn sync_inode(&mut self, inode: u64) -> Result<(), IoError> {
        let node = self.node_mut(inode)?;
        node.durable = node.data.clone();
        node.unsynced.clear();
        Ok(())
    }

    /// Issue a syncfs: the mark of the writes completed by now, which
    /// `syncfs` makes durable.
    pub fn syncfs_mark(&self) -> u64 {
        self.writes
    }

    /// A syncfs issued at `mark` completes: every write up to it, in any
    /// file, becomes durable (a file synced meanwhile has none left).
    pub fn syncfs(&mut self, mark: u64) {
        for node in self.inodes.values_mut() {
            let covered = node.unsynced.iter().take_while(|(n, _, _)| *n <= mark).count();
            for (_, offset, bytes) in node.unsynced.drain(..covered) {
                write_at(&mut node.durable, offset, &bytes);
            }
        }
    }

    /// Read up to `len` bytes at `offset` (fewer at end of file).
    pub fn read(&mut self, file: FileId, offset: u64, len: u32) -> Result<Vec<u8>, IoError> {
        let inode = self.inode_of(file)?;
        self.read_inode(inode, offset, len)
    }

    /// `read` on an inode resolved earlier.
    pub fn read_inode(&self, inode: u64, offset: u64, len: u32) -> Result<Vec<u8>, IoError> {
        let node = self.inodes.get(&inode).ok_or(IoError::Os(EBADF))?;
        if offset < node.unreadable.end && node.unreadable.start < offset.saturating_add(u64::from(len)) {
            return Err(IoError::Os(EIO));
        }
        let start = usize::try_from(offset).unwrap_or(usize::MAX).min(node.data.len());
        let end = start.saturating_add(len as usize).min(node.data.len());
        Ok(node.data[start..end].to_vec())
    }

    /// Close a file id.
    pub fn close(&mut self, file: FileId) {
        self.open.remove(&file.0);
        self.open_paths.remove(&file.0);
        self.open_blocks.remove(&file.0);
    }

    /// The path open file id `file` was opened by.
    pub fn path_of(&self, file: FileId) -> Option<String> {
        self.open_paths.get(&file.0).cloned()
    }

    /// True if `file` is an open block file.
    pub fn is_block(&self, file: FileId) -> bool {
        self.open_blocks.contains(&file.0)
    }

    /// Names directly inside `dir` ("" = top), files and subdirectories, sorted.
    pub fn list(&self, dir: &str) -> Result<Vec<String>, IoError> {
        if !dir.is_empty() && !valid_path(dir) {
            return Err(IoError::Os(EINVAL));
        }
        let prefix = if dir.is_empty() { String::new() } else { format!("{dir}/") };
        let mut out = BTreeSet::new();
        for path in self.names.keys().filter(|p| p.starts_with(&prefix)) {
            if let Some(first) = path[prefix.len()..].split('/').next() {
                out.insert(first.to_string());
            }
        }
        Ok(out.into_iter().collect())
    }

    /// Remove a file.
    pub fn remove(&mut self, path: &str) -> Result<(), IoError> {
        if self.names.remove(path).is_none() {
            return Err(IoError::NotFound);
        }
        self.journal.push((NsOp::Remove { path: path.to_string() }, false));
        Ok(())
    }

    /// Remove an empty directory (here one with no file under it).
    pub fn remove_dir(&mut self, path: &str) -> Result<(), IoError> {
        let prefix = format!("{path}/");
        if self.names.range(prefix.clone()..).next().is_some_and(|(p, _)| p.starts_with(&prefix)) {
            return Err(IoError::Os(ENOTEMPTY));
        }
        self.journal.push((NsOp::RemoveDir { path: path.to_string() }, false));
        Ok(())
    }

    /// Rename a file, replacing any file at `to`, or a directory with all
    /// that is in it.
    pub fn rename(&mut self, from: &str, to: &str) -> Result<(), IoError> {
        if !valid_path(to) {
            return Err(IoError::Os(EINVAL));
        }
        if !rename(&mut self.names, from, to) {
            return Err(IoError::NotFound);
        }
        self.journal.push((NsOp::Rename { from: from.to_string(), to: to.to_string() }, false));
        Ok(())
    }

    /// Make namespace changes in `dir` (and every earlier change) durable.
    pub fn sync_dir(&mut self, dir: &str) -> Result<(), IoError> {
        if let Some(last) = self.journal.iter().rposition(|(op, _)| op.touches(dir)) {
            for entry in &mut self.journal[..=last] {
                entry.1 = true;
            }
        }
        self.fold();
        Ok(())
    }

    /// Fold the journal's leading durable entries into `durable_names`.
    fn fold(&mut self) {
        let n = self.journal.iter().take_while(|(_, durable)| *durable).count();
        for (op, _) in self.journal.drain(..n) {
            op.apply(&mut self.durable_names);
        }
    }

    /// Every file's path, in path order.
    pub fn paths(&self) -> impl Iterator<Item = &str> {
        self.names.keys().map(String::as_str)
    }

    /// Current content of a file by path (the fake helper reads uploads).
    pub fn read_path(&self, path: &str) -> Option<Vec<u8>> {
        let i = self.names.get(path)?;
        self.inodes.get(i).map(|n| n.data.clone())
    }

    /// `read_path` as a reader sees it: an error if a block of the file
    /// cannot be read. `None` if there is no such file.
    pub fn read_whole(&self, path: &str) -> Option<Result<Vec<u8>, IoError>> {
        let node = self.names.get(path).and_then(|i| self.inodes.get(i))?;
        Some(if node.unreadable.is_empty() { Ok(node.data.clone()) } else { Err(IoError::Os(EIO)) })
    }

    /// Whether a power loss now would leave the file at `path` as it is: its
    /// name and all that was written to it are durable.
    pub fn is_durable(&self, path: &str) -> bool {
        let Some(inode) = self.names.get(path) else { return false };
        let mut names = self.durable_names.clone();
        self.journal.iter().filter(|(_, durable)| *durable).for_each(|(op, _)| op.apply(&mut names));
        let pending = self.journal.iter().any(|(op, durable)| !durable && op.touches(parent(path)));
        !pending && names.get(path) == Some(inode) && self.inodes.get(inode).is_some_and(|n| n.unsynced.is_empty())
    }

    /// Write a whole file durably, name included (the fake helper's
    /// downloads: the real helper writes, fsyncs and renames). Only this
    /// name becomes durable: the engine's pending changes stay pending (the
    /// helper's own fsyncs are its business), and an older pending change
    /// of the same name never undoes it at a power loss (it is replayed
    /// first).
    pub fn put_durable(&mut self, path: &str, bytes: Vec<u8>) {
        if !valid_path(path) {
            return;
        }
        self.next_inode += 1;
        let i = self.next_inode;
        self.inodes.insert(i, Inode { data: bytes.clone(), durable: bytes, ..Inode::default() });
        self.names.insert(path.to_string(), i);
        self.journal.push((NsOp::Create { path: path.to_string(), inode: i }, true));
        self.fold();
    }

    /// Remove a file durably (the fake helper's removals: the real helper
    /// unlinks and fsyncs the directory). As `put_durable`, it makes no
    /// other pending change durable. False if there was no such file.
    pub fn remove_durable(&mut self, path: &str) -> bool {
        if self.names.remove(path).is_none() {
            return false;
        }
        self.journal.push((NsOp::Remove { path: path.to_string() }, true));
        self.fold();
        true
    }

    /// Damage the log file at `path` in one place, as disks do: a changed
    /// bit, a sector of zeros, or a block that cannot be read (never the
    /// first: something of the file stays readable). Not what nobody can
    /// tell from a last write cut short: its zeros, its length, or anything
    /// in it if one of its sectors is all zeros. What was done, or `None` if
    /// that is all there is.
    pub fn damage<R: Rng>(&mut self, path: &str, rng: &mut R) -> Option<String> {
        let node = self.names.get(path).and_then(|i| self.inodes.get_mut(i))?;
        let at = rng.gen_range(0..=node.data.iter().rposition(|b| *b != 0)?);
        let last = last_record(&node.data);
        // Up to where the zeros behind the data start, or its length says.
        let length = node.data.get(last..last + 4).map_or(0, |b| u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize);
        let end = node.data.len().min(last + 9 + length);
        let zeros = (last / SECTOR..end.div_ceil(SECTOR)).any(|s| node.data[last.max(s * SECTOR)..end.min((s + 1) * SECTOR)].iter().all(|b| *b == 0));
        let copies = [&mut node.data, &mut node.durable];
        match rng.gen_range(0..3) {
            0 if (at / SECTOR + 1) * SECTOR <= last => {
                let sector = at / SECTOR * SECTOR;
                copies.into_iter().for_each(|c| c.iter_mut().skip(sector).take(SECTOR).for_each(|b| *b = 0));
                Some(format!("zeros at {sector}"))
            }
            1 if at >= BLOCK => {
                let block = (at / BLOCK * BLOCK) as u64;
                node.unreadable = block..block + BLOCK as u64;
                Some(format!("cannot be read at {block}"))
            }
            _ if (last..last + 4).contains(&at) || (zeros && at >= last) => None,
            _ => {
                let bit = 1 << rng.gen_range(0..8);
                copies.into_iter().filter_map(|c| c.get_mut(at)).for_each(|b| *b ^= bit);
                Some(format!("a bit changed at {at}"))
            }
        }
    }

    /// Damage the file at `path`, which has its own checks, anywhere. What
    /// was done, or `None` if nothing (an empty file, zeros over zeros).
    pub fn damage_checked<R: Rng>(&mut self, path: &str, rng: &mut R) -> Option<String> {
        let node = self.names.get(path).and_then(|i| self.inodes.get_mut(i))?;
        let at = rng.gen_range(0..node.data.len().max(1));
        let size = if rng.gen_bool(0.5) { SECTOR } else { BLOCK };
        let range = at / size * size..(at / size * size + size).min(node.data.len());
        match rng.gen_range(0..3) {
            0 if node.data.get(range.clone())?.iter().any(|b| *b != 0) => {
                [&mut node.data, &mut node.durable].into_iter().filter_map(|c| c.get_mut(range.clone())).for_each(|b| b.fill(0));
                Some(format!("zeros at {}", range.start))
            }
            1 => {
                let block = (at / BLOCK * BLOCK) as u64;
                node.unreadable = block..block + BLOCK as u64;
                Some(format!("cannot be read at {block}"))
            }
            _ => {
                let bit = 1 << rng.gen_range(0..8);
                node.data.get(at)?;
                [&mut node.data, &mut node.durable].into_iter().filter_map(|c| c.get_mut(at)).for_each(|b| *b ^= bit);
                Some(format!("a bit changed at {at}"))
            }
        }
    }

    /// The engine process dies (killed, or exits after a fatal error): its
    /// files close; everything written stays, synced or not (the page
    /// cache keeps it), and so do pending namespace changes.
    pub fn process_crash(&mut self) {
        self.open.clear();
        self.open_blocks.clear();
        self.open_paths.clear();
        self.full = false;
    }

    /// A power loss that keeps the creation of, and every unsynced write
    /// to, the files whose path `keep` accepts, and of the rest what `rng`
    /// picks (for scripted tests: a file system that wrote some files and
    /// their names back and not others).
    #[cfg(test)]
    pub fn power_loss_keeping<R: Rng>(&mut self, keep: impl Fn(&str) -> bool, rng: &mut R) {
        for (op, durable) in &mut self.journal {
            if matches!(op, NsOp::Create { path, .. } if keep(path)) {
                *durable = true;
            }
        }
        let kept: BTreeSet<u64> = self.names.iter().filter(|(path, _)| keep(path)).map(|(_, inode)| *inode).collect();
        for (_, node) in self.inodes.iter_mut().filter(|(inode, _)| kept.contains(inode)) {
            for (_, offset, bytes) in node.unsynced.drain(..) {
                write_at(&mut node.durable, offset, &bytes);
            }
        }
        self.power_loss(rng, false);
    }

    /// Lose power. Unsynced data and namespace changes survive only in part
    /// (see the module doc); `tear` allows torn last writes. Open files close.
    pub fn power_loss<R: Rng>(&mut self, rng: &mut R, tear: bool) {
        let pending = self.journal.iter().filter(|(_, durable)| !durable).count();
        let keep_ns = rng.gen_range(0..=pending);
        let mut names = self.durable_names.clone();
        let mut kept = 0;
        for (op, durable) in &self.journal {
            // Durable entries always survive; of the others, a prefix.
            if !durable {
                if kept == keep_ns {
                    continue;
                }
                kept += 1;
            }
            op.apply(&mut names);
        }
        for node in self.inodes.values_mut() {
            let keep = rng.gen_range(0..=node.unsynced.len());
            let mut data = node.durable.clone();
            for (k, (_, offset, bytes)) in node.unsynced.iter().take(keep).enumerate() {
                let torn = tear && k + 1 == keep && rng.gen_bool(0.5);
                if torn {
                    write_some_sectors(&mut data, *offset, bytes, rng.gen_range(0..bytes.len().max(1)) as u64);
                } else {
                    write_at(&mut data, *offset, bytes);
                }
            }
            node.data = data.clone();
            node.durable = data;
            node.unsynced.clear();
        }
        self.names = names.clone();
        self.durable_names = names;
        self.journal.clear();
        self.open.clear();
        self.open_blocks.clear();
        self.open_paths.clear();
        self.full = false;
        // Drop inodes no name refers to any more.
        let live: BTreeSet<u64> = self.names.values().copied().collect();
        self.inodes.retain(|i, _| live.contains(i));
    }
}

/// A write cut short: any of its sectors is there or not.
fn write_some_sectors(buf: &mut Vec<u8>, offset: u64, data: &[u8], pick: u64) {
    let mut rng = ChaCha8Rng::seed_from_u64(pick);
    let mut at = 0;
    while at < data.len() {
        let from = offset + at as u64;
        let end = data.len().min(at + SECTOR - from as usize % SECTOR);
        if rng.gen_bool(0.5) {
            write_at(buf, from, &data[at..end]);
        }
        at = end;
    }
}

/// Where the last record of a log file starts: `[u32 length][5 bytes][payload]`.
fn last_record(log: &[u8]) -> usize {
    let (mut last, mut next) = (0, 0);
    while let Some(len) = log.get(next..next + 4).map(|b| u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize).filter(|n| *n > 0) {
        (last, next) = (next, next + 9 + len);
    }
    last
}

fn write_at(buf: &mut Vec<u8>, offset: u64, data: &[u8]) {
    let start = usize::try_from(offset).unwrap_or(usize::MAX);
    let end = start.saturating_add(data.len());
    if buf.len() < end {
        buf.resize(end, 0);
    }
    buf[start..end].copy_from_slice(data);
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::SeedableRng;
    use rand_chacha::ChaCha8Rng;

    fn rng() -> ChaCha8Rng {
        ChaCha8Rng::seed_from_u64(1)
    }

    /// A changed bit in a last record with a sector of zeros looks like a
    /// write cut short (sim seed 103410279).
    #[test]
    fn a_last_record_with_a_sector_of_zeros_is_not_damaged() {
        let record = |payload: &[u8]| [&(payload.len() as u32).to_le_bytes()[..], &[7; 5], payload].concat();
        let hit = |last: &[u8]| {
            let log = [record(&[1; 600]), record(last)].concat();
            let mut rng = rng();
            let mut at_last = |_| {
                let mut d = SimDisk::new();
                d.put_durable("log/1/1.log", log.clone());
                let done = d.damage("log/1/1.log", &mut rng);
                let now = d.read_whole("log/1/1.log").unwrap().unwrap_or_default();
                done.is_some() && now.get(..609) == log.get(..609) && now != log
            };
            (0..400).map(&mut at_last).filter(|hit| *hit).count()
        };
        let mut payload = [1; 1_000];
        assert!(hit(&payload) > 0);
        // The file's bytes 1,024 to 1,536: the payload starts at 618.
        payload[1_024 - 618..1_536 - 618].fill(0);
        assert_eq!(hit(&payload), 0);
    }

    #[test]
    fn open_write_read_sync() {
        let mut d = SimDisk::new();
        assert_eq!(d.open("a/b", false), Err(IoError::NotFound));
        let (f, len) = d.open("a/b", true).unwrap();
        assert_eq!(len, 0);
        d.write(f, 0, b"hello").unwrap();
        d.write(f, 7, b"x").unwrap();
        assert_eq!(d.read(f, 0, 100).unwrap(), b"hello\0\0x");
        assert_eq!(d.read(f, 100, 4).unwrap(), b"");
        d.sync(f).unwrap();
        let (g, len) = d.open("a/b", false).unwrap();
        assert_eq!(len, 8);
        d.close(g);
        assert_eq!(d.read(g, 0, 1), Err(IoError::Os(EBADF)));
    }

    #[test]
    fn allocate_changes_nothing_and_fails_like_fallocate() {
        let mut d = SimDisk::new();
        let (f, _) = d.open("log/a", true).unwrap();
        d.write(f, 0, b"abc").unwrap();
        assert_eq!(d.allocate(f, 1 << 20), Ok(()));
        assert_eq!(d.read(f, 0, 100).unwrap(), b"abc", "size and contents unchanged");
        d.full = true;
        assert_eq!(d.allocate(f, 1 << 20), Err(IoError::NoSpace));
        d.full = false;
        d.close(f);
        assert_eq!(d.allocate(f, 1), Err(IoError::Os(EBADF)), "closed file");
        assert_eq!(d.allocate(FileId(999), 1), Err(IoError::Os(EBADF)), "unknown file");
        let (g, len) = d.open("log/a", false).unwrap();
        assert_eq!(len, 3);
        d.close(g);
    }

    #[test]
    fn reads_of_block_files_are_told_apart() {
        let mut d = SimDisk::new();
        let blk = plinth_core::cold::FileId { group: plinth_core::GroupId(1), gen: plinth_core::LogIndex(2), crc: 3, len: 4 }.key();
        let (b, _) = d.open(&blk, true).unwrap();
        let (w, _) = d.open("warm/1/00000000000000000001.seg", true).unwrap();
        assert!(d.is_block(b) && !d.is_block(w));
        d.close(b);
        assert!(!d.is_block(b), "closed");
        let (b, _) = d.open(&blk, false).unwrap();
        d.power_loss(&mut rng(), false);
        assert!(!d.is_block(b), "a crash closes every file");
    }

    #[test]
    fn bad_paths_are_refused() {
        let mut d = SimDisk::new();
        for p in ["", "/abs", "a/../b", "a//b", "./a"] {
            assert_eq!(d.open(p, true), Err(IoError::Os(EINVAL)), "{p}");
        }
        assert_eq!(d.list("../x"), Err(IoError::Os(EINVAL)));
    }

    #[test]
    fn list_shows_files_and_subdirs() {
        let mut d = SimDisk::new();
        d.open("log/1/a.log", true).unwrap();
        d.open("log/2/b.log", true).unwrap();
        d.open("top", true).unwrap();
        assert_eq!(d.list("").unwrap(), vec!["log", "top"]);
        assert_eq!(d.list("log").unwrap(), vec!["1", "2"]);
        assert_eq!(d.list("log/1").unwrap(), vec!["a.log"]);
        assert!(d.list("none").unwrap().is_empty());
    }

    #[test]
    fn synced_data_and_names_survive_a_crash() {
        let mut d = SimDisk::new();
        let (f, _) = d.open("x/f", true).unwrap();
        d.write(f, 0, b"abc").unwrap();
        d.sync(f).unwrap();
        d.sync_dir("x").unwrap();
        d.power_loss(&mut rng(), true);
        let (f, len) = d.open("x/f", false).unwrap();
        assert_eq!(len, 3);
        assert_eq!(d.read(f, 0, 3).unwrap(), b"abc");
    }

    #[test]
    fn unsynced_creation_may_vanish_and_unsynced_data_is_a_prefix() {
        // Over many seeds both outcomes occur, and data is never invented.
        let (mut vanished, mut kept) = (0, 0);
        for seed in 0..64 {
            let mut d = SimDisk::new();
            let (f, _) = d.open("f", true).unwrap();
            d.write(f, 0, b"1234").unwrap();
            d.write(f, 4, b"5678").unwrap();
            d.power_loss(&mut ChaCha8Rng::seed_from_u64(seed), true);
            match d.open("f", false) {
                Err(IoError::NotFound) => vanished += 1,
                Ok((g, len)) => {
                    kept += 1;
                    let got = d.read(g, 0, 16).unwrap();
                    assert!(b"12345678".starts_with(&got), "{got:?}");
                    assert_eq!(got.len() as u64, len);
                }
                Err(e) => panic!("{e:?}"),
            }
        }
        assert!(vanished > 0 && kept > 0);
    }

    #[test]
    fn a_directory_is_renamed_whole_or_not_at_all() {
        let mut d = SimDisk::new();
        for path in ["log/1/a", "log/1/b", "log/10/a"] {
            let (f, _) = d.open(path, true).unwrap();
            d.write(f, 0, path.as_bytes()).unwrap();
            d.sync(f).unwrap();
        }
        d.sync_dir("log/1").unwrap();
        d.sync_dir("log/10").unwrap();
        d.rename("log/1", "log/7").unwrap();
        assert_eq!(d.rename("log/1", "log/8"), Err(IoError::NotFound));
        let at = |d: &SimDisk, path: &str| d.read_path(path).is_some();
        let (mut old, mut new) = (0, 0);
        for seed in 0..32 {
            let mut c = d.clone();
            c.power_loss(&mut ChaCha8Rng::seed_from_u64(seed), false);
            assert!(at(&c, "log/10/a"));
            assert_eq!((at(&c, "log/1/a"), at(&c, "log/7/a")), (at(&c, "log/1/b"), at(&c, "log/7/b")));
            assert_ne!(at(&c, "log/1/a"), at(&c, "log/7/a"));
            old += u32::from(at(&c, "log/1/a"));
            new += u32::from(at(&c, "log/7/a"));
        }
        assert!(old > 0 && new > 0, "{old}, {new}");
        d.sync_dir("log").unwrap();
        d.power_loss(&mut ChaCha8Rng::seed_from_u64(1), false);
        assert!(at(&d, "log/7/a") && at(&d, "log/7/b") && !at(&d, "log/1/a"));
    }

    #[test]
    fn rename_and_remove_need_sync_dir() {
        let mut d = SimDisk::new();
        let (f, _) = d.open("d/tmp", true).unwrap();
        d.write(f, 0, b"z").unwrap();
        d.sync(f).unwrap();
        d.sync_dir("d").unwrap();
        d.rename("d/tmp", "d/final").unwrap();
        assert_eq!(d.rename("d/none", "d/x"), Err(IoError::NotFound));
        d.sync_dir("d").unwrap();
        d.remove("d/final").unwrap();
        assert_eq!(d.remove("d/final"), Err(IoError::NotFound));
        // The remove was never synced: after many crashes the file is either
        // back (remove lost) or gone, never under the old name.
        let mut back = false;
        for seed in 0..32 {
            let mut c = d.clone();
            c.power_loss(&mut ChaCha8Rng::seed_from_u64(seed), false);
            assert!(c.read_path("d/tmp").is_none());
            back |= c.read_path("d/final").is_some();
        }
        assert!(back);
    }

    #[test]
    fn full_disk_refuses_writes_until_crash() {
        let mut d = SimDisk::new();
        let (f, _) = d.open("f", true).unwrap();
        d.full = true;
        assert_eq!(d.write(f, 0, b"a"), Err(IoError::NoSpace));
        d.power_loss(&mut rng(), false);
        assert!(!d.full);
    }

    /// A helper install used to drain the whole journal, so an
    /// engine create that was never `SyncDir`ed survived every power loss.
    #[test]
    fn put_durable_makes_no_engine_change_durable() {
        let mut lost = 0;
        for seed in 0..64 {
            let mut d = SimDisk::new();
            d.open("log/1/new.log", true).unwrap();
            d.put_durable("warm/1/x.seg", vec![7]);
            d.power_loss(&mut ChaCha8Rng::seed_from_u64(seed), false);
            assert_eq!(d.read_path("warm/1/x.seg"), Some(vec![7]), "the install itself is durable");
            lost += usize::from(d.read_path("log/1/new.log").is_none());
        }
        assert!(lost > 0, "an unsynced engine create must be lost sometimes");
    }

    #[test]
    fn an_older_pending_change_never_undoes_an_install() {
        for seed in 0..64 {
            let mut d = SimDisk::new();
            let (f, _) = d.open("warm/1/s.seg", true).unwrap();
            d.write(f, 0, b"engine").unwrap();
            d.rename("warm/1/s.seg", "warm/1/t.seg").unwrap();
            d.put_durable("warm/1/t.seg", b"helper".to_vec());
            d.power_loss(&mut ChaCha8Rng::seed_from_u64(seed), true);
            assert_eq!(d.read_path("warm/1/t.seg"), Some(b"helper".to_vec()), "seed {seed}");
        }
    }

    #[test]
    fn remove_durable_removes_only_its_file_for_good() {
        let (mut back, mut gone) = (0, 0);
        for seed in 0..64 {
            let mut d = SimDisk::new();
            d.put_durable("blk/a", vec![1]);
            d.open("blk/b", true).unwrap();
            assert!(d.remove_durable("blk/a"));
            assert!(!d.remove_durable("blk/a"), "already gone");
            d.power_loss(&mut ChaCha8Rng::seed_from_u64(seed), false);
            assert!(d.read_path("blk/a").is_none(), "seed {seed}: a durable remove stays");
            match d.read_path("blk/b") {
                Some(_) => back += 1,
                None => gone += 1,
            }
        }
        assert!(back > 0 && gone > 0, "the unsynced create is not made durable by the remove");
    }

    #[test]
    fn a_process_crash_keeps_unsynced_data_until_a_power_loss() {
        let (mut kept, mut lost) = (0, 0);
        for seed in 0..64 {
            let mut d = SimDisk::new();
            let (f, _) = d.open("d/f", true).unwrap();
            d.sync(f).unwrap();
            d.sync_dir("d").unwrap();
            d.write(f, 0, b"unsynced").unwrap();
            d.full = true;
            d.process_crash();
            assert!(!d.full);
            assert_eq!(d.read(f, 0, 8), Err(IoError::Os(EBADF)), "files close");
            assert_eq!(d.read_path("d/f"), Some(b"unsynced".to_vec()), "the page cache keeps it");
            d.power_loss(&mut ChaCha8Rng::seed_from_u64(seed), false);
            match d.read_path("d/f").as_deref() {
                Some(b"unsynced") => kept += 1,
                Some(b"") => lost += 1,
                other => panic!("{other:?}"),
            }
        }
        assert!(kept > 0 && lost > 0);
    }

    #[test]
    fn inode_operations_outlive_a_closed_id() {
        let mut d = SimDisk::new();
        let (f, _) = d.open("x", true).unwrap();
        d.sync_dir("").unwrap();
        let inode = d.inode_of(f).unwrap();
        d.close(f);
        assert_eq!(d.inode_of(f), Err(IoError::Os(EBADF)));
        d.write_inode(inode, 0, b"late").unwrap();
        assert_eq!(d.read_inode(inode, 0, 9).unwrap(), b"late");
        d.allocate_inode(inode).unwrap();
        d.sync_inode(inode).unwrap();
        d.power_loss(&mut rng(), true);
        assert_eq!(d.read_path("x"), Some(b"late".to_vec()), "written and synced through the inode");
    }

    #[test]
    fn a_file_is_durable_once_its_name_and_its_bytes_are() {
        let mut d = SimDisk::new();
        assert!(!d.is_durable("warm/1/a"));
        let (f, _) = d.open("warm/1/a", true).unwrap();
        d.write(f, 0, b"new").unwrap();
        d.sync(f).unwrap();
        assert!(!d.is_durable("warm/1/a"), "the name may vanish");
        d.sync_dir("warm/1").unwrap();
        assert!(d.is_durable("warm/1/a"));
        d.write(f, 0, b"new").unwrap();
        assert!(!d.is_durable("warm/1/a"), "written over and not synced");
        d.sync(f).unwrap();
        assert!(d.is_durable("warm/1/a"));
        d.put_durable("warm/1/b", b"b".to_vec());
        assert!(d.is_durable("warm/1/b"));
    }

    #[test]
    fn put_durable_survives_crash() {
        let mut d = SimDisk::new();
        d.put_durable("snap/1/x.snap", vec![1, 2]);
        d.power_loss(&mut rng(), true);
        assert_eq!(d.read_path("snap/1/x.snap"), Some(vec![1, 2]));
        d.put_durable("../bad", vec![]);
        assert!(d.read_path("../bad").is_none());
    }

    /// syncfs: the writes of every file completed before it was issued are
    /// durable once it completes; later writes are not; names are not.
    #[test]
    fn syncfs_covers_every_file_written_before_it_was_issued() {
        let mut late_lost = 0;
        for seed in 0..50 {
            let mut r = ChaCha8Rng::seed_from_u64(seed);
            let mut d = SimDisk::new();
            let (a, _) = d.open("log/1/a", true).unwrap();
            let (b, _) = d.open("log/2/b", true).unwrap();
            d.sync_dir("log/1").unwrap();
            d.sync_dir("log/2").unwrap();
            d.write(a, 0, b"aa").unwrap();
            d.write(b, 0, b"bb").unwrap();
            let mark = d.syncfs_mark();
            // Completes while the syncfs runs: not covered.
            d.write(a, 2, b"AA").unwrap();
            d.syncfs(mark);
            d.power_loss(&mut r, true);
            let got_a = d.read_path("log/1/a").unwrap();
            assert!(got_a.starts_with(b"aa"), "seed {seed}: {got_a:?}");
            late_lost += usize::from(got_a != b"aaAA");
            assert_eq!(d.read_path("log/2/b"), Some(b"bb".to_vec()), "seed {seed}");
        }
        assert!(late_lost > 0, "a write completed during the syncfs was made durable by it");
    }

    /// A file synced on its own between the syncfs's issue and its end
    /// keeps what that sync made durable; syncfs adds nothing stale.
    #[test]
    fn syncfs_after_a_file_sync_keeps_the_newer_data() {
        let mut d = SimDisk::new();
        let (a, _) = d.open("log/1/a", true).unwrap();
        d.sync_dir("log/1").unwrap();
        d.write(a, 0, b"old").unwrap();
        let mark = d.syncfs_mark();
        d.write(a, 0, b"new").unwrap();
        d.sync(a).unwrap();
        d.syncfs(mark);
        d.power_loss(&mut rng(), true);
        assert_eq!(d.read_path("log/1/a"), Some(b"new".to_vec()));
    }

    #[test]
    fn syncfs_makes_no_name_durable() {
        let mut lost = 0;
        for seed in 0..50 {
            let mut r = ChaCha8Rng::seed_from_u64(seed);
            let mut d = SimDisk::new();
            let (a, _) = d.open("log/1/a", true).unwrap();
            d.write(a, 0, b"aa").unwrap();
            let mark = d.syncfs_mark();
            d.syncfs(mark);
            d.power_loss(&mut r, false);
            if d.read_path("log/1/a").is_none() {
                lost += 1;
            }
        }
        assert!(lost > 0, "syncfs made a create durable");
    }
}
