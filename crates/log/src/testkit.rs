//! A fake disk that executes `Output`s, for tests. It keeps two views of
//! every file: what was written (the page cache) and what was synced, so a
//! test can "crash" and see only durable data.

use crate::{LogEvent, RaftLog};
use plinth_core::config::Tune;
use plinth_core::io::{FileId, Input, IoError, Output, Token};
use plinth_core::{GroupId, Mono};
use raft::eraftpb::{Entry, HardState};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

pub(crate) const GROUP: GroupId = GroupId(7);
pub(crate) const DIR: &str = "log/7";

#[derive(Default)]
pub(crate) struct FakeDisk {
    /// Current content.
    pub files: BTreeMap<String, Vec<u8>>,
    /// Content as of the last sync of each file.
    pub durable: BTreeMap<String, Vec<u8>>,
    /// Writes since the last sync of their file: (path, offset, data).
    unsynced: Vec<(String, usize, Vec<u8>)>,
    /// Files whose directory entry is durable.
    pub dir_durable: BTreeSet<String>,
    open: BTreeMap<u64, String>,
    next_file: u64,
    pub fail_writes: bool,
    pub fail_syncs: bool,
    pub fail_reads: bool,
    /// The disk cannot read the blocks these bytes of this file are in, and
    /// so cannot write a part of one either (`EIO`): only a write of whole
    /// blocks makes them good again.
    pub unreadable: Option<(String, std::ops::Range<u64>)>,
    pub fail_allocates: bool,
    /// Keep `Allocate`s unanswered (in `held`) to model a slow fallocate.
    pub hold_allocates: bool,
    pub held: Vec<Output>,
    /// (path, len) of every `Allocate`.
    pub allocates: Vec<(String, u64)>,
    /// `Allocate`s executed on a file that was already closed (a bug).
    pub allocate_on_closed: usize,
    pub list_error: Option<IoError>,
    pub writes: usize,
    pub syncs: usize,
    pub reads: usize,
    /// Timers with a future deadline.
    pub timers: Vec<(Token, Mono)>,
}

impl FakeDisk {
    /// The unreadable blocks among `len` bytes at `offset` of `path`.
    fn bad_blocks(&self, path: &str, offset: u64, len: u64) -> Option<std::ops::Range<u64>> {
        let (_, bad) = self.unreadable.as_ref().filter(|(p, bad)| p == path && !bad.is_empty())?;
        let blocks = bad.start / 4096 * 4096..bad.end.div_ceil(4096).saturating_mul(4096);
        let start = blocks.start.max(offset / 4096 * 4096);
        let end = blocks.end.min((offset + len).div_ceil(4096) * 4096);
        (start < end).then_some(start..end)
    }

    /// A disk that holds every `Allocate` unanswered (`hold`) or fails it
    /// (`fail`).
    pub fn with_allocates(hold: bool, fail: bool) -> Self {
        Self { hold_allocates: hold, fail_allocates: fail, ..Self::default() }
    }

    pub fn segment_names(&self) -> Vec<String> {
        self.files.keys().filter(|k| k.starts_with(DIR)).cloned().collect()
    }

    /// A copy of this disk after a power loss now (this one is unchanged).
    pub fn crashed_copy(&self) -> FakeDisk {
        let mut copy = FakeDisk {
            files: self.files.clone(),
            durable: self.durable.clone(),
            dir_durable: self.dir_durable.clone(),
            ..FakeDisk::default()
        };
        copy.crash();
        copy
    }

    /// Lose everything that was not synced.
    pub fn crash(&mut self) {
        let mut files = BTreeMap::new();
        for name in &self.dir_durable {
            files.insert(name.clone(), self.durable.get(name).cloned().unwrap_or_default());
        }
        self.files = files.clone();
        self.durable = files;
        self.open.clear();
        self.unsynced.clear();
    }

    /// A power loss after which all that was not synced is there, only the
    /// `lost`th write is not (the disk writes in any order). False: there
    /// are fewer such writes.
    pub fn crash_without(&mut self, lost: usize) -> bool {
        let writes = std::mem::take(&mut self.unsynced);
        let mut files: BTreeMap<String, Vec<u8>> = self.files.keys().map(|k| (k.clone(), self.durable.get(k).cloned().unwrap_or_default())).collect();
        for (_, (path, offset, data)) in writes.iter().enumerate().filter(|(i, _)| *i != lost) {
            let Some(f) = files.get_mut(path) else { continue };
            f.resize(f.len().max(offset + data.len()), 0);
            f[*offset..offset + data.len()].copy_from_slice(data);
        }
        self.dir_durable = files.keys().cloned().collect();
        self.files = files.clone();
        self.durable = files;
        self.open.clear();
        lost < writes.len()
    }

    /// A power loss after which the writes that were not synced are there
    /// in part: of each only the sectors `lands` picks, counted from its
    /// first.
    pub fn crash_torn(&mut self, lands: impl Fn(usize) -> bool) {
        let writes = std::mem::take(&mut self.unsynced);
        let mut files: BTreeMap<String, Vec<u8>> = self.files.keys().map(|k| (k.clone(), self.durable.get(k).cloned().unwrap_or_default())).collect();
        for (path, offset, data) in &writes {
            let Some(f) = files.get_mut(path) else { continue };
            f.resize(f.len().max(offset + data.len()), 0);
            for (i, b) in data.iter().enumerate().filter(|(i, _)| lands((offset + i) / 512 - offset / 512)) {
                f[offset + i] = *b;
            }
        }
        self.dir_durable = files.keys().cloned().collect();
        self.files = files.clone();
        self.durable = files;
        self.open.clear();
    }

    /// Execute one output; returns the completion, if any.
    pub fn exec(&mut self, output: Output) -> Option<Input> {
        match output {
            Output::Open { token, path, create } => {
                if !self.files.contains_key(&path) {
                    if !create {
                        return Some(Input::Opened { token, result: Err(IoError::NotFound) });
                    }
                    self.files.insert(path.clone(), Vec::new());
                }
                self.next_file += 1;
                self.open.insert(self.next_file, path.clone());
                let len = self.files.get(&path).map_or(0, |f| f.len() as u64);
                Some(Input::Opened { token, result: Ok((FileId(self.next_file), len)) })
            }
            Output::Write { token, file, offset, data } => {
                self.writes += 1;
                if self.fail_writes {
                    return Some(Input::Written { token, result: Err(IoError::Os(5)) });
                }
                let path = self.open.get(&file.0).cloned().unwrap_or_default();
                if let Some(bad) = self.bad_blocks(&path, offset, data.len() as u64) {
                    let end = offset + data.len() as u64;
                    if offset > bad.start || end < bad.end {
                        return Some(Input::Written { token, result: Err(IoError::Os(5)) });
                    }
                    self.unreadable.as_mut().expect("bad blocks").1.start = bad.end;
                }
                self.unsynced.push((path.clone(), offset as usize, data.to_vec()));
                let f = self.files.entry(path).or_default();
                let end = offset as usize + data.len();
                if f.len() < end {
                    f.resize(end, 0);
                }
                f[offset as usize..end].copy_from_slice(&data);
                Some(Input::Written { token, result: Ok(()) })
            }
            Output::Sync { token, file } => {
                self.syncs += 1;
                if self.fail_syncs {
                    return Some(Input::Synced { token, result: Err(IoError::Os(5)) });
                }
                let path = self.open.get(&file.0).cloned().unwrap_or_default();
                let data = self.files.get(&path).cloned().unwrap_or_default();
                self.unsynced.retain(|(p, ..)| *p != path);
                self.durable.insert(path, data);
                Some(Input::Synced { token, result: Ok(()) })
            }
            Output::SyncFs { token } => {
                self.syncs += 1;
                self.durable = self.files.clone();
                self.unsynced.clear();
                Some(Input::Synced { token, result: Ok(()) })
            }
            Output::Read { token, file, offset, len } => {
                self.reads += 1;
                if self.fail_reads {
                    return Some(Input::Read { token, result: Err(IoError::Os(5)) });
                }
                let path = self.open.get(&file.0).cloned().unwrap_or_default();
                if self.bad_blocks(&path, offset, u64::from(len)).is_some() {
                    return Some(Input::Read { token, result: Err(IoError::Os(5)) });
                }
                let f = self.files.get(&path).cloned().unwrap_or_default();
                let start = (offset as usize).min(f.len());
                let end = (start + len as usize).min(f.len());
                Some(Input::Read { token, result: Ok(f[start..end].to_vec()) })
            }
            Output::CloseFile { file } => {
                self.open.remove(&file.0);
                None
            }
            Output::List { token, path } => {
                if let Some(e) = self.list_error.clone() {
                    return Some(Input::Listed { token, result: Err(e) });
                }
                let prefix = format!("{path}/");
                let names: Vec<String> =
                    self.files.keys().filter_map(|k| k.strip_prefix(&prefix)).map(str::to_string).collect();
                if names.is_empty() {
                    return Some(Input::Listed { token, result: Err(IoError::NotFound) });
                }
                Some(Input::Listed { token, result: Ok(names) })
            }
            Output::Remove { token, path } => {
                let existed = self.files.remove(&path).is_some();
                self.durable.remove(&path);
                self.dir_durable.remove(&path);
                let result = if existed { Ok(()) } else { Err(IoError::NotFound) };
                Some(Input::Done { token, result })
            }
            Output::Allocate { token, file, len } => {
                if self.hold_allocates {
                    self.held.push(Output::Allocate { token, file, len });
                    return None;
                }
                match self.open.get(&file.0) {
                    Some(path) => self.allocates.push((path.clone(), len)),
                    None => self.allocate_on_closed += 1,
                }
                let result = if self.fail_allocates { Err(IoError::Os(95)) } else { Ok(()) };
                Some(Input::Allocated { token, result })
            }
            Output::SyncDir { token, path } => {
                let prefix = format!("{path}/");
                for k in self.files.keys() {
                    if k.starts_with(&prefix) {
                        self.dir_durable.insert(k.clone());
                    }
                }
                Some(Input::Done { token, result: Ok(()) })
            }
            Output::SetTimer { token, at } => {
                if at == Mono(0) {
                    return Some(Input::Timer { token });
                }
                self.timers.push((token, at));
                None
            }
            _ => None,
        }
    }
}

/// Everything written is on disk.
pub(crate) fn settle(disk: &mut FakeDisk) {
    disk.durable = disk.files.clone();
    disk.dir_durable = disk.files.keys().cloned().collect();
}

/// Run outputs to completion, feeding completions back into the log.
pub(crate) fn drive(log: &mut RaftLog, disk: &mut FakeDisk, out: Vec<Output>) -> Vec<LogEvent> {
    drive_at(log, disk, out, Mono(1))
}

pub(crate) fn drive_at(log: &mut RaftLog, disk: &mut FakeDisk, out: Vec<Output>, now: Mono) -> Vec<LogEvent> {
    let mut events = Vec::new();
    let mut queue: VecDeque<Output> = out.into();
    while let Some(o) = queue.pop_front() {
        if let Some(input) = disk.exec(o) {
            let mut more = Vec::new();
            log.on_input_into(now, input, &mut more, &mut events);
            queue.extend(more);
        }
    }
    events
}

/// Run at most `steps` outputs, then stop dead; true if none was left.
pub(crate) fn drive_some(log: &mut RaftLog, disk: &mut FakeDisk, out: Vec<Output>, steps: usize) -> bool {
    let mut queue: VecDeque<Output> = out.into();
    for _ in 0..steps {
        let Some(o) = queue.pop_front() else { return true };
        if let Some(input) = disk.exec(o) {
            let mut more = Vec::new();
            log.on_input_into(Mono(1), input, &mut more, &mut Vec::new());
            queue.extend(more);
        }
    }
    queue.is_empty()
}

pub(crate) fn tune(segment_bytes: u64) -> Tune {
    Tune { log_segment_bytes: segment_bytes, ..Tune::default() }
}

/// A new log, started and recovered from `disk`.
pub(crate) fn open(disk: &mut FakeDisk, segment_bytes: u64, sync: bool) -> (RaftLog, Vec<LogEvent>) {
    let mut log = RaftLog::new(GROUP, &tune(segment_bytes), sync);
    let mut out = Vec::new();
    log.start(Mono(1), &mut out);
    let events = drive(&mut log, disk, out);
    (log, events)
}

pub(crate) fn entry(index: u64, term: u64, len: usize) -> Entry {
    Entry { index, term, data: vec![(index % 251) as u8; len].into(), ..Entry::default() }
}

pub(crate) fn entries(from: u64, to: u64, term: u64, len: usize) -> Vec<Entry> {
    (from..=to).map(|i| entry(i, term, len)).collect()
}

pub(crate) fn hard(term: u64, vote: u64, commit: u64) -> HardState {
    HardState { term, vote, commit }
}

/// Persist and run to completion.
pub(crate) fn persist(
    log: &mut RaftLog,
    disk: &mut FakeDisk,
    number: u64,
    es: Vec<Entry>,
    hs: Option<HardState>,
) -> Vec<LogEvent> {
    let mut out = Vec::new();
    log.persist(number, None, es, hs, &mut out);
    drive(log, disk, out)
}

pub(crate) fn persisted(events: &[LogEvent]) -> Vec<u64> {
    events.iter().filter_map(|e| if let LogEvent::Persisted(n) = e { Some(*n) } else { None }).collect()
}

pub(crate) fn fatal(events: &[LogEvent]) -> bool {
    events.iter().any(|e| matches!(e, LogEvent::Fatal(_)))
}

pub(crate) fn recovered(events: &[LogEvent]) -> bool {
    events.iter().any(|e| matches!(e, LogEvent::Recovered))
}

/// Put a durable file on the disk.
pub(crate) fn put_file(disk: &mut FakeDisk, name: u64, bytes: Vec<u8>) {
    let path = format!("{DIR}/{name:020}.log");
    disk.files.insert(path.clone(), bytes.clone());
    disk.durable.insert(path.clone(), bytes);
    disk.dir_durable.insert(path);
}

/// Encode records as one segment file.
pub(crate) fn segment_bytes(records: &[crate::record::Record]) -> Vec<u8> {
    let mut out = Vec::new();
    for r in records {
        crate::record::write(&mut out, r);
    }
    out
}
