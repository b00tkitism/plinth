//! A group restored on an engine of 3-voter groups (`Admin::RestoreGroup`):
//! two of its three copies are lost for good, and it goes on from the last
//! one, on that one's engine.
//!
//! The old group's member here was dropped (`Admin::DropGroup`): it is
//! closed, and `log/<old>` stays. The new group takes that log over, with
//! everything in it, as its own first member:
//! 1. Open it and see that it goes on where the restored snapshot ends:
//!    it has entries past it, and the entry there has the same term. If
//!    not, there is nothing to take, and the group starts from the snapshot
//!    alone.
//! 2. Write to it: all of it is committed, and behind its last entry come
//!    the membership changes that leave this engine as the only member. An
//!    entry the old group's leader had not committed yet counts too: nobody
//!    is left to say whether it was (`TakeOver::committed` says up to where
//!    it is known). The changes are entries like any
//!    other, so a copy made later comes to the same members. The entries up
//!    to the snapshot go: every copy starts from it, as in a group restored
//!    from the snapshot alone.
//! 3. Close it, and create the marker `log/<new>.alone`: only a group with
//!    it starts with one voter on such an engine (`members_fit`).
//! 4. Rename the log to `log/<new>` and sync `log/`.
//!
//! The rename is the step that counts: a crash before it leaves a dropped
//! group's log, and the whole step runs again; after it the new group is
//! there, as any group found at a start, and the old one is gone for good.

use plinth_core::control::Admin;
use plinth_core::io::{tag, Input, Output, Token};
use plinth_core::{GroupId, LogIndex};
use plinth_log::{LogEvent, RaftLog, SnapshotMarker};
use prost::Message as _;
use raft::eraftpb::{ConfChange, ConfChangeType, ConfChangeV2, ConfState, Entry, EntryType, HardState};
use raft::storage::MemStorage;
use raft::{GetEntriesContext, RawNode, Storage};
use raft_proto::{new_conf_change_single, ConfChangeI};

use crate::logging::raft_logger;
use crate::sink::IoSink;

/// Where a snapshot ends: its index and the term of the entry there.
pub(crate) type SnapEnd = (LogIndex, u64);

/// What a takeover came to.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Taken {
    /// `log/<new>` is there: it holds the old group's log up to this entry.
    Upto(LogIndex),
    /// There is no log, or it has nothing past the snapshot and stays as it
    /// is.
    Nothing,
    /// A file operation failed; the step may be run again.
    Failed(String),
}

#[derive(Clone, Copy)]
enum Step {
    /// The log recovers.
    Reading,
    /// The membership changes and the commit are being written.
    Writing,
    /// The log closes: to be taken, or not.
    Closing(bool),
    /// The marker is being created, then synced; then the log is taken or
    /// not. The operation's token.
    Marking(u64, bool),
    Marked(u64, bool),
    /// The rename's token.
    Renaming(u64),
    /// The token of the sync of `log/`.
    Syncing(u64),
}

/// One takeover under way.
pub(crate) struct TakeOver {
    pub from: GroupId,
    pub to: GroupId,
    /// The step to answer.
    pub admin: Admin,
    /// Where the snapshot restored ends.
    pub end: SnapEnd,
    /// This engine's raft id: the only voter.
    me: u64,
    /// The old group's log, if it is here.
    log: Option<RaftLog>,
    last: LogIndex,
    /// The last entry this copy knew as committed; 0 if an earlier run
    /// wrote its own commit already.
    pub committed: LogIndex,
    /// The damage the log was cut at: the last copy of what was behind it.
    pub damage: Option<String>,
    step: Step,
}

impl TakeOver {
    /// Open `from`'s log (`log`, new; `None`: it is not here). `end` is
    /// where the snapshot the group `to` is restored from ends, `me` this
    /// engine's raft id.
    pub fn start(from: GroupId, (to, end, me): (GroupId, SnapEnd, u64), admin: Admin, log: Option<RaftLog>, sink: &mut IoSink) -> Self {
        let mut t = Self { from, to, admin, end, me, log, last: LogIndex(0), committed: LogIndex(0), damage: None, step: Step::Reading };
        match t.log.as_mut() {
            Some(log) => log.start(sink.now, &mut sink.out),
            None => t.mark(false, sink),
        }
        t
    }

    /// Whether `token` is of a file operation of this.
    pub fn owns(&self, token: &Token) -> bool {
        match self.step {
            Step::Marking(seq, _) | Step::Marked(seq, _) | Step::Renaming(seq) | Step::Syncing(seq) => token.group == 0 && token.seq == seq,
            _ => token.group == self.from.0 && self.log.as_ref().is_some_and(|l| l.owns(token)),
        }
    }

    /// An operation of this finished.
    pub fn on_input(&mut self, input: Input, sink: &mut IoSink) -> Option<Taken> {
        if matches!(self.step, Step::Reading | Step::Writing | Step::Closing(_)) {
            return self.on_log(input, sink);
        }
        let result = match input {
            Input::Opened { result, .. } => result.map(|(file, _)| sink.out.push(Output::CloseFile { file })),
            Input::Done { result, .. } => result,
            _ => return None,
        };
        if let Err(e) = result {
            return Some(Taken::Failed(format!("a step in log/ failed: {e:?}")));
        }
        match self.step {
            Step::Marking(_, take) => self.step = Step::Marked(sync_log_dir(sink), take),
            Step::Marked(_, false) => return Some(Taken::Nothing),
            Step::Marked(_, true) => {
                let token = sink.token(tag::META, GroupId(0));
                sink.out.push(Output::Rename { token, from: log_dir(self.from), to: log_dir(self.to) });
                self.step = Step::Renaming(token.seq);
            }
            Step::Renaming(_) => self.step = Step::Syncing(sync_log_dir(sink)),
            Step::Syncing(_) => return Some(Taken::Upto(self.last)),
            Step::Reading | Step::Writing | Step::Closing(_) => {}
        }
        None
    }

    fn on_log(&mut self, input: Input, sink: &mut IoSink) -> Option<Taken> {
        let events = self.log.as_mut()?.on_input(sink.now, input, &mut sink.out);
        for event in events {
            match event {
                LogEvent::Recovered => {
                    if let Err(why) = self.recovered(sink) {
                        self.log.as_mut()?.close(&mut sink.out);
                        return Some(Taken::Failed(why));
                    }
                }
                LogEvent::Persisted(WRITTEN) => self.step = Step::Closing(true),
                LogEvent::Fatal(why) => {
                    // Failed: closing it closes its files.
                    self.log.as_mut()?.close(&mut sink.out);
                    return Some(Taken::Failed(why));
                }
                _ => {}
            }
        }
        self.close(sink);
        None
    }

    /// The log's timers, and a close that had to wait.
    pub fn tick(&mut self, sink: &mut IoSink) {
        if let Some(log) = self.log.as_mut() {
            log.tick(sink.now, &mut sink.out);
        }
        self.close(sink);
    }

    fn recovered(&mut self, sink: &mut IoSink) -> Result<(), String> {
        let Some(log) = self.log.as_mut() else { return Ok(()) };
        self.damage = log.damage().map(str::to_string);
        let (last, (index, snapshot_term)) = (log.last_index().unwrap_or(0), self.end);
        // With the same term at the snapshot's end both hold the same
        // entries up to there. With another one, or none there, this log
        // is not the one the snapshot is of.
        if last <= index.0 || !log.term(index.0).is_ok_and(|t| t == snapshot_term) {
            self.step = Step::Closing(false);
            return Ok(());
        }
        let hard = log.initial_state().map(|s| s.hard_state).unwrap_or_default();
        let term = hard.term.max(log.term(last).unwrap_or(0)) + 1;
        let (entries, confs) = only_member(log, self.me, term)?;
        // Only that earlier run left no member to remove.
        self.committed = LogIndex(if entries.is_empty() { 0 } else { hard.commit });
        let last = last + entries.len() as u64;
        self.last = LogIndex(last);
        // All it holds is the group's now: no wait for a leader that knows
        // more (`may_lack_writes`, `is_cut`).
        log.boot_whole(&mut sink.out);
        // A crash keeps a prefix of this: never members without the changes
        // that made them.
        log.persist(WRITTEN - 1, None, entries, Some(HardState { term, vote: 0, commit: last }), &mut sink.out);
        for (index, conf) in confs {
            log.set_conf_state(LogIndex(index), conf, &mut sink.out);
        }
        // The new group's log begins behind its snapshot: a member with an
        // older entry would start in front of it, where the old group's
        // streams are not known as its own yet.
        log.owe_trim(LogIndex(index.0 + 1), SnapshotMarker { index, term: snapshot_term });
        log.trim_owed(&mut sink.out);
        log.set_applied(self.last);
        log.persist(WRITTEN, None, Vec::new(), None, &mut sink.out);
        self.step = Step::Writing;
        Ok(())
    }

    fn close(&mut self, sink: &mut IoSink) {
        if let (Step::Closing(take), Some(log)) = (self.step, self.log.as_mut()) {
            if log.close(&mut sink.out) {
                self.mark(take, sink);
            }
        }
    }

    fn mark(&mut self, take: bool, sink: &mut IoSink) {
        let token = sink.token(tag::META, GroupId(0));
        sink.out.push(Output::Open { token, path: format!("{}{ALONE}", log_dir(self.to)), create: true });
        self.step = Step::Marking(token.seq, take);
    }
}

/// The number of the takeover's last write to the log.
const WRITTEN: u64 = 2;

/// Configurations, each with the entry it is in effect from.
type Confs = Vec<(u64, ConfState)>;

/// The entries of `term` behind `log`'s last one that leave `me` as the only
/// member of its group, and every configuration from the last one the log
/// recorded on: those of changes in the log that were not applied yet, then
/// those of the new entries.
fn only_member(log: &RaftLog, me: u64, term: u64) -> Result<(Vec<Entry>, Confs), String> {
    let conf = log.initial_state().map(|s| s.conf_state).map_err(|e| e.to_string())?;
    if conf.voters.is_empty() {
        return Err("the log names no voters".into());
    }
    let last = log.last_index().map_err(|e| e.to_string())?;
    // Raft's own rules for a change, on a member that only counts.
    let cfg = raft::Config { id: me, ..Default::default() };
    let mut raw = RawNode::new(&cfg, MemStorage::new_with_conf_state(conf.clone()), &raft_logger()).map_err(|e| e.to_string())?;
    let mut now = conf;
    let mut confs = Confs::new();
    let mut apply = |now: &mut ConfState, index: u64, cc: &ConfChangeV2| -> Result<(), String> {
        *now = raw.apply_conf_change(cc).map_err(|e| format!("the change of members at {index}: {e}"))?;
        confs.push((index, now.clone()));
        Ok(())
    };
    // What is not applied is in memory. The log may begin behind what was
    // applied as far as the disk knows, as in a normal start: after a state
    // the leader sent, or a trim, with the power lost right behind it.
    let first = log.first_index().map_err(|e| e.to_string())?.max(log.applied().0 + 1);
    let left = log.entries(first, last + 1, None, GetEntriesContext::empty(false)).map_err(|e| e.to_string())?;
    for e in left.iter().filter(|e| !log.conf_change_above(LogIndex(e.index - 1))) {
        let change = match e.get_entry_type() {
            EntryType::EntryNormal => continue,
            EntryType::EntryConfChange => ConfChange::decode(&e.data[..]).map(ConfChangeI::into_v2),
            EntryType::EntryConfChangeV2 => ConfChangeV2::decode(&e.data[..]),
        };
        apply(&mut now, e.index, &change.map_err(|err| format!("the change of members at {}: {err}", e.index))?)?;
    }
    // An empty change leaves a joint configuration; then one at a time.
    let one = |kind, id| ConfChangeV2 { changes: vec![new_conf_change_single(id, kind)], ..Default::default() };
    let mut changes = Vec::new();
    if !now.voters_outgoing.is_empty() {
        changes.push(ConfChangeV2::default());
    }
    if !now.voters.contains(&me) {
        changes.push(one(ConfChangeType::AddNode, me));
    }
    let others = now.voters.iter().chain(&now.learners).chain(&now.learners_next).filter(|id| **id != me);
    changes.extend(others.map(|id| one(ConfChangeType::RemoveNode, *id)));
    let mut entries = Vec::new();
    for (index, cc) in (last + 1..).zip(&changes) {
        apply(&mut now, index, cc)?;
        let mut e = Entry { term, index, data: cc.encode_to_vec().into(), ..Default::default() };
        e.set_entry_type(EntryType::EntryConfChangeV2);
        entries.push(e);
    }
    match now.voters == [me] && now.learners.is_empty() && now.voters_outgoing.is_empty() {
        true => Ok((entries, confs)),
        false => Err(format!("its members would be {now:?}")),
    }
}

fn sync_log_dir(sink: &mut IoSink) -> u64 {
    let token = sink.token(tag::META, GroupId(0));
    sink.out.push(Output::SyncDir { token, path: "log".into() });
    token.seq
}

/// The suffix of the marker in `log/` of a group that may start with one
/// voter.
pub(crate) const ALONE: &str = ".alone";

/// `log/<group>`.
fn log_dir(group: GroupId) -> String {
    format!("log/{}", group.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testkit::Disk;
    use plinth_core::config::Tune;
    use plinth_core::io::IoError;
    use plinth_core::Mono;
    use raft::prelude::{Snapshot, SnapshotMetadata};
    use std::collections::VecDeque;

    const OLD: GroupId = GroupId(1);
    const NEW: GroupId = GroupId(3);
    const FILE: &str = "log/1/00000000000000000001.log";

    /// Run file operations on `disk`; what they answer.
    fn run(disk: &mut Disk, out: Vec<Output>) -> Vec<Input> {
        let mut done = Vec::new();
        for o in out {
            done.push(match o {
                Output::Open { token, path, create } => Input::Opened { token, result: disk.open(&path, create) },
                Output::Write { token, file, offset, data } => {
                    let f = disk.file(file).unwrap();
                    let end = offset as usize + data.len();
                    f.resize(f.len().max(end), 0);
                    f[offset as usize..end].copy_from_slice(&data);
                    Input::Written { token, result: Ok(()) }
                }
                Output::Read { token, file, offset, len } => {
                    let f = disk.file(file).unwrap();
                    let at = |n: u64| (n as usize).min(f.len());
                    Input::Read { token, result: Ok(f[at(offset)..at(offset + u64::from(len))].to_vec()) }
                }
                Output::Allocate { token, .. } => Input::Allocated { token, result: Ok(()) },
                Output::Sync { token, .. } | Output::SyncFs { token } => Input::Synced { token, result: Ok(()) },
                Output::List { token, path } => Input::Listed { token, result: disk.list(&path) },
                Output::SyncDir { token, .. } => Input::Done { token, result: Ok(()) },
                Output::Rename { token, from, to } => Input::Done { token, result: disk.rename_dir(&from, &to) },
                Output::Remove { token, path } => Input::Done { token, result: disk.files.remove(&path).map(|_| ()).ok_or(IoError::NotFound) },
                Output::CloseFile { .. } | Output::SetTimer { .. } => continue,
                other => panic!("{other:?}"),
            });
        }
        done
    }

    /// Entries up to 10 of a group of three, all committed. Its member here
    /// got those up to `sent` as a state from the leader; on disk it applied
    /// `applied`.
    fn old_log(sent: u64, applied: u64) -> Disk {
        let mut disk = Disk::default();
        let mut log = RaftLog::new(OLD, &Tune::default(), true);
        let mut out = Vec::new();
        log.start(Mono(0), &mut out);
        let mut write = |log: &mut RaftLog, mut out: Vec<Output>| {
            let mut inputs = VecDeque::from(run(&mut disk, std::mem::take(&mut out)));
            while let Some(input) = inputs.pop_front() {
                log.on_input(Mono(0), input, &mut out);
                inputs.extend(run(&mut disk, std::mem::take(&mut out)));
            }
        };
        write(&mut log, out);
        let entry = |index| Entry { term: 1, index, data: vec![7; 40].into(), ..Default::default() };
        let mut out = Vec::new();
        let conf = ConfState { voters: vec![1, 2, 3], ..Default::default() };
        log.set_conf_state(LogIndex(0), conf.clone(), &mut out);
        if sent > 0 {
            let metadata = SnapshotMetadata { conf_state: Some(conf), index: sent, term: 1 };
            let hard = HardState { term: 1, vote: 1, commit: sent };
            log.persist(sent, Some(Snapshot { data: Vec::new(), metadata: Some(metadata) }), Vec::new(), Some(hard), &mut out);
        }
        for i in sent + 1..=10 {
            if i <= applied + 1 {
                log.set_applied(LogIndex(i - 1));
            }
            log.persist(i, None, vec![entry(i)], Some(HardState { term: 1, vote: 1, commit: i }), &mut out);
            write(&mut log, std::mem::take(&mut out));
        }
        disk
    }

    fn take(disk: &mut Disk) -> Taken {
        take_over(disk).0
    }

    /// Take the old log over; the group's snapshot ends at 8.
    fn take_over(disk: &mut Disk) -> (Taken, TakeOver) {
        let mut sink = IoSink::new(Mono(0), 0, 0);
        let log = RaftLog::new(OLD, &Tune::default(), true);
        let admin = Admin::RestoreGroup { group: NEW, from: OLD, index: LogIndex(8), term: 1 };
        let mut t = TakeOver::start(OLD, (NEW, (LogIndex(8), 1), 1), admin, Some(log), &mut sink);
        let mut inputs = VecDeque::new();
        for _ in 0..1_000 {
            inputs.extend(run(disk, std::mem::take(&mut sink.out)));
            match inputs.pop_front() {
                Some(input) => {
                    if let Some(taken) = t.on_input(input, &mut sink) {
                        return (taken, t);
                    }
                }
                None => t.tick(&mut sink),
            }
        }
        panic!("the takeover does not end");
    }

    /// Damage found only now took writes the last copy held: it is told,
    /// whether or not the rest of the log is taken.
    #[test]
    fn damage_the_takeover_finds_is_told() {
        assert_eq!(take_over(&mut old_log(0, 9)).1.damage, None);
        for (entry, taken) in [(10, true), (9, false)] {
            let mut disk = old_log(0, 9);
            let bytes = disk.files.get_mut(FILE).unwrap();
            let data: Vec<usize> = (0..bytes.len() - 40).filter(|i| bytes[*i..*i + 40] == [7; 40]).collect();
            assert_eq!(data.len(), 10);
            bytes[data[entry - 1] + 5] = 8;
            let (now, TakeOver { damage, .. }) = take_over(&mut disk);
            assert_eq!(matches!(now, Taken::Upto(_)), taken, "{now:?}");
            assert!(damage.is_some_and(|d| d.contains("damaged")), "entry {entry}");
        }
    }

    /// What the last copy knew as committed is told, as the takeover writes a
    /// commit of its own: a second run, after a crash before the rename, does
    /// not know it any more.
    #[test]
    fn the_commit_of_the_last_copy_is_told_once() {
        let mut disk = old_log(0, 9);
        assert_eq!(take_over(&mut disk).1.committed, LogIndex(10));
        disk.rename_dir("log/3", "log/1").unwrap();
        let (taken, second) = take_over(&mut disk);
        assert!(matches!(taken, Taken::Upto(_)), "{taken:?}");
        assert_eq!(second.committed, LogIndex(0));
    }

    /// The power goes at any point of what the takeover writes to the log:
    /// the step run again takes it over with every entry. Also if this
    /// member had applied less, as far as its disk knows, than the snapshot
    /// holds, or than its log begins behind (sim seed 365204709).
    #[test]
    fn a_takeover_cut_off_by_a_power_loss_runs_again() {
        for (sent, applied) in [(0, 0), (0, 3), (0, 9), (5, 0), (8, 0), (8, 9)] {
            let before = old_log(sent, applied).files[FILE].clone();
            let mut disk = old_log(sent, applied);
            let whole = take(&mut disk);
            assert!(matches!(whole, Taken::Upto(LogIndex(last)) if last > 10), "{whole:?}");
            let after = disk.files[&FILE.replace("log/1", "log/3")].clone();
            let differs = |i: &usize| before.get(*i).copied().unwrap_or(0) != after[*i];
            let (first, end) = ((0..after.len()).find(differs).unwrap(), (0..after.len()).rfind(differs).unwrap() + 1);
            for cut in first..=end {
                let mut disk = old_log(sent, applied);
                let mut bytes = before.clone();
                bytes.resize(after.len(), 0);
                bytes[..cut].copy_from_slice(&after[..cut]);
                disk.files.insert(FILE.into(), bytes);
                let again = take(&mut disk);
                assert!(matches!(again, Taken::Upto(LogIndex(last)) if last > 10), "sent {sent}, applied {applied}, cut at {cut} of {first}..{end}: {again:?}");
            }
        }
    }
}
