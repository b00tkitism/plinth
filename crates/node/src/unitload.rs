//! Reads a RAM cache's units (`Unit::EVICT`) back from the group's local
//! snapshot files: one read of a page span per unit, one open per file
//! (kept open until a newer base replaces it). The whole snapshot's merge
//! reads go the same way.
//!
//! Each read holds one of the node's disk read slots (`Lane::Units`)
//! while it runs; with none free it waits in the slots' queues. A client's
//! new request is refused when the queue is full; admitted work (apply,
//! steps under way, moves, the whole snapshot) never is.
//!
//! Costs: a unit already asked for is not asked again (O(1)); a read waits
//! only for a slot and its file's open; a finished read is one map removal.

use crate::fds::{DiskReads, Lane};
use crate::files::{base_path, snap_path};
use crate::sink::IoSink;
use plinth_core::io::{tag, FileId, Input, Output};
use plinth_core::{FastMap, FastSet, GroupId, Key, LogIndex, VShardId};
use plinth_state::cache::{SnapFileId, SpanRead};
use plinth_state::store::BKey;
use std::collections::VecDeque;

/// What a read is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LoadOf {
    /// A unit out of RAM.
    Unit(BKey),
    /// A read the running whole snapshot waits for (`State::snapshot_read`).
    Whole,
    /// A vshard's span of the base, before a move (`Units::load_span`).
    Span(VShardId),
}

/// Who asks for a unit read: a client's new request may be refused when
/// the disk reads queue is full; every other read is admitted work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Asker {
    /// A client request not yet prepared: refused early, never queued
    /// past the queue's bound.
    Client,
    /// Apply, a step already under way, a move, a snapshot: never refused.
    Admitted,
}

/// A read that finished.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Loaded {
    /// The bytes of `read`.
    Done(LoadOf, SpanRead, Vec<u8>),
    /// The file could not be opened or read: a bad local file.
    Failed(LoadOf, String),
    /// The `.pidx` sidecar of the base at this index (`UnitLoads::sidecar`).
    Sidecar(LogIndex, Vec<u8>),
    /// The sidecar of the base at this index is missing or unreadable.
    NoSidecar(LogIndex, String),
}

/// The `.pidx` sidecar of a base being read: its open, then one read of
/// the whole file.
struct SidecarRead {
    index: LogIndex,
    /// Its open or its read in flight.
    seq: u64,
    /// Open, being read.
    file: Option<FileId>,
}

/// The reads of one leadership.
pub(crate) struct UnitLoads {
    group: GroupId,
    /// Snapshot files this leadership opened in the shared `FdCache`, so
    /// `close_below` and `close_all` can invalidate them.
    opened: FastSet<SnapFileId>,
    /// Opens in flight: seq -> file.
    opening: FastMap<u64, SnapFileId>,
    /// Reads waiting for a disk read slot.
    waiting: VecDeque<(LoadOf, SpanRead)>,
    /// Slots the reads started hold.
    held: usize,
    /// Reads waiting for their file's open.
    parked: Vec<(LoadOf, SpanRead)>,
    /// Reads whose open hit `EMFILE`/`ENFILE`, retried on the next tick.
    retry: Vec<(LoadOf, SpanRead)>,
    /// Reads in flight: seq -> (pinned handle, what, read).
    reads: FastMap<u64, (FileId, LoadOf, SpanRead)>,
    /// Units asked for and not back yet.
    units: FastSet<Key>,
    /// A whole-snapshot read is in flight.
    whole: bool,
    /// Vshard spans being read.
    spans: FastSet<VShardId>,
    /// A base's sidecar being read.
    sidecar: Option<SidecarRead>,
    /// A base's sidecar open that hit `EMFILE`/`ENFILE`, retried next tick.
    sidecar_retry: Option<LogIndex>,
}

/// `snap/<group>/<index:020>.base.pidx`: the page index and key filter of
/// the base at `index` the helper merged (local only).
pub(crate) fn sidecar_path(group: GroupId, index: LogIndex) -> String {
    format!("{}.pidx", base_path(group, index))
}

/// The local path of snapshot file `f`.
pub(crate) fn snap_file_path(group: GroupId, f: SnapFileId) -> String {
    if f.base {
        base_path(group, f.index)
    } else {
        snap_path(group, f.index)
    }
}

impl UnitLoads {
    /// Nothing open, nothing asked.
    pub fn new(group: GroupId) -> Self {
        Self {
            group,
            opened: FastSet::default(),
            opening: FastMap::default(),
            waiting: VecDeque::new(),
            held: 0,
            parked: Vec::new(),
            retry: Vec::new(),
            reads: FastMap::default(),
            units: FastSet::default(),
            whole: false,
            spans: FastSet::default(),
            sidecar: None,
            sidecar_retry: None,
        }
    }

    /// True if unit `k` is being read.
    #[cfg(test)]
    pub fn loading(&self, k: Key) -> bool {
        self.units.contains(&k)
    }

    /// True if a whole-snapshot read is in flight.
    pub fn whole_busy(&self) -> bool {
        self.whole
    }

    /// True if `seq` is one of ours.
    pub fn owns(&self, seq: u64) -> bool {
        self.opening.contains_key(&seq) || self.reads.contains_key(&seq) || self.sidecar.as_ref().is_some_and(|r| r.seq == seq)
    }

    /// Read the sidecar of the base at `index` (one file of a few KiB per
    /// merge: it takes no disk read slot). False if one is being read.
    pub fn sidecar(&mut self, index: LogIndex, sink: &mut IoSink) -> bool {
        if self.sidecar.is_some() || self.sidecar_retry.is_some() {
            return false;
        }
        let token = sink.token(tag::QUERY, self.group);
        sink.out.push(Output::Open { token, path: sidecar_path(self.group, index), create: false });
        self.sidecar = Some(SidecarRead { index, seq: token.seq, file: None });
        true
    }

    /// The sidecar read's IO `input` finished: its result, once there is one.
    fn on_sidecar(&mut self, input: Input, disk: &mut DiskReads, sink: &mut IoSink) -> Option<Loaded> {
        let r = self.sidecar.take()?;
        let index = r.index;
        let failed = |why: String| Some(Loaded::NoSidecar(index, why));
        match input {
            Input::Opened { result: Ok((file, len)), .. } => {
                let Ok(len) = u32::try_from(len) else {
                    sink.out.push(Output::CloseFile { file });
                    return failed(format!("{len} bytes"));
                };
                let token = sink.token(tag::QUERY, self.group);
                sink.out.push(Output::Read { token, file, offset: 0, len });
                self.sidecar = Some(SidecarRead { index, seq: token.seq, file: Some(file) });
                None
            }
            Input::Opened { result: Err(e), .. } if crate::files::out_of_fds(&e) => {
                disk.fds.shed(&mut sink.out);
                self.sidecar_retry = Some(index);
                None
            }
            Input::Opened { result: Err(e), .. } => failed(format!("opening: {e:?}")),
            Input::Read { result, .. } => {
                if let Some(file) = r.file {
                    sink.out.push(Output::CloseFile { file });
                }
                match result {
                    Ok(bytes) => Some(Loaded::Sidecar(index, bytes)),
                    Err(e) => failed(format!("reading: {e:?}")),
                }
            }
            _ => {
                self.sidecar = Some(r);
                None
            }
        }
    }

    /// Read unit `k` back (`read` is where it is); nothing if it is being
    /// read. False if `who` is refused (the disk reads queue is full).
    pub fn unit(&mut self, k: BKey, read: SpanRead, who: Asker, disk: &mut DiskReads, sink: &mut IoSink) -> bool {
        if self.units.contains(&k.1) {
            return true;
        }
        let admitted = self.admit(LoadOf::Unit(k), read, who, disk, sink);
        if admitted {
            self.units.insert(k.1);
        }
        admitted
    }

    /// The read waiting longest for a disk read slot starts (one came
    /// free: `ReadSlots::next_waiter`). False if none waits.
    pub fn start_next(&mut self, disk: &mut DiskReads, sink: &mut IoSink) -> bool {
        let Some((what, read)) = self.waiting.pop_front() else { return false };
        disk.slots.dequeued(1);
        self.held += 1;
        self.start(what, read, disk, sink);
        true
    }

    /// Start `read` in a free slot, or queue it for one; false if `who` is
    /// refused. Admitted work past a full queue starts at once.
    fn admit(&mut self, what: LoadOf, read: SpanRead, who: Asker, disk: &mut DiskReads, sink: &mut IoSink) -> bool {
        let started = match who {
            Asker::Client => disk.slots.take(1),
            Asker::Admitted => disk.slots.take_later(1),
        };
        if !started {
            let queued = match who {
                Asker::Client => disk.slots.enqueue(self.group, Lane::Units, 1, sink.now),
                Asker::Admitted => disk.slots.enqueue_later(self.group, Lane::Units, 1, sink.now),
            };
            if queued {
                self.waiting.push_back((what, read));
                return true;
            }
            if who == Asker::Client {
                return false;
            }
            disk.slots.force(1);
        }
        self.held += 1;
        self.start(what, read, disk, sink);
        true
    }

    /// A started read ended: its slot is free.
    fn release(&mut self, disk: &mut DiskReads) {
        self.held = self.held.saturating_sub(1);
        disk.slots.release(1);
    }

    /// True if a unit of vshard `v` or its span is being read. O(units read).
    pub fn vshard_busy(&self, v: VShardId) -> bool {
        self.spans.contains(&v) || self.units.iter().any(|k| k.vshard() == v)
    }

    /// Read vshard `v`'s span of the base; nothing if it is being read.
    pub fn span(&mut self, v: VShardId, read: SpanRead, disk: &mut DiskReads, sink: &mut IoSink) {
        if self.spans.insert(v) {
            self.admit(LoadOf::Span(v), read, Asker::Admitted, disk, sink);
        }
    }

    /// Read `read` for the running whole snapshot; nothing if one is in flight.
    pub fn whole(&mut self, read: SpanRead, disk: &mut DiskReads, sink: &mut IoSink) {
        if !self.whole {
            self.whole = true;
            self.admit(LoadOf::Whole, read, Asker::Admitted, disk, sink);
        }
    }

    fn start(&mut self, what: LoadOf, read: SpanRead, disk: &mut DiskReads, sink: &mut IoSink) {
        let path = snap_file_path(self.group, read.file);
        if let Some(file) = disk.fds.get(&path) {
            self.opened.insert(read.file);
            self.read(file, what, read, sink);
            return;
        }
        if !self.opening.values().any(|f| *f == read.file) {
            disk.fds.begin_open(&path);
            let token = sink.token(tag::QUERY, self.group);
            sink.out.push(Output::Open { token, path, create: false });
            self.opening.insert(token.seq, read.file);
        }
        self.parked.push((what, read));
    }

    /// Retry opens that hit `EMFILE`/`ENFILE` on the previous tick.
    pub fn retry_opens(&mut self, disk: &mut DiskReads, sink: &mut IoSink) {
        if let Some(index) = self.sidecar_retry.take() {
            if !self.sidecar(index, sink) {
                self.sidecar_retry = Some(index);
            }
        }
        for (what, read) in std::mem::take(&mut self.retry) {
            self.start(what, read, disk, sink);
        }
    }

    fn read(&mut self, file: FileId, what: LoadOf, read: SpanRead, sink: &mut IoSink) {
        let token = sink.token(tag::QUERY, self.group);
        sink.out.push(Output::Read { token, file, offset: read.offset, len: read.len });
        self.reads.insert(token.seq, (file, what, read));
    }

    fn ended(&mut self, what: LoadOf) {
        match what {
            LoadOf::Unit(k) => {
                self.units.remove(&k.1);
            }
            LoadOf::Whole => self.whole = false,
            LoadOf::Span(v) => {
                self.spans.remove(&v);
            }
        }
    }

    /// An IO of ours finished: the reads it ends.
    pub fn on_input(&mut self, seq: u64, input: Input, disk: &mut DiskReads, sink: &mut IoSink) -> Vec<Loaded> {
        let mut out = Vec::new();
        if self.sidecar.as_ref().is_some_and(|r| r.seq == seq) {
            out.extend(self.on_sidecar(input, disk, sink));
            return out;
        }
        match input {
            Input::Opened { result, .. } => {
                let Some(id) = self.opening.remove(&seq) else { return out };
                let path = snap_file_path(self.group, id);
                let (now, later): (Vec<_>, Vec<_>) = std::mem::take(&mut self.parked).into_iter().partition(|(_, r)| r.file == id);
                self.parked = later;
                match result {
                    Ok((file, _)) => {
                        let file = disk.fds.opened(&path, file, false, &mut sink.out);
                        self.opened.insert(id);
                        if now.is_empty() {
                            disk.fds.unpin(file, &mut sink.out);
                        }
                        for (n, (what, read)) in now.into_iter().enumerate() {
                            if n > 0 {
                                disk.fds.pin(file);
                            }
                            self.read(file, what, read, sink);
                        }
                    }
                    Err(e) => {
                        disk.fds.open_ended(&path);
                        if crate::files::out_of_fds(&e) {
                            disk.fds.shed(&mut sink.out);
                            self.retry.extend(now);
                        } else {
                            for (what, _) in now {
                                self.release(disk);
                                self.ended(what);
                                out.push(Loaded::Failed(what, format!("opening {id:?}: {e:?}")));
                            }
                        }
                    }
                }
            }
            Input::Read { result, .. } => {
                let Some((file, what, read)) = self.reads.remove(&seq) else { return out };
                disk.fds.unpin(file, &mut sink.out);
                self.release(disk);
                self.ended(what);
                out.push(match result {
                    Ok(bytes) if bytes.len() == read.len as usize => Loaded::Done(what, read, bytes),
                    Ok(bytes) => Loaded::Failed(what, format!("{read:?}: {} bytes read", bytes.len())),
                    Err(e) => Loaded::Failed(what, format!("{read:?}: {e:?}")),
                });
            }
            _ => {}
        }
        out
    }

    /// The oldest file a read asked for and not back yet needs. O(such
    /// reads).
    pub fn oldest_read(&self) -> Option<LogIndex> {
        self.waiting
            .iter()
            .chain(&self.parked)
            .chain(&self.retry)
            .map(|(_, read)| read.file.index)
            .chain(self.reads.values().map(|(_, _, read)| read.file.index))
            .min()
    }

    /// Close the files below `floor`, which nothing reads any more: the
    /// helper deletes them, and an open one would keep its disk space.
    /// O(files opened).
    pub fn close_below(&mut self, floor: LogIndex, disk: &mut DiskReads, sink: &mut IoSink) {
        let mut drop_ids = Vec::new();
        self.opened.retain(|id| {
            let needed = id.index >= floor;
            if !needed {
                drop_ids.push(*id);
            }
            needed
        });
        drop_ids.sort_unstable_by_key(|id| (id.index, id.base));
        for id in drop_ids {
            disk.fds.invalidate(&snap_file_path(self.group, id), &mut sink.out);
        }
    }

    /// The leadership ended: release pins, end opens and invalidate handles.
    pub fn close_all(&mut self, disk: &mut DiskReads, sink: &mut IoSink) {
        let mut reads: Vec<(u64, FileId)> = self.reads.drain().map(|(seq, (f, _, _))| (seq, f)).collect();
        reads.sort_unstable_by_key(|(seq, _)| *seq);
        for (_, file) in reads {
            disk.fds.unpin(file, &mut sink.out);
        }
        let mut opening: Vec<(u64, SnapFileId)> = self.opening.drain().collect();
        opening.sort_unstable_by_key(|(seq, _)| *seq);
        for (_, id) in opening {
            disk.fds.open_ended(&snap_file_path(self.group, id));
        }
        let mut opened: Vec<SnapFileId> = self.opened.drain().collect();
        opened.sort_unstable_by_key(|id| (id.index, id.base));
        for id in opened {
            disk.fds.invalidate(&snap_file_path(self.group, id), &mut sink.out);
        }
        if let Some(file) = self.sidecar.take().and_then(|r| r.file) {
            sink.out.push(Output::CloseFile { file });
        }
        self.sidecar_retry = None;
        disk.slots.release(self.held);
        disk.slots.cancel(self.group, Lane::Units, self.waiting.len());
        self.held = 0;
        self.waiting.clear();
        self.parked.clear();
        self.retry.clear();
        self.units.clear();
        self.spans.clear();
        self.whole = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fds::{Lane, ReadSlots};
    use plinth_core::io::{IoError, Token};
    use plinth_core::{LogIndex, Mono};

    fn sink() -> IoSink {
        IoSink::new(Mono(0), 0, 0)
    }

    fn file(i: u64) -> SnapFileId {
        SnapFileId { index: LogIndex(i), base: false }
    }

    fn bk(id: u64) -> BKey {
        plinth_state::store::bkey(Key::new(0, id))
    }

    fn token_of(o: &Output) -> Token {
        match o {
            Output::Open { token, .. } | Output::Read { token, .. } => *token,
            _ => panic!("{o:?}"),
        }
    }

    #[test]
    fn two_units_of_one_file_open_it_once_and_read_each() {
        let mut l = UnitLoads::new(GroupId(3));
        let mut s = sink();
        let mut d = DiskReads::new();
        let (a, b) = (SpanRead { file: file(9), offset: 0, len: 4 }, SpanRead { file: file(9), offset: 4, len: 2 });
        l.unit(bk(1), a, Asker::Admitted, &mut d, &mut s);
        l.unit(bk(2), b, Asker::Admitted, &mut d, &mut s);
        l.unit(bk(1), a, Asker::Admitted, &mut d, &mut s);
        assert_eq!(s.out.len(), 1, "one open, no second ask for unit 1");
        assert!(matches!(&s.out[0], Output::Open { path, .. } if path == &snap_path(GroupId(3), LogIndex(9))));
        let open = token_of(&s.out[0]);
        s.out.clear();
        assert!(l.on_input(open.seq, Input::Opened { token: open, result: Ok((FileId(7), 6)) }, &mut d, &mut s).is_empty());
        assert_eq!(s.out.len(), 2);
        let r1 = token_of(&s.out[0]);
        let done = l.on_input(r1.seq, Input::Read { token: r1, result: Ok(vec![1, 2, 3, 4]) }, &mut d, &mut s);
        assert_eq!(done, vec![Loaded::Done(LoadOf::Unit(bk(1)), a, vec![1, 2, 3, 4])]);
        assert!(!l.loading(bk(1).1) && l.loading(bk(2).1));
        // The file stays open: a later unit reads at once.
        s.out.clear();
        l.unit(bk(3), a, Asker::Admitted, &mut d, &mut s);
        assert!(matches!(s.out[..], [Output::Read { file: FileId(7), .. }]));
        l.close_all(&mut d, &mut s);
        assert!(matches!(s.out.last(), Some(Output::CloseFile { file: FileId(7) })));
    }

    #[test]
    fn a_bases_sidecar_is_opened_read_whole_and_closed() {
        let mut l = UnitLoads::new(GroupId(3));
        let mut s = sink();
        let mut d = DiskReads::new();
        assert!(l.sidecar(LogIndex(40), &mut s));
        assert!(!l.sidecar(LogIndex(41), &mut s), "one at a time");
        assert!(matches!(&s.out[..], [Output::Open { path, .. }] if path == "snap/3/00000000000000000040.base.pidx"));
        let open = token_of(&s.out[0]);
        assert!(l.owns(open.seq));
        s.out.clear();
        assert!(l.on_input(open.seq, Input::Opened { token: open, result: Ok((FileId(5), 3)) }, &mut d, &mut s).is_empty());
        assert!(matches!(s.out[..], [Output::Read { file: FileId(5), offset: 0, len: 3, .. }]));
        let read = token_of(&s.out[0]);
        s.out.clear();
        let done = l.on_input(read.seq, Input::Read { token: read, result: Ok(vec![1, 2, 3]) }, &mut d, &mut s);
        assert_eq!(done, vec![Loaded::Sidecar(LogIndex(40), vec![1, 2, 3])]);
        assert!(matches!(s.out[..], [Output::CloseFile { file: FileId(5) }]));
        assert!(!l.owns(read.seq));
        // A missing one: dropped with why.
        s.out.clear();
        assert!(l.sidecar(LogIndex(41), &mut s));
        let open = token_of(&s.out[0]);
        let done = l.on_input(open.seq, Input::Opened { token: open, result: Err(IoError::NotFound) }, &mut d, &mut s);
        assert!(matches!(done[..], [Loaded::NoSidecar(LogIndex(41), _)]));
        assert!(l.sidecar(LogIndex(42), &mut s), "free again");
    }

    #[test]
    fn files_below_the_floor_are_closed_and_a_read_asked_for_keeps_its_own() {
        let mut l = UnitLoads::new(GroupId(3));
        let mut s = sink();
        let mut d = DiskReads::with_bounds(8, 2);
        let span = |file| SpanRead { file, offset: 0, len: 1 };
        let base = SnapFileId { index: LogIndex(9), base: true };
        assert_eq!(l.oldest_read(), None);
        // Asked for: its open in flight, then its read.
        l.unit(bk(1), span(base), Asker::Admitted, &mut d, &mut s);
        l.unit(bk(2), span(file(4)), Asker::Admitted, &mut d, &mut s);
        assert_eq!(l.oldest_read(), Some(LogIndex(4)));
        let opens: Vec<Token> = s.out.drain(..).map(|o| token_of(&o)).collect();
        for (open, id) in opens.into_iter().zip([90, 40]) {
            l.on_input(open.seq, Input::Opened { token: open, result: Ok((FileId(id), 6)) }, &mut d, &mut s);
        }
        assert_eq!(l.oldest_read(), Some(LogIndex(4)));
        // Waiting for a disk read slot.
        l.unit(bk(3), span(file(2)), Asker::Admitted, &mut d, &mut s);
        assert_eq!(l.oldest_read(), Some(LogIndex(2)));
        let reads: Vec<Token> = s.out.drain(..).map(|o| token_of(&o)).collect();
        for read in reads {
            l.on_input(read.seq, Input::Read { token: read, result: Ok(vec![1]) }, &mut d, &mut s);
        }
        l.close_below(LogIndex(4), &mut d, &mut s);
        assert!(s.out.is_empty(), "each still needed: {:?}", s.out);
        l.close_below(LogIndex(9), &mut d, &mut s);
        assert!(matches!(s.out[..], [Output::CloseFile { file: FileId(40) }]), "{:?}", s.out);
        s.out.clear();
        l.close_all(&mut d, &mut s);
        assert!(matches!(s.out[..], [Output::CloseFile { file: FileId(90) }]), "closed once: {:?}", s.out);
        assert_eq!(l.oldest_read(), None);
    }

    #[test]
    fn a_missing_file_or_a_short_read_fails_its_reads() {
        let mut l = UnitLoads::new(GroupId(3));
        let mut s = sink();
        let mut d = DiskReads::new();
        let r = SpanRead { file: file(9), offset: 0, len: 4 };
        l.unit(bk(1), r, Asker::Admitted, &mut d, &mut s);
        l.whole(r, &mut d, &mut s);
        let open = token_of(&s.out[0]);
        let failed = l.on_input(open.seq, Input::Opened { token: open, result: Err(IoError::NotFound) }, &mut d, &mut s);
        assert_eq!(failed.len(), 2);
        assert!(failed.iter().all(|f| matches!(f, Loaded::Failed(..))));
        assert!(!l.loading(bk(1).1) && !l.whole_busy());
        s.out.clear();
        l.unit(bk(1), r, Asker::Admitted, &mut d, &mut s);
        let open = token_of(&s.out[0]);
        l.on_input(open.seq, Input::Opened { token: open, result: Ok((FileId(2), 4)) }, &mut d, &mut s);
        let read = token_of(&s.out[1]);
        let short = l.on_input(read.seq, Input::Read { token: read, result: Ok(vec![1]) }, &mut d, &mut s);
        assert!(matches!(short[..], [Loaded::Failed(LoadOf::Unit(_), _)]));
    }

    /// Open file 9 for `l` (its first read asked for) and return the read
    /// that went out.
    fn opened(l: &mut UnitLoads, d: &mut DiskReads, s: &mut IoSink) -> Token {
        let open = token_of(&s.out[0]);
        s.out.clear();
        l.on_input(open.seq, Input::Opened { token: open, result: Ok((FileId(7), 6)) }, d, s);
        token_of(&s.out[0])
    }

    #[test]
    fn a_unit_read_takes_a_disk_read_slot_and_a_parked_one_starts_when_it_frees() {
        let mut l = UnitLoads::new(GroupId(3));
        let mut s = sink();
        let mut d = DiskReads::with_bounds(8, 1);
        let r = SpanRead { file: file(9), offset: 0, len: 1 };
        assert!(l.unit(bk(1), r, Asker::Admitted, &mut d, &mut s));
        let first = opened(&mut l, &mut d, &mut s);
        assert_eq!(d.slots.in_flight(), 1, "the read holds a slot");
        s.out.clear();
        assert!(l.unit(bk(2), r, Asker::Admitted, &mut d, &mut s));
        assert!(s.out.is_empty(), "no slot free: the second read waits");
        assert_eq!(d.slots.queued(), 1);
        l.on_input(first.seq, Input::Read { token: first, result: Ok(vec![1]) }, &mut d, &mut s);
        assert_eq!(d.slots.in_flight(), 0, "a finished read frees its slot");
        assert_eq!(d.slots.next_waiter(), Some((GroupId(3), Lane::Units)));
        assert!(l.start_next(&mut d, &mut s));
        assert!(matches!(s.out[..], [Output::Read { file: FileId(7), .. }]));
        assert_eq!((d.slots.in_flight(), d.slots.queued()), (1, 0));
        assert!(!l.start_next(&mut d, &mut s), "nothing else waits");
        l.close_all(&mut d, &mut s);
        assert_eq!(d.slots.in_flight(), 0, "the end of the leadership frees its slots");
    }

    #[test]
    fn a_client_miss_is_refused_when_the_queue_is_full_and_admitted_reads_never_are() {
        let mut l = UnitLoads::new(GroupId(3));
        let mut s = sink();
        let mut d = DiskReads::new();
        d.slots = ReadSlots::new(1, 1);
        let r = SpanRead { file: file(9), offset: 0, len: 1 };
        assert!(l.unit(bk(1), r, Asker::Client, &mut d, &mut s), "a free slot");
        assert!(l.unit(bk(2), r, Asker::Client, &mut d, &mut s), "queued");
        assert!(!l.unit(bk(3), r, Asker::Client, &mut d, &mut s), "the queue is full: refused");
        assert!(!l.loading(bk(3).1), "a refused read is not asked");
        assert!(l.unit(bk(4), r, Asker::Admitted, &mut d, &mut s), "apply and steps under way are never refused");
        assert!(l.loading(bk(4).1));
        l.close_all(&mut d, &mut s);
        assert_eq!((d.slots.in_flight(), d.slots.queued()), (0, 0));
    }

    /// Closing unit loads on leadership loss must remove their queued entries
    /// from `ReadSlots` so a ghost entry cannot poison `enqueue` once
    /// `READ_QUEUE_WAIT_MS` elapses.
    #[test]
    fn closing_unit_loads_removes_their_queued_slot_entries() {
        let mut d = DiskReads::with_bounds(8, 2);
        let mut s = sink();
        assert!(d.slots.take(2));
        let mut l1 = UnitLoads::new(GroupId(1));
        let r = SpanRead { file: file(9), offset: 0, len: 1 };
        assert!(l1.unit(bk(1), r, Asker::Client, &mut d, &mut s));
        assert_eq!(d.slots.queued(), 1);
        l1.close_all(&mut d, &mut s);
        assert_eq!(d.slots.queued(), 0);
        s.now = Mono(0).plus_ms(crate::fds::READ_QUEUE_WAIT_MS);
        let mut l2 = UnitLoads::new(GroupId(2));
        assert!(l2.unit(bk(2), r, Asker::Client, &mut d, &mut s), "closed unit load poisoned ReadSlots::enqueue");
        assert_eq!(d.slots.queued(), 1);
    }

    /// Snapshot handles opened by `UnitLoads` must share `FdCache`'s bound so
    /// 300-1,000 led groups cannot accumulate unbounded snapshot FDs past
    /// `RLIMIT_NOFILE`.
    #[test]
    fn snapshot_handles_stay_bounded_by_fd_cache() {
        let mut l = UnitLoads::new(GroupId(3));
        let mut s = sink();
        let mut d = DiskReads::with_bounds(2, 8);
        for i in 1..=4u64 {
            let r = SpanRead { file: file(i), offset: 0, len: 2 };
            assert!(l.unit(bk(i), r, Asker::Admitted, &mut d, &mut s));
            let open = s.out.iter().rev().find_map(|o| matches!(o, Output::Open { .. }).then(|| token_of(o))).expect("open");
            assert!(l.on_input(open.seq, Input::Opened { token: open, result: Ok((FileId(10 + i), 8)) }, &mut d, &mut s).is_empty());
            let read = s.out.iter().rev().find_map(|o| matches!(o, Output::Read { .. }).then(|| token_of(o))).expect("read");
            let done = l.on_input(read.seq, Input::Read { token: read, result: Ok(vec![1, 2]) }, &mut d, &mut s);
            assert!(matches!(done[..], [Loaded::Done(..)]));
        }
        let closed = s.out.iter().filter(|o| matches!(o, Output::CloseFile { .. })).count();
        assert!(closed >= 2, "expected FdCache eviction of idle snapshot handles, got {closed} closes");
        assert!(d.fds.open_fds() <= 2, "open FDs {} exceeded FdCache bound 2", d.fds.open_fds());
    }

    /// `EMFILE`/`ENFILE` opening a snapshot file is a transient FD shortage:
    /// `UnitLoads` must shed idle `FdCache` handles and retry instead of
    /// returning `Loaded::Failed` (which terminates the engine).
    #[test]
    fn emfile_on_unit_open_sheds_fd_cache_instead_of_failing() {
        let mut l = UnitLoads::new(GroupId(3));
        let mut s = sink();
        let mut d = DiskReads::with_bounds(4, 8);
        // Put one idle handle into FdCache so `shed` can close it.
        d.fds.begin_open("snap/3/idle");
        let idle = d.fds.opened("snap/3/idle", FileId(1), false, &mut s.out);
        d.fds.unpin(idle, &mut s.out);
        s.out.clear();

        let r = SpanRead { file: file(9), offset: 0, len: 4 };
        assert!(l.unit(bk(2), r, Asker::Admitted, &mut d, &mut s));
        let open = token_of(&s.out[0]);
        s.out.clear();
        let done = l.on_input(open.seq, Input::Opened { token: open, result: Err(IoError::Os(24)) }, &mut d, &mut s);
        assert!(done.is_empty(), "EMFILE must not return Loaded::Failed: {done:?}");
        assert_eq!(d.fds.take_counts().fd_limit, 1, "FdCache::shed must be called on EMFILE");
        assert!(l.loading(bk(2).1), "unit load must remain pending for retry");
        // Retrying on the next tick re-opens and completes the read cleanly.
        s.out.clear();
        l.retry_opens(&mut d, &mut s);
        assert_eq!(s.out.len(), 1);
        let retry_open = token_of(&s.out[0]);
        s.out.clear();
        assert!(l.on_input(retry_open.seq, Input::Opened { token: retry_open, result: Ok((FileId(9), 8)) }, &mut d, &mut s).is_empty());
        let read = token_of(&s.out[0]);
        let done = l.on_input(read.seq, Input::Read { token: read, result: Ok(vec![1, 2, 3, 4]) }, &mut d, &mut s);
        assert_eq!(done, vec![Loaded::Done(LoadOf::Unit(bk(2)), r, vec![1, 2, 3, 4])]);
    }
}
