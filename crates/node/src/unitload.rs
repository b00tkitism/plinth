//! Reads a RAM cache's units (`Unit::EVICT`) back from the group's local
//! snapshot files: one read of a page span per unit, one open per file
//! (kept open while the leadership lasts). The whole snapshot's merge
//! reads go the same way.
//!
//! Costs: a unit already asked for is not asked again (O(1)); a read waits
//! only for its file's open; a finished read is one map removal.

use crate::files::{base_path, snap_path};
use crate::sink::IoSink;
use plinth_core::io::{tag, FileId, Input, Output};
use plinth_core::{FastMap, FastSet, GroupId, Key, VShardId};
use plinth_state::cache::{SnapFileId, SpanRead};
use plinth_state::store::BKey;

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

/// A read that finished.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Loaded {
    /// The bytes of `read`.
    Done(LoadOf, SpanRead, Vec<u8>),
    /// The file could not be opened or read: a bad local file.
    Failed(LoadOf, String),
}

/// The reads of one leadership.
pub(crate) struct UnitLoads {
    group: GroupId,
    /// Files opened, kept open.
    files: FastMap<SnapFileId, FileId>,
    /// Opens in flight: seq -> file.
    opening: FastMap<u64, SnapFileId>,
    /// Reads waiting for their file's open.
    parked: Vec<(LoadOf, SpanRead)>,
    /// Reads in flight: seq -> what.
    reads: FastMap<u64, (LoadOf, SpanRead)>,
    /// Units asked for and not back yet.
    units: FastSet<Key>,
    /// A whole-snapshot read is in flight.
    whole: bool,
    /// Vshard spans being read.
    spans: FastSet<VShardId>,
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
        Self { group, files: FastMap::default(), opening: FastMap::default(), parked: Vec::new(), reads: FastMap::default(), units: FastSet::default(), whole: false, spans: FastSet::default() }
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
        self.opening.contains_key(&seq) || self.reads.contains_key(&seq)
    }

    /// Read unit `k` back (`read` is where it is); nothing if it is being read.
    pub fn unit(&mut self, k: BKey, read: SpanRead, sink: &mut IoSink) {
        if self.units.insert(k.1) {
            self.start(LoadOf::Unit(k), read, sink);
        }
    }

    /// True if a unit of vshard `v` or its span is being read. O(units read).
    pub fn vshard_busy(&self, v: VShardId) -> bool {
        self.spans.contains(&v) || self.units.iter().any(|k| k.vshard() == v)
    }

    /// Read vshard `v`'s span of the base; nothing if it is being read.
    pub fn span(&mut self, v: VShardId, read: SpanRead, sink: &mut IoSink) {
        if self.spans.insert(v) {
            self.start(LoadOf::Span(v), read, sink);
        }
    }

    /// Read `read` for the running whole snapshot; nothing if one is in flight.
    pub fn whole(&mut self, read: SpanRead, sink: &mut IoSink) {
        if !self.whole {
            self.whole = true;
            self.start(LoadOf::Whole, read, sink);
        }
    }

    fn start(&mut self, what: LoadOf, read: SpanRead, sink: &mut IoSink) {
        if let Some(file) = self.files.get(&read.file) {
            let file = *file;
            self.read(file, what, read, sink);
            return;
        }
        if !self.opening.values().any(|f| *f == read.file) {
            let token = sink.token(tag::QUERY, self.group);
            sink.out.push(Output::Open { token, path: snap_file_path(self.group, read.file), create: false });
            self.opening.insert(token.seq, read.file);
        }
        self.parked.push((what, read));
    }

    fn read(&mut self, file: FileId, what: LoadOf, read: SpanRead, sink: &mut IoSink) {
        let token = sink.token(tag::QUERY, self.group);
        sink.out.push(Output::Read { token, file, offset: read.offset, len: read.len });
        self.reads.insert(token.seq, (what, read));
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
    pub fn on_input(&mut self, seq: u64, input: Input, sink: &mut IoSink) -> Vec<Loaded> {
        let mut out = Vec::new();
        match input {
            Input::Opened { result, .. } => {
                let Some(id) = self.opening.remove(&seq) else { return out };
                let (now, later): (Vec<_>, Vec<_>) = std::mem::take(&mut self.parked).into_iter().partition(|(_, r)| r.file == id);
                self.parked = later;
                match result {
                    Ok((file, _)) => {
                        self.files.insert(id, file);
                        for (what, read) in now {
                            self.read(file, what, read, sink);
                        }
                    }
                    Err(e) => {
                        for (what, _) in now {
                            self.ended(what);
                            out.push(Loaded::Failed(what, format!("opening {id:?}: {e:?}")));
                        }
                    }
                }
            }
            Input::Read { result, .. } => {
                let Some((what, read)) = self.reads.remove(&seq) else { return out };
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

    /// The leadership ended: close the files.
    pub fn close_all(&mut self, sink: &mut IoSink) {
        for (_, file) in self.files.drain() {
            sink.out.push(Output::CloseFile { file });
        }
        self.opening.clear();
        self.parked.clear();
        self.reads.clear();
        self.units.clear();
        self.spans.clear();
        self.whole = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
        let (a, b) = (SpanRead { file: file(9), offset: 0, len: 4 }, SpanRead { file: file(9), offset: 4, len: 2 });
        l.unit(bk(1), a, &mut s);
        l.unit(bk(2), b, &mut s);
        l.unit(bk(1), a, &mut s);
        assert_eq!(s.out.len(), 1, "one open, no second ask for unit 1");
        assert!(matches!(&s.out[0], Output::Open { path, .. } if path == &snap_path(GroupId(3), LogIndex(9))));
        let open = token_of(&s.out[0]);
        s.out.clear();
        assert!(l.on_input(open.seq, Input::Opened { token: open, result: Ok((FileId(7), 6)) }, &mut s).is_empty());
        assert_eq!(s.out.len(), 2);
        let r1 = token_of(&s.out[0]);
        let done = l.on_input(r1.seq, Input::Read { token: r1, result: Ok(vec![1, 2, 3, 4]) }, &mut s);
        assert_eq!(done, vec![Loaded::Done(LoadOf::Unit(bk(1)), a, vec![1, 2, 3, 4])]);
        assert!(!l.loading(bk(1).1) && l.loading(bk(2).1));
        // The file stays open: a later unit reads at once.
        s.out.clear();
        l.unit(bk(3), a, &mut s);
        assert!(matches!(s.out[..], [Output::Read { file: FileId(7), .. }]));
        l.close_all(&mut s);
        assert!(matches!(s.out.last(), Some(Output::CloseFile { file: FileId(7) })));
    }

    #[test]
    fn a_missing_file_or_a_short_read_fails_its_reads() {
        let mut l = UnitLoads::new(GroupId(3));
        let mut s = sink();
        let r = SpanRead { file: file(9), offset: 0, len: 4 };
        l.unit(bk(1), r, &mut s);
        l.whole(r, &mut s);
        let open = token_of(&s.out[0]);
        let failed = l.on_input(open.seq, Input::Opened { token: open, result: Err(IoError::NotFound) }, &mut s);
        assert_eq!(failed.len(), 2);
        assert!(failed.iter().all(|f| matches!(f, Loaded::Failed(..))));
        assert!(!l.loading(bk(1).1) && !l.whole_busy());
        s.out.clear();
        l.unit(bk(1), r, &mut s);
        let open = token_of(&s.out[0]);
        l.on_input(open.seq, Input::Opened { token: open, result: Ok((FileId(2), 4)) }, &mut s);
        let read = token_of(&s.out[1]);
        let short = l.on_input(read.seq, Input::Read { token: read, result: Ok(vec![1]) }, &mut s);
        assert!(matches!(short[..], [Loaded::Failed(LoadOf::Unit(_), _)]));
    }
}
