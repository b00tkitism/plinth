//! kvtest's probe mode (`KvMode::PROBE`, tests of the RAM cache only):
//! every leader step of the chosen paths that may read units does, so a
//! step the node runs before the unit is back in RAM is counted
//! (`Units::cache_violations`).
//!
//! - Writes, reads and deliveries first read one byte of [`PROBE_PATH`],
//!   then continue and read their unit.
//! - The keys of the last [`WATCH_MAX`] applied writes are watched: timers
//!   (`Pace::Tick` and `Pace::Pass`, kind 0) and cold jobs read them; each
//!   timer reads [`PROBE_PATH`] and reads its unit again after it.
//!
//! Nothing here changes a reply or a command: a probe only looks.

use crate::{KvItem, KvMode, KvOf, KvRequest, StateOf};
use plinth_core::engine::{StreamEntry, TimerId};
use plinth_core::{Key, StreamKey};
use plinth_state::store::bkey;
use plinth_state::{Continuation, FileRead, FileRef};

/// Probe path: the steps after a file read (a write's prepare, a read's
/// query, a delivery's prepare).
pub const CONT: u8 = 1;
/// Probe path: timers (`due`) and their steps after a file read.
pub const DUE: u8 = 2;
/// Probe path: cold jobs (`cold_jobs_due`).
pub const COLD: u8 = 4;
/// Every probe path.
pub const ALL: u8 = CONT | DUE | COLD;

/// The file a probe reads (the test puts it on every disk).
pub const PROBE_PATH: &str = "kvprobe";

/// Keys of applied writes the probe's timers and cold jobs read.
pub const WATCH_MAX: usize = 8;

/// A probe's step, waiting for its read of [`PROBE_PATH`].
#[derive(Debug)]
pub enum KvCont {
    /// A write's prepare.
    Prepare(KvRequest),
    /// A read of a key.
    Query(Key),
    /// A delivery's prepare.
    Delivery(StreamKey, StreamEntry<KvItem>),
    /// A timer of a watched key.
    Due(Key),
}

/// The probe's one read.
pub(crate) fn probe_read() -> Vec<FileRead> {
    vec![FileRead { file: FileRef::Named(PROBE_PATH), offset: 0, len: 1, keep: false }]
}

/// The continuation of `cont`.
pub(crate) fn cont<M: KvMode>(c: KvCont) -> Continuation<KvOf<M>> {
    Continuation { inner: c }
}

/// The probe's timer of key `k`.
pub(crate) fn timer(k: Key) -> TimerId {
    TimerId { key: k, kind: 0, id: 0 }
}

/// Read unit `k` (a step out of RAM counts a violation).
pub(crate) fn look<M: KvMode>(state: &StateOf<M>, k: Key) {
    let _ = state.sh.units.get(&bkey(k));
}

/// Watch key `k`, written now: the newest first, each once.
pub(crate) fn watch<M: KvMode>(eng: &mut KvOf<M>, k: Key) {
    eng.watch.retain(|w| *w != k);
    eng.watch.insert(0, k);
    eng.watch.truncate(WATCH_MAX);
}

/// The keys `cont` reads when it continues.
pub(crate) fn cont_keys(c: &KvCont, mut f: impl FnMut(Key)) {
    match c {
        KvCont::Prepare(req) => <KvOf<crate::Ram> as plinth_state::hooks::ShellEngine>::request_touches(req, f),
        KvCont::Query(k) | KvCont::Due(k) => f(*k),
        KvCont::Delivery(_, e) => f(e.key),
    }
}
