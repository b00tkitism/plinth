//! The helper's IO jobs: upload + verify, the start-up upload sweep,
//! fetch, snapshot merge, cleanup, reindex, keeper downloads, the
//! cold archive and the leader's GC of dead block files. Each is a plain async function over an
//! [`ObjectStore`], so tests run them against [`crate::store::MemStore`].

use crate::core::{FetchJob, Reindexed, UploadJob, UploadWhat};
use crate::files::{
    closed_segment, export_prefix, file_crc, local_path, object_key, object_prefix, parse_object_key, parse_side_key, parse_snap_name, parse_warm_name, publish,
    resolve, side_index_prefix, sync_dir, tmp_path, write_synced, Kind,
};
use crate::heal::Gap;
use crate::store::{lock, unix_ms, verifies, Downloaded, ForPass, ObjectMeta, ObjectStore, StoreError};
use plinth_core::cmd::{KeyMerge, ObjectRef, PagesFreed, RunFile, RunRef};
use plinth_core::control::{BlockLimits, GroupStatus, Role, Uploaded};
use plinth_core::engine::{BlockDone, EngineFiles};
use plinth_core::{DcId, Key, GroupId, LogIndex, LogTime};
use plinth_core::cold::FileId;
use plinth_state::warm::{follows, segment_path, SEG_HEAD_BYTES};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::{watch, AcquireError, Semaphore, SemaphorePermit};

/// Retry delays of a failing store.
#[derive(Clone, Copy, Debug)]
pub struct Backoff {
    /// First delay.
    pub min: Duration,
    /// Largest delay.
    pub max: Duration,
}

impl Backoff {
    pub(crate) fn delay(&self, attempt: u32) -> Duration {
        self.min.saturating_mul(1u32 << attempt.min(16)).min(self.max)
    }
}

/// Upload one job's file to its store and verify it (HEAD: length and CRC
/// metadata), retrying store errors with backoff until it works (a full
/// queue stops new ones); a local file that is missing, differs from what
/// the engine announced or is replaced meanwhile is an error at once. Rules by kind
/// ([`PutRule`]): a warm segment must be closed, and segments, snapshots
/// and bases are never overwritten. `slots` are the store's upload slots:
/// one is held while reading and sending, never while waiting to retry.
pub async fn upload<'a, S: ObjectStore>(store: &S, data_dir: &str, job: &UploadJob, backoff: Backoff, slots: impl Into<Slots<'a>>) -> Result<(u64, u32), String> {
    upload_file(store, data_dir, &job.path, &job.key, job.expect, put_rule(&job.what), backoff, slots.into()).await
}

/// The upload slots of a store that one upload may take.
#[derive(Clone, Copy)]
pub struct Slots<'a> {
    /// Those of every upload.
    pub all: &'a Semaphore,
    /// Those kept for moves (`UploadJob::of_move`).
    pub of_moves: Option<MoveSlots<'a>>,
}

/// The slots of a store kept for what moves wait for. An upload of `group` may
/// take one while a move takes from that group.
#[derive(Clone, Copy)]
pub struct MoveSlots<'a> {
    /// The slots.
    pub slots: &'a Semaphore,
    /// The group of the upload.
    pub group: GroupId,
    /// The groups that moves take from now (`Core::moving`).
    pub moving: &'a watch::Receiver<BTreeSet<GroupId>>,
}

impl<'a> From<&'a Semaphore> for Slots<'a> {
    fn from(all: &'a Semaphore) -> Self {
        Self { all, of_moves: None }
    }
}

impl<'a> Slots<'a> {
    /// Wait for a slot.
    async fn take(self) -> Result<SemaphorePermit<'a>, String> {
        let slot = tokio::select! {
            biased;
            slot = self.all.acquire() => slot,
            slot = self.take_of_moves() => slot,
        };
        slot.map_err(|_| "upload slots closed".to_string())
    }

    /// Wait for a slot kept for moves, and first for a move that takes from the
    /// group: it may begin while the upload waits.
    async fn take_of_moves(self) -> Result<SemaphorePermit<'a>, AcquireError> {
        let Some(MoveSlots { slots, group, moving }) = self.of_moves else { return std::future::pending().await };
        if moving.clone().wait_for(|groups| groups.contains(&group)).await.is_err() {
            // The helper ends.
            return std::future::pending().await;
        }
        slots.acquire().await
    }
}

/// How an object may be written to S3.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PutRule {
    /// Written, or replaced if it differs (GC's floor and dead lists).
    Replace,
    /// Written whatever is there: the metadata of a damaged object still
    /// match.
    Rewrite,
    /// Created once: an existing object must be identical, else nothing is
    /// written and the upload fails with an alarm. Snapshots, bases and
    /// exports (named by their contents).
    CreateOnly,
    /// A warm segment: closed (valid trailer) and created once. An open or
    /// partial segment is never uploaded.
    Segment,
}

/// The rule for what a job uploads.
pub fn put_rule(what: &UploadWhat) -> PutRule {
    match what {
        UploadWhat::Engine(Uploaded::Warm { .. }) => PutRule::Segment,
        UploadWhat::Engine(Uploaded::Snapshot { .. } | Uploaded::Side { .. } | Uploaded::Export { .. }) | UploadWhat::Base(_) | UploadWhat::Block => PutRule::CreateOnly,
    }
}

/// [`upload`] of the file at `rel` under `key`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn upload_file<S: ObjectStore>(
    store: &S,
    data_dir: &str,
    rel: &str,
    key: &str,
    expect: Option<(u64, u32)>,
    rule: PutRule,
    backoff: Backoff,
    slots: Slots<'_>,
) -> Result<(u64, u32), String> {
    upload_path(store, &resolve(data_dir, rel)?, rel, key, expect, rule, backoff, slots).await
}

/// [`upload_file`] of the file at `path`; `rel` names it in messages.
#[allow(clippy::too_many_arguments)]
async fn upload_path<S: ObjectStore>(
    store: &S,
    path: &Path,
    rel: &str,
    key: &str,
    expect: Option<(u64, u32)>,
    rule: PutRule,
    backoff: Backoff,
    slots: Slots<'_>,
) -> Result<(u64, u32), String> {
    let path = path.to_path_buf();
    let slot = slots.take().await?;
    let (file, len, crc) = match local_file(&path, rel, expect, rule).await {
        Ok(f) => f,
        // Our copy is no use, but another member's may be stored: GC removes
        // a segment every store has (`archive`), also one a new leader hands
        // out again, and a read copy that starts over writes its segments
        // again. The engine asks until it hears that the store has it, and
        // holds the group's snapshots, so its trims, back until then.
        Err(e) => {
            let stored = store.head(key).await.map_err(|h| format!("{e}; head {key}: {h}"))?;
            return match expect {
                Some((len, crc)) => verifies(stored, len, crc).then_some((len, crc)).ok_or(e),
                // Damaged here before this engine knew its sum: a stored
                // segment was whole and closed when it was stored.
                None if rule == PutRule::Segment => stored.and_then(|m| Some((m.len, m.crc?))).ok_or(e),
                None => Err(e),
            };
        }
    };
    let mut attempt = 0;
    // The slot taken to read the file serves the first attempt.
    let mut first = Some(slot);
    loop {
        let put = {
            let _slot = match first.take() {
                Some(s) => s,
                None => {
                    let s = slots.take().await?;
                    // A unit's next export takes the place of the last one:
                    // its bytes must not go out under this one's key. If GC
                    // (`archive`) removed a file after another path already
                    // stored the exact same bytes, verify via HEAD instead of
                    // failing (never for `PutRule::Rewrite`, whose damaged
                    // target carries matching metadata).
                    if file_id(&path).await.ok() != Some(file) {
                        if rule != PutRule::Rewrite && store.head(key).await.is_ok_and(|stored| verifies(stored, len, crc)) {
                            return Ok((len, crc));
                        }
                        return Err(format!("{rel} was removed or replaced during its upload"));
                    }
                    s
                }
            };
            put_and_verify(store, key, &path, len, crc, rule).await
        };
        match put {
            Ok(Put::Done) => return Ok((len, crc)),
            Ok(Put::Differs(m)) => {
                let e = format!(
                    "ALARM: {key} already exists with other contents (len {} crc {:?}; ours {rel}: len {len} crc {crc}); not overwritten",
                    m.len, m.crc
                );
                eprintln!("plinth-helper: {e}");
                return Err(e);
            }
            Ok(Put::NotVisible) => eprintln!("plinth-helper: {key} did not verify after upload, retrying"),
            Err(e) => eprintln!("plinth-helper: upload {key}: {e}"),
        }
        // A failing store waits without a slot: the store's other jobs
        // still get theirs.
        tokio::time::sleep(backoff.delay(attempt)).await;
        attempt = attempt.saturating_add(1);
    }
}

/// The file at `path`, if it is what the engine announced (`expect`) and,
/// a segment, closed: its `file_id`, length and CRC.
async fn local_file(path: &Path, rel: &str, expect: Option<(u64, u32)>, rule: PutRule) -> Result<((u64, i64, i64, u64), u64, u32), String> {
    let file = file_id(path).await.map_err(|e| format!("read {rel}: {e}"))?;
    // One read of the file: a segment's check yields its CRC too.
    let (len, crc) = if rule == PutRule::Segment {
        let closed = closed_segment(path).await.map_err(|e| format!("read {rel}: {e}"))?;
        let not_closed = || format!("{rel} is not a closed segment (no valid trailer): an open or partial segment is never uploaded");
        closed.map(|c| (c.len, c.crc)).ok_or_else(not_closed)?
    } else {
        file_crc(path).await.map_err(|e| format!("read {rel}: {e}"))?
    };
    match expect {
        Some(e) if e != (len, crc) => Err(format!("{rel} has len/crc {len}/{crc}, engine said {}/{}", e.0, e.1)),
        _ => Ok((file, len, crc)),
    }
}

/// What tells the file at `path` from one renamed over it: its inode, time
/// of last write (seconds, nanoseconds) and length.
async fn file_id(path: &Path) -> std::io::Result<(u64, i64, i64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let m = tokio::fs::metadata(path).await?;
    Ok((m.ino(), m.mtime(), m.mtime_nsec(), m.len()))
}

/// Result of one put attempt.
pub(crate) enum Put {
    /// The store holds exactly our bytes (length and CRC metadata).
    Done,
    /// A create-only object exists with other contents.
    Differs(ObjectMeta),
    /// Not (yet) visible after the put: retry.
    NotVisible,
}

pub(crate) async fn put_and_verify<S: ObjectStore>(store: &S, key: &str, path: &Path, len: u64, crc: u32, rule: PutRule) -> Result<Put, StoreError> {
    let create_only = matches!(rule, PutRule::CreateOnly | PutRule::Segment);
    let there = if rule == PutRule::Rewrite { None } else { store.head(key).await? };
    // Already there from an earlier attempt or helper run: nothing to send.
    match there {
        Some(m) if verifies(Some(m), len, crc) => return Ok(Put::Done),
        Some(m) if create_only => return Ok(Put::Differs(m)),
        _ => {}
    }
    store.put_file(key, path, len, crc, create_only).await?;
    Ok(match store.head(key).await? {
        Some(m) if verifies(Some(m), len, crc) => Put::Done,
        // Another writer created it between our HEAD and our put.
        Some(m) if create_only => Put::Differs(m),
        _ => Put::NotVisible,
    })
}

/// The names in the directory `rel`; none if there is no such directory. One
/// that cannot be read is an error: what it holds may be the last copy.
fn names_in(data_dir: &str, rel: &str) -> Result<Vec<String>, String> {
    let failed = |e: std::io::Error| format!("{rel}: {e}");
    let entries = match std::fs::read_dir(Path::new(data_dir).join(rel)) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(failed(e)),
    };
    let names = entries.map(|e| Ok(e.map_err(failed)?.file_name().into_string().ok()));
    names.filter_map(Result::transpose).collect()
}

/// Every snapshot (delta and base) and warm file of `group` here, as (group,
/// kind, index), sorted.
pub(crate) fn group_files(data_dir: &str, group: GroupId) -> Result<Vec<(GroupId, Kind, LogIndex)>, String> {
    let mut out = Vec::new();
    for name in names_in(data_dir, &format!("snap/{}", group.0))? {
        out.extend(parse_snap_name(&name).map(|(kind, index)| (group, kind, index)));
    }
    for name in names_in(data_dir, &format!("warm/{}", group.0))? {
        out.extend(parse_warm_name(&name).map(|index| (group, Kind::Warm, index)));
    }
    out.sort();
    Ok(out)
}

/// [`group_files`] of every group, sorted. What cannot be read is logged and
/// left out: the other groups' files do not wait for it.
pub(crate) fn local_files(data_dir: &str) -> Vec<(GroupId, Kind, LogIndex)> {
    let unread = |e: String| eprintln!("plinth-helper: ALARM: not read: {e}");
    let mut groups = BTreeSet::new();
    for top in ["snap", "warm"] {
        let names = names_in(data_dir, top).map_err(unread).unwrap_or_default();
        groups.extend(names.iter().filter_map(|name| name.parse().ok().map(GroupId)));
    }
    let mut out: Vec<_> = groups.into_iter().filter_map(|group| group_files(data_dir, group).map_err(unread).ok()).flatten().collect();
    out.sort();
    out
}

/// The block files of `group` here.
pub(crate) fn local_blocks(data_dir: &str, group: GroupId) -> Result<Vec<FileId>, String> {
    let dir = format!("runs/{}", group.0);
    Ok(names_in(data_dir, &dir)?.iter().filter_map(|name| FileId::parse(&format!("{dir}/{name}"))).collect())
}

/// True if `store` holds a verified copy under its key. A store
/// error counts as "not held": the upload then retries until it works.
async fn held<S: ObjectStore>(store: &S, group: GroupId, kind: Kind, index: LogIndex, len: u64, crc: u32) -> bool {
    if let Ok(meta) = store.head(&object_key(group, kind, index)).await {
        if verifies(meta, len, crc) {
            return true;
        }
    }
    false
}

/// True if `store` has an object for this segment under its key.
/// Only closed segments are uploaded and never overwritten, so any object
/// there is the complete segment. A store error counts as "no".
async fn present<S: ObjectStore>(store: &S, group: GroupId, index: LogIndex) -> bool {
    if let Ok(Some(_)) = store.head(&object_key(group, Kind::Warm, index)).await {
        return true;
    }
    false
}

/// Outcome of [`upload_sweep_report`] / [`sweep_files_report`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct SweepReport {
    /// Number of files uploaded across all swept stores.
    pub uploaded: usize,
    /// Per store (indexed like `stores`): non-open local warm segments the
    /// store still lacked after the sweep.
    pub lacking_warm: Vec<BTreeSet<(GroupId, LogIndex)>>,
    /// Per store (indexed like `stores`): snapshot side parts the store still
    /// lacked after the sweep.
    pub missing_sides: Vec<BTreeSet<(GroupId, LogIndex)>>,
}

/// Filter out segments in `open` that already carry a complete closed trailer
/// (`MSWE`) on disk: once sealed, the engine never appends to them again, so
/// startup `upload_sweep` must upload them rather than skipping them behind
/// the filename-only [`open_segments`] heuristic.
async fn still_open_segments(data_dir: &str, mut open: BTreeMap<GroupId, LogIndex>) -> BTreeMap<GroupId, LogIndex> {
    let mut closed = Vec::new();
    for (&group, &index) in &open {
        let rel = local_path(group, Kind::Warm, index);
        if let Ok(path) = resolve(data_dir, &rel) {
            if matches!(closed_segment(&path).await, Ok(Some(_))) {
                closed.push(group);
            }
        }
    }
    for group in closed {
        open.remove(&group);
    }
    open
}

/// Once at helper start: upload every local file a store (home or backup)
/// lacks, so a file whose upload an engine or helper restart cut short
/// still reaches S3. Rules:
/// - warm segments first, and only closed ones: an open or partial segment
///   (a crashed leader's) is never uploaded, and one that the engine may
///   still write (unsealed newest segment) is skipped;
/// - nothing is overwritten: an object with other contents is an alarm;
/// - a snapshot or base at index I goes to a store only once that store
///   has every local segment at or below I (a snapshot never points
///   at a segment S3 lacks).
/// - nor do the snapshot files below a store's first base: it deleted them
///   (`prune_stored`), and that base serves whoever asks for one;
/// - nor does one whose side part is lost, while that still counts
///   (`side_is_over`): a restore would find it, and no part.
///
/// No `Verified` is sent: the engine re-announces unverified files after
/// `Hello` and those uploads find the object already there. Returns how
/// many uploads were made.
pub async fn upload_sweep<F: EngineFiles, S: ObjectStore>(stores: &[Arc<S>], data_dir: &str, backoff: Backoff, slots: &[Semaphore]) -> usize {
    upload_sweep_report::<F, S>(stores, data_dir, backoff, slots).await.uploaded
}

/// [`upload_sweep`], also reporting per-store non-open warm segments and side
/// parts that the store still lacked after the sweep.
pub(crate) async fn upload_sweep_report<F: EngineFiles, S: ObjectStore>(stores: &[Arc<S>], data_dir: &str, backoff: Backoff, slots: &[Semaphore]) -> SweepReport {
    let files = local_files(data_dir);
    let open = still_open_segments(data_dir, open_segments(&files)).await;
    sweep_files_report::<F, S>(stores, data_dir, &files, &open, backoff, slots).await
}

/// [`upload_sweep`] of the local files `files`; `open` are the segments
/// that may still be open ([`open_segments`]).
pub(crate) async fn sweep_files<F: EngineFiles, S: ObjectStore>(
    stores: &[Arc<S>],
    data_dir: &str,
    files: &[(GroupId, Kind, LogIndex)],
    open: &BTreeMap<GroupId, LogIndex>,
    backoff: Backoff,
    slots: &[Semaphore],
) -> usize {
    sweep_files_report::<F, S>(stores, data_dir, files, open, backoff, slots).await.uploaded
}

/// [`sweep_files`], returning the full [`SweepReport`].
async fn sweep_files_report<F: EngineFiles, S: ObjectStore>(
    stores: &[Arc<S>],
    data_dir: &str,
    files: &[(GroupId, Kind, LogIndex)],
    open: &BTreeMap<GroupId, LogIndex>,
    backoff: Backoff,
    slots: &[Semaphore],
) -> SweepReport {
    let mut n = 0;
    // Per store: all local segments it lacks after the warm pass, and the
    // non-open subset reported to `Core` for backup upload gating.
    let mut lacking: Vec<BTreeSet<(GroupId, LogIndex)>> = vec![BTreeSet::new(); stores.len()];
    let mut lacking_closed: Vec<BTreeSet<(GroupId, LogIndex)>> = vec![BTreeSet::new(); stores.len()];
    for &(group, _, index) in files.iter().filter(|(_, k, _)| *k == Kind::Warm) {
        // The file is read once for every store.
        let mut sum = None;
        let is_open = open.get(&group) == Some(&index);
        for (i, store) in stores.iter().enumerate() {
            if !is_open && sweep_one::<F, S>(store.as_ref(), i, data_dir, (group, Kind::Warm, index), &mut sum, backoff, slots).await == Swept::Uploaded {
                n += 1;
            }
            if !present(store.as_ref(), group, index).await {
                lacking[i].insert((group, index));
                if !is_open {
                    lacking_closed[i].insert((group, index));
                }
            }
        }
    }
    // A snapshot's side part goes first, and a snapshot whose local part
    // did not reach a store is not swept there, nor one whose part is
    // neither here nor there (S3 never holds a snapshot without its part).
    let mut snaps: Vec<(GroupId, LogIndex, bool, Kind)> =
        files.iter().filter(|(_, k, _)| *k != Kind::Warm).map(|&(g, k, i)| (g, i, k != Kind::Sec, k)).collect();
    snaps.sort();
    let mut parts_failed: BTreeSet<(usize, GroupId, LogIndex)> = BTreeSet::new();
    let mut missing_sides: Vec<BTreeSet<(GroupId, LogIndex)>> = vec![BTreeSet::new(); stores.len()];
    let parts: BTreeSet<(GroupId, LogIndex)> = files.iter().filter(|(_, k, _)| *k == Kind::Sec).map(|&(g, _, i)| (g, i)).collect();
    let now = LogTime(unix_ms().unwrap_or(0));
    // Per store: its first base of the group at hand (an error: none).
    let (mut at_hand, mut first_base) = (None, vec![None; stores.len()]);
    for (group, index, _, kind) in snaps {
        if at_hand.replace(group) != Some(group) {
            for (store, first) in stores.iter().zip(&mut first_base) {
                *first = first_at(store.as_ref(), group, Kind::Base, LogIndex(0)).await.unwrap_or_default();
            }
        }
        let mut sum = None;
        for (i, store) in stores.iter().enumerate() {
            if first_base[i].is_some_and(|b| index < b) {
                continue;
            }
            if kind != Kind::Sec {
                if let Some((_, seg)) = lacking[i].range((group, LogIndex(0))..=(group, index)).next() {
                    eprintln!("plinth-helper: {kind:?} {} of group {} not swept to the store of DC {}: segment {} is not there", index.0, group.0, store.dc().0, seg.0);
                    continue;
                }
            }
            if kind != Kind::Sec
                && parts_failed.contains(&(i, group, index))
                && !matches!(stored_side(store.as_ref(), group, index).await, Ok(Some(_)))
            {
                eprintln!("plinth-helper: snapshot {} of group {} not swept to the store of DC {}: its side part is not there", index.0, group.0, store.dc().0);
                missing_sides[i].insert((group, index));
                continue;
            }
            if kind != Kind::Sec && !parts.contains(&(group, index)) && !side_stored(store.as_ref(), data_dir, group, index, now).await {
                eprintln!("plinth-helper: snapshot {} of group {} not swept to the store of DC {}: its side part is lost", index.0, group.0, store.dc().0);
                missing_sides[i].insert((group, index));
                continue;
            }
            match sweep_one::<F, S>(store.as_ref(), i, data_dir, (group, kind, index), &mut sum, backoff, slots).await {
                Swept::Uploaded => n += 1,
                Swept::Held => {}
                Swept::Failed if kind == Kind::Sec => {
                    parts_failed.insert((i, group, index));
                    if !matches!(stored_side(store.as_ref(), group, index).await, Ok(Some(_))) {
                        missing_sides[i].insert((group, index));
                    }
                }
                Swept::Failed => {}
            }
        }
    }
    SweepReport { uploaded: n, lacking_warm: lacking_closed, missing_sides }
}

/// Whether `store` has the side part of `group`'s snapshot at `index`, or
/// needs none at `now`.
async fn side_stored<S: ObjectStore>(store: &S, data_dir: &str, group: GroupId, index: LogIndex, now: LogTime) -> bool {
    match stored_side(store, group, index).await {
        Ok(Some(_)) => true,
        Ok(None) => tokio::task::block_in_place(|| local_side_is_over(data_dir, group, index, now)),
        Err(_) => false,
    }
}

/// What [`sweep_one`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Swept {
    /// The store held it already (or the file is gone).
    Held,
    /// Uploaded now.
    Uploaded,
    /// Not uploaded (logged).
    Failed,
}

/// Upload one local file to store `i` unless it already holds it;
/// failures are logged (the engine re-announces). `sum` carries the file's
/// length and CRC between the stores: read once. A side part is named by
/// its snapshot's log time, read from the part itself.
#[allow(clippy::too_many_arguments)]
async fn sweep_one<F: EngineFiles, S: ObjectStore>(
    store: &S,
    i: usize,
    data_dir: &str,
    (group, kind, index): (GroupId, Kind, LogIndex),
    sum: &mut Option<(u64, u32)>,
    backoff: Backoff,
    slots: &[Semaphore],
) -> Swept {
    let Some(slots) = slots.get(i) else { return Swept::Failed };
    let rel = local_path(group, kind, index);
    let Ok(path) = resolve(data_dir, &rel) else { return Swept::Failed };
    let (len, crc) = match *sum {
        Some(v) => v,
        None => {
            // Gone meanwhile (cleanup, archive): nothing to do, except a side
            // part whose absence must keep its snapshot and base from going.
            let Ok(v) = file_crc(&path).await else { return if kind == Kind::Sec { Swept::Failed } else { Swept::Held } };
            *sum = Some(v);
            v
        }
    };
    let (what, key) = match kind {
        Kind::Snap => (UploadWhat::Engine(Uploaded::Snapshot { index }), object_key(group, kind, index)),
        Kind::Warm => (UploadWhat::Engine(Uploaded::Warm { index }), object_key(group, kind, index)),
        Kind::Base => (UploadWhat::Base(index), object_key(group, kind, index)),
        Kind::Sec => {
            let time = tokio::task::block_in_place(|| {
                std::fs::File::open(&path).and_then(|f| F::verify_side(&mut std::io::BufReader::new(f)))
            });
            match time {
                Ok((_, time)) => (UploadWhat::Engine(Uploaded::Side { index, time }), crate::files::side_key(group, index, time)),
                Err(e) => {
                    eprintln!("plinth-helper: ALARM: side part {rel} is damaged, not uploaded: {e}");
                    return Swept::Failed;
                }
            }
        }
    };
    let have = if kind == Kind::Sec {
        store.head(&key).await.is_ok_and(|m| verifies(m, len, crc))
    } else {
        held(store, group, kind, index, len, crc).await
    };
    if have {
        return Swept::Held;
    }
    if matches!(kind, Kind::Snap | Kind::Base) && !crate::heal::snapshot_is_whole::<F>(data_dir, &rel).await {
        eprintln!("plinth-helper: ALARM: {rel} is damaged, not uploaded");
        return Swept::Failed;
    }
    let job = UploadJob { group, what, path: rel.clone(), expect: Some((len, crc)), key, store: i, of_move: false };
    match upload(store, data_dir, &job, backoff, slots).await {
        Ok(_) => Swept::Uploaded,
        Err(e) => {
            eprintln!("plinth-helper: upload of {rel}: {e}");
            Swept::Failed
        }
    }
}

/// [`fetch`] from this DC's `stores`, and from those of other DCs (read only)
/// if that failed: a key moved home from another DC may keep naming records in
/// files that only that DC's S3 holds. `others` finds them, and is waited for
/// only then. An unreachable one is an error like any other: the engine
/// answers the read `RETRY_LATER` and asks again.
pub async fn fetch_from_any_dc<S: ObjectStore>(
    stores: &[Arc<S>],
    others: impl Future<Output = Vec<Arc<S>>>,
    data_dir: &str,
    job: &FetchJob,
) -> Result<(String, Option<LogIndex>), FetchFailed> {
    let failed = match fetch(stores, data_dir, job).await {
        Err(e) => e,
        found => return found,
    };
    let others = others.await;
    if others.is_empty() {
        return Err(failed);
    }
    match fetch(&others, data_dir, job).await {
        Err(FetchFailed::Missing(_)) => Err(failed),
        Err(e) => Err(failed.or(e)),
        found => found,
    }
}

/// Find the object of a fetch in one of `stores`, download it, check its CRC
/// and put it at `fetch/<request>`. Returns that relative path, and for a
/// snapshot the index its base covers ([`fetch_base`]).
pub async fn fetch<S: ObjectStore>(stores: &[Arc<S>], data_dir: &str, job: &FetchJob) -> Result<(String, Option<LogIndex>), FetchFailed> {
    if let Some((group, needed)) = job.base {
        let (rel, covers) = fetch_base(stores, data_dir, job.request, group, needed).await?;
        return Ok((rel, Some(covers)));
    }
    if let Some((group, index)) = job.side {
        let now = LogTime(unix_ms().unwrap_or(0));
        return Ok((fetch_side(stores, data_dir, job.request, (group, index), now).await?, None));
    }
    let keys = &job.keys;
    let rel = format!("fetch/{}", job.request);
    let mut last = FetchFailed::Missing(format!("none of {keys:?} found"));
    for key in keys {
        for store in stores {
            match download_verified(store.as_ref(), data_dir, key, &rel, job.expect).await {
                Ok(true) => return Ok((rel, None)),
                Ok(false) => {}
                Err(e) => last = last.or(e),
            }
        }
    }
    Err(last)
}

/// Why a file was not fetched.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FetchFailed {
    /// Every store answered, and none has it (or all it is made of).
    Missing(String),
    /// The bytes of the object `key` are not those its uploader sent.
    Damaged {
        /// Its S3 key.
        key: String,
        /// What is wrong.
        why: String,
    },
    /// The local file could not be read for lack of descriptors or memory:
    /// nothing says it is damaged.
    NotChecked(String),
    /// Anything else.
    Failed(String),
}

impl FetchFailed {
    /// This failure in one store and `next` in another: a damaged object
    /// counts most, as asking the members mends it.
    pub(crate) fn or(self, next: Self) -> Self {
        match self {
            Self::Damaged { .. } => self,
            _ => next,
        }
    }

    /// The object `key`, downloaded as `d`, is damaged.
    fn damaged(key: &str, d: &Downloaded) -> Self {
        let why = format!("{key} in S3 is damaged: its CRC {} does not match {:?}", d.crc, d.meta_crc);
        eprintln!("plinth-helper: ALARM: {why}");
        Self::Damaged { key: key.to_string(), why }
    }
}

impl From<String> for FetchFailed {
    fn from(why: String) -> Self {
        Self::Failed(why)
    }
}

impl std::fmt::Display for FetchFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (Self::Missing(why) | Self::Damaged { why, .. } | Self::NotChecked(why) | Self::Failed(why)) = self;
        f.write_str(why)
    }
}

impl From<FetchFailed> for String {
    fn from(e: FetchFailed) -> Self {
        e.to_string()
    }
}

/// A fetched file is removed this long after its download. The engine
/// opens it within a round, or renames it, and reads on through the open
/// handle; one still not opened by then is fetched again. Every fetch has its
/// own request id, so nothing refers to the file after its first open.
const FETCHED_KEEP: Duration = Duration::from_secs(300);

/// A file the engine began (`*.tmp`) goes this long after its last write. It
/// is written without a pause, and one that failed the engine removes: a crash
/// left this one. (If not, its rename fails, and the engine writes it again.)
const UNFINISHED_KEEP: Duration = Duration::from_secs(600);

/// An export goes this long after it was written. Only its upload reads it:
/// whoever needs it later reads S3's copy. A move that still waits for the
/// upload gives up within minutes, and its next step writes a new export.
const EXPORT_KEEP: Duration = Duration::from_secs(3_600);

/// Remove the files that no group's state names once nobody can still want
/// them: fetched files, exports, files that a crash left unfinished, and a
/// base's sidecar without its base. Blocking: lists every group's snapshots.
/// Returns what failed.
pub fn clean_leftovers(data_dir: &str, now: SystemTime) -> Vec<String> {
    let root = Path::new(data_dir);
    let unfinished = |name: &str| name.ends_with(".tmp").then_some(UNFINISHED_KEEP);
    let mut done = vec![
        remove_old(&root.join("fetch"), now, |_| Some(FETCHED_KEEP)),
        remove_old(&root.join("move"), now, |name| unfinished(name).or(Some(EXPORT_KEEP))),
    ];
    for group in std::fs::read_dir(root.join("snap")).into_iter().flatten().flatten() {
        let dir = group.path();
        let lone = |name: &str| name.strip_suffix(".pidx").is_some_and(|base| !dir.join(base).exists());
        done.push(remove_old(&dir, now, |name| unfinished(name).or(lone(name).then_some(UNFINISHED_KEEP))));
    }
    done.into_iter().filter_map(Result::err).collect()
}

/// Remove the files in `dir` that were last written at least as long ago as
/// `keep` says for their name (`None`: they stay).
fn remove_old(dir: &Path, now: SystemTime, keep: impl Fn(&str) -> Option<Duration>) -> Result<(), String> {
    use std::io::ErrorKind::NotFound;
    let failed = |e: std::io::Error| format!("{}: {e}", dir.display());
    let entries = match std::fs::read_dir(dir) {
        Err(e) if e.kind() == NotFound => return Ok(()),
        r => r.map_err(failed)?,
    };
    for e in entries {
        let e = e.map_err(failed)?;
        let Some(keep) = e.file_name().to_str().and_then(&keep) else { continue };
        // The engine renames and removes files too: one gone meanwhile is fine.
        let Ok(written) = e.metadata().and_then(|m| m.modified()) else { continue };
        if now.duration_since(written).is_ok_and(|age| age >= keep) {
            match std::fs::remove_file(e.path()) {
                Err(e) if e.kind() != NotFound => return Err(failed(e)),
                _ => {}
            }
        }
    }
    Ok(())
}

/// A side part lives on until a verified newer one of its group is this
/// much log time younger (8 days). By then every entry
/// in it is acknowledged or dropped by the 7-day rule.
pub const SIDE_PART_KEEP_MS: u64 = 8 * plinth_core::limits::DAY_MS;

/// Whether nothing in the side part of the snapshot file `snapshot` counts
/// any more at `now`: that is `SIDE_PART_KEEP_MS` after the snapshot. Only
/// then a part is deleted (`prune_stored`, or a rule of the bucket), and a
/// restore without it gives the same queues. No for a file that does not read.
pub(crate) fn side_is_over(snapshot: &Path, now: LogTime) -> bool {
    let time = std::fs::File::open(snapshot).and_then(|f| plinth_state::snapfile::time(&mut std::io::BufReader::new(f)));
    time.is_ok_and(|t| t.0.saturating_add(SIDE_PART_KEEP_MS) < now.0)
}

/// [`side_is_over`] for the part of `group`'s snapshot at `index`, here.
pub(crate) fn local_side_is_over(data_dir: &str, group: GroupId, index: LogIndex, now: LogTime) -> bool {
    [Kind::Snap, Kind::Base].iter().any(|kind| side_is_over(&Path::new(data_dir).join(local_path(group, *kind, index)), now))
}

/// The key of the side part of `group`'s snapshot at `index` in `store`.
pub(crate) async fn stored_side<S: ObjectStore>(store: &S, group: GroupId, index: LogIndex) -> Result<Option<String>, String> {
    let prefix = side_index_prefix(group, index);
    let keys = store.list(&prefix, None, 1).await.map_err(|e| format!("list {prefix}: {e}"))?;
    Ok(keys.into_iter().next())
}

/// The side part of `group`'s snapshot at `index`, which the engine has on
/// its disk, at `fetch/<request>`: from the first store that has it. If
/// nothing in it counts any more at `now`, it is an empty file once the first
/// store says that it has none. Else, with no part in any store, the stores
/// lost it (`FetchFailed::Missing`), and the entries in it would be lost too.
/// Any store error is an error (the engine asks again).
pub async fn fetch_side<S: ObjectStore>(
    stores: &[Arc<S>],
    data_dir: &str,
    request: u64,
    (group, index): (GroupId, LogIndex),
    now: LogTime,
) -> Result<String, FetchFailed> {
    let rel = format!("fetch/{request}");
    let mut failed: Option<FetchFailed> = None;
    for store in stores {
        let e = match stored_side(store.as_ref(), group, index).await {
            Ok(None) if failed.is_none() && tokio::task::block_in_place(|| local_side_is_over(data_dir, group, index, now)) => {
                let tmp = tmp_path(data_dir, &rel);
                tokio::fs::write(&tmp, b"").await.map_err(|e| format!("write {}: {e}", tmp.display()))?;
                publish(&tmp, data_dir, &rel).await?;
                return Ok(rel);
            }
            Ok(None) => continue,
            Ok(Some(key)) => match download_verified(store.as_ref(), data_dir, &key, &rel, None).await {
                Ok(true) => return Ok(rel),
                Ok(false) => FetchFailed::Failed(format!("{key} vanished")),
                Err(e) => e,
            },
            Err(e) => FetchFailed::Failed(e),
        };
        failed = Some(failed.map_or(e.clone(), |f| f.or(e)));
    }
    let lost = || FetchFailed::Missing(format!("ALARM: no store has the side part of group {}'s snapshot at {} (docs/DESIGN.md, \"Damaged files\")", group.0, index.0));
    Err(failed.unwrap_or_else(lost))
}

/// Delete from `store` what the side part of `group` at `index`, log time
/// `time`, just verified there, makes old. The parts' names carry the log
/// times, and a listing of the old ones says all:
/// - the snapshots (deltas and bases) below the newest base that is at or
///   below every snapshot of the last `keep_ms` and one older: a restore
///   reads from that base on, one that asks for less gets it (`fetch_base`).
///   Without such a base nothing goes. Deltas first, newest first, so what is
///   left at any point still restores;
/// - the side parts more than `SIDE_PART_KEEP_MS` older, but none before it
///   named the snapshots to delete: a day after `keep_ms` at the earliest;
/// - the group's move exports from before that base (`old_exports`).
///
/// No snapshot at or above `floor` goes, nor what it is restored from
/// (`GroupStatus::snap_floor`: damaged here, it is read again from S3).
/// Returns how many objects went. Segments and block files stay for good.
pub async fn prune_stored<S: ObjectStore>(
    store: &S,
    group: GroupId,
    (index, time): (LogIndex, LogTime),
    keep_ms: u64,
    floor: Option<LogIndex>,
) -> Result<usize, String> {
    let older = |t: LogTime, ms: u64| t.0.saturating_add(ms) < time.0;
    let side_keep_ms = SIDE_PART_KEEP_MS.max(keep_ms.saturating_add(plinth_core::limits::DAY_MS));
    let sides = old_sides(store, group, |i, t| i < index && older(t, keep_ms)).await?;
    let mut old = Vec::new();
    if let Some(cut) = sides.last().map(|(_, i, _)| *i) {
        let cut = floor.map_or(cut, |f| cut.min(f));
        let end = |kind, i: LogIndex| object_key(group, kind, i);
        let bases = list_until(store, &object_prefix(group, Kind::Base), None, Some(&end(Kind::Base, LogIndex(cut.0.saturating_add(1))))).await?;
        if let Some(start) = bases.last().and_then(|k| parse_object_key(&object_prefix(group, Kind::Base), k)) {
            old = list_until(store, &object_prefix(group, Kind::Snap), None, Some(&end(Kind::Snap, start))).await?;
            old.reverse();
            old.extend(bases.into_iter().rev().skip(1));
            // A base without its part became the oldest long ago, and its
            // exports went then.
            if let Some((_, _, base_time)) = sides.iter().find(|(_, i, _)| *i == start) {
                old.extend(old_exports(store, group, *base_time).await?);
            }
        }
    }
    old.extend(sides.into_iter().filter(|(_, _, t)| older(*t, side_keep_ms)).map(|(key, ..)| key));
    for key in &old {
        store.delete(key).await.map_err(|e| format!("delete {key}: {e}"))?;
    }
    Ok(old.len())
}

/// A move's import commits within this long of the store getting its export:
/// the mover gives up long before. It also covers the difference between the
/// store's clock and the log's.
const IMPORT_WITHIN_MS: u64 = plinth_core::limits::DAY_MS;

/// The move exports kept for `group` in `store` that no replay reads any
/// more: the import of each is below the oldest snapshot kept there, of log
/// time `oldest`. Whoever loads the group starts at that one or later, so
/// what is stored decides, and nobody has to remember a move.
async fn old_exports<S: ObjectStore>(store: &S, group: GroupId, oldest: LogTime) -> Result<Vec<String>, String> {
    let mut old = Vec::new();
    for key in list_all(store, &export_prefix(group), None).await? {
        let meta = store.head(&key).await.map_err(|e| format!("head {key}: {e}"))?;
        if meta.and_then(|m| m.modified_ms).is_some_and(|t| t.saturating_add(IMPORT_WITHIN_MS) < oldest.0) {
            old.push(key);
        }
    }
    Ok(old)
}

/// `group`'s side parts in `store` up to the first that is not `old`: log
/// times only grow with the index, so no young one's page is read.
async fn old_sides<S: ObjectStore>(store: &S, group: GroupId, old: impl Fn(LogIndex, LogTime) -> bool) -> Result<Vec<(String, LogIndex, LogTime)>, String> {
    let prefix = object_prefix(group, Kind::Sec);
    let (mut out, mut after) = (Vec::new(), None::<String>);
    loop {
        let page = store.list(&prefix, after.as_deref(), LIST_PAGE).await.map_err(|e| format!("list {prefix}: {e}"))?;
        let full = page.len() == LIST_PAGE;
        after = page.last().cloned();
        for key in page {
            let Some((i, t)) = parse_side_key(&prefix, &key) else { continue };
            if !old(i, t) {
                return Ok(out);
            }
            out.push((key, i, t));
        }
        if !full {
            return Ok(out);
        }
    }
}

/// A whole snapshot (a base) of `group` for the engine, ending at the first
/// snapshot index S at or after `needed` (the log may start below a
/// snapshot index: a learner or cursor holds the trim lower), at
/// `fetch/<request>`, with S (`ToEngine::Fetched::covers`): the base stored
/// at S if there is one, else the chain up to S merged (`merge_chain`).
/// Tried per store, then per DC prefix (never mixing them). Never a lone
/// delta (it holds only the keys changed since the snapshot before), never
/// a base ending below `needed`; "not yet" if no snapshot reaches it (the
/// engine asks again).
pub async fn fetch_base<S: ObjectStore>(
    stores: &[Arc<S>],
    data_dir: &str,
    request: u64,
    group: GroupId,
    needed: LogIndex,
) -> Result<(String, LogIndex), FetchFailed> {
    let mut last = FetchFailed::Missing(format!("not yet: no snapshot of group {} at or after {}", group.0, needed.0));
    for store in stores {
        match base_from(store.as_ref(), data_dir, group, needed, request).await {
            Ok(Some(found)) => return Ok(found),
            Ok(None) => {}
            Err(e) => last = last.or(e),
        }
    }
    Err(last)
}

/// The first `kind` object index at or after `needed` under one prefix.
pub(crate) async fn first_at<S: ObjectStore>(store: &S, group: GroupId, kind: Kind, needed: LogIndex) -> Result<Option<LogIndex>, String> {
    let prefix = object_prefix(group, kind);
    let after = needed.0.checked_sub(1).map(|i| object_key(group, kind, LogIndex(i)));
    let page = store.list(&prefix, after.as_deref(), 1).await.map_err(|e| format!("list {prefix}: {e}"))?;
    Ok(page.first().and_then(|k| parse_object_key(&prefix, k)))
}

/// [`fetch_base`] from one store and DC prefix: the relative path written
/// and the index it covers, or `None` if they hold no snapshot at or after
/// `needed`. If what the first of them is made of is damaged, or a part of
/// it gone (`prune_stored`: a lone old delta), the first whole base after it.
async fn base_from<S: ObjectStore>(store: &S, data_dir: &str, group: GroupId, needed: LogIndex, request: u64) -> Result<Option<(String, LogIndex)>, FetchFailed> {
    let based = first_at(store, group, Kind::Base, needed).await?;
    let delta = first_at(store, group, Kind::Snap, needed).await?;
    let Some(index) = based.into_iter().chain(delta).min() else { return Ok(None) };
    let rel = format!("fetch/{request}");
    let mut failed = None;
    if based != Some(index) {
        match merged_base(store, data_dir, group, index, &rel).await {
            Ok(()) => return Ok(Some((rel, index))),
            Err(e @ FetchFailed::Failed(_)) => return Err(e),
            Err(e) => failed = Some(e),
        }
    }
    let mut next = based;
    while let Some(base) = next {
        let key = object_key(group, Kind::Base, base);
        let e = match download_verified(store, data_dir, &key, &rel, None).await {
            Ok(true) => return Ok(Some((rel, base))),
            Ok(false) => FetchFailed::Missing(format!("{key} vanished")),
            Err(e @ FetchFailed::Failed(_)) => return Err(e),
            Err(e) => e,
        };
        failed.get_or_insert(e);
        next = first_at(store, group, Kind::Base, LogIndex(base.0.saturating_add(1))).await?;
    }
    failed.map_or(Ok(None), Err)
}

/// The store's chain of `group` merged up to its snapshot at `index`, at
/// `rel`.
async fn merged_base<S: ObjectStore>(store: &S, data_dir: &str, group: GroupId, index: LogIndex, rel: &str) -> Result<(), FetchFailed> {
    let out = tmp_path(data_dir, "base");
    let result = async {
        merge_chain(store, data_dir, group, index, &out).await?;
        Ok(publish(&out, data_dir, rel).await?)
    }
    .await;
    let _ = tokio::fs::remove_file(&out).await;
    result
}

/// The base of `group` at exactly `index`, at `rel`: the stored one, or one
/// merged again from the chain (a base merged for a fetch is not stored).
/// False if the store has neither.
pub(crate) async fn base_at<S: ObjectStore>(store: &S, data_dir: &str, group: GroupId, index: LogIndex, rel: &str) -> Result<bool, FetchFailed> {
    if download_verified(store, data_dir, &object_key(group, Kind::Base, index), rel, None).await? {
        return Ok(true);
    }
    if first_at(store, group, Kind::Snap, index).await? != Some(index) {
        return Ok(false);
    }
    merged_base(store, data_dir, group, index, rel).await.map(|()| true)
}

/// Merge `group`'s chain under one store and DC prefix up to `index` (a
/// snapshot index there) into `out`, synced and verified: the newest file at
/// or below `index` that holds every key (a base, or a whole delta) and
/// every delta after it up to `index`.
pub(crate) async fn merge_chain<S: ObjectStore>(store: &S, data_dir: &str, group: GroupId, index: LogIndex, out: &Path) -> Result<(), FetchFailed> {
    let mut files = Vec::new();
    let result = async {
        let passed = fetch_chain(store, data_dir, group, index, &mut files).await?;
        files.reverse();
        // Decodes every key: off the async threads. Only an empty chain or a
        // chain missing its whole start / with a gap is `FetchFailed::Missing`;
        // local OS I/O errors (e.g. EMFILE, ENOSPC, EIO) and non-gap corruption
        // stay `FetchFailed::Failed` so restore retries instead of rolling back.
        tokio::task::block_in_place(|| merge_snapshots(&files, out)).map_err(|e| {
            let msg = format!("merge of {} files up to {}: {e}", files.len(), index.0);
            if is_incomplete_chain(&e) {
                passed.unwrap_or(FetchFailed::Missing(msg))
            } else {
                FetchFailed::Failed(msg)
            }
        })
    }
    .await;
    for tmp in &files {
        let _ = tokio::fs::remove_file(tmp).await;
    }
    result
}

/// True when `merge_snapshots` failed because the downloaded chain is empty or
/// missing a predecessor (no whole start or a gap), rather than a local I/O
/// failure or non-gap record corruption.
fn is_incomplete_chain(e: &std::io::Error) -> bool {
    match e.kind() {
        std::io::ErrorKind::InvalidInput => e.to_string().contains("no snapshot file"),
        std::io::ErrorKind::InvalidData => {
            let msg = e.to_string();
            msg.contains("snapshot chain does not start with a whole state") || msg.contains("snapshot chain has a gap")
        }
        _ => false,
    }
}

/// Download the files [`merge_chain`] merges, the newest first, and add their
/// paths to `files`: back to the first that holds every key, so nothing that
/// is wrong with an older one refuses the chain. A base that is damaged or
/// gone is passed, as the one before it and the deltas after that hold the
/// same; returns what was wrong with it.
async fn fetch_chain<S: ObjectStore>(store: &S, data_dir: &str, group: GroupId, index: LogIndex, files: &mut Vec<PathBuf>) -> Result<Option<FetchFailed>, FetchFailed> {
    let past = |kind, i: LogIndex| object_key(group, kind, LogIndex(i.0.saturating_add(1)));
    let (base_prefix, snap_prefix) = (object_prefix(group, Kind::Base), object_prefix(group, Kind::Snap));
    let listed = list_until(store, &base_prefix, None, Some(&past(Kind::Base, index))).await?;
    let mut bases: Vec<LogIndex> = listed.iter().filter_map(|k| parse_object_key(&base_prefix, k)).collect();
    let (mut last, mut passed) = (index, None);
    loop {
        let base = bases.pop();
        let after = base.map(|b| object_key(group, Kind::Snap, b));
        for key in list_until(store, &snap_prefix, after, Some(&past(Kind::Snap, last))).await?.iter().rev() {
            let file = match fetch_part(store, data_dir, key).await {
                Ok(file) => file,
                Err(e @ FetchFailed::Failed(_)) => return Err(e),
                Err(e) => return Err(passed.unwrap_or(e)),
            };
            files.push(file.clone());
            if tokio::task::block_in_place(|| is_whole(&file)) {
                return Ok(passed);
            }
        }
        let Some(base) = base else { return Ok(passed) };
        match fetch_part(store, data_dir, &object_key(group, Kind::Base, base)).await {
            Ok(file) => {
                files.push(file);
                return Ok(passed);
            }
            Err(e @ FetchFailed::Failed(_)) => return Err(e),
            Err(e) => _ = passed.get_or_insert(e),
        }
        last = base;
    }
}

/// Download the chain file `key` whole; returns where it is.
async fn fetch_part<S: ObjectStore>(store: &S, data_dir: &str, key: &str) -> Result<PathBuf, FetchFailed> {
    let tmp = tmp_path(data_dir, key);
    let failed = match store.get_to_file(key, &tmp).await {
        Ok(Some(d)) if d.intact() => return Ok(tmp),
        Ok(Some(d)) => FetchFailed::damaged(key, &d),
        Ok(None) => FetchFailed::Missing(format!("{key} vanished")),
        Err(e) => format!("{key}: {e}").into(),
    };
    let _ = tokio::fs::remove_file(&tmp).await;
    Err(failed)
}

/// Merge snapshot files into `out`, synced and verified: the first a base
/// (or a group's first delta, which holds every key), then later deltas,
/// oldest first. `snapfile::merge` refuses a chain that does not cover
/// every change. Blocking.
fn merge_snapshots(inputs: &[PathBuf], out: &Path) -> std::io::Result<()> {
    use std::io::{BufReader, BufWriter, Read};
    let open = |p: &PathBuf| std::fs::File::open(p).map(BufReader::new);
    let (first, rest) = inputs.split_first().ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "no snapshot file"))?;
    let mut base = open(first)?;
    let mut readers = rest.iter().map(open).collect::<std::io::Result<Vec<_>>>()?;
    let mut refs: Vec<&mut dyn Read> = readers.iter_mut().map(|r| r as &mut dyn Read).collect();
    let mut w = BufWriter::new(std::fs::File::create(out)?);
    plinth_state::snapfile::merge(&mut base, &mut refs, &mut w)?;
    w.into_inner().map_err(|e| e.into_error())?.sync_all()?;
    plinth_state::snapfile::verify(&mut BufReader::new(std::fs::File::open(out)?))
}

/// The answer to `FromEngine::DrainKeys`: the keys whose newest record in
/// the group's local chain refers to one of `files`, after `after`, at
/// most `max`
/// (`snapfile::keys_referring`, `EngineFiles::unit_cold_files`). The chain
/// is what a merge reads (`merge_group`): the newest base, else the first
/// delta, and the deltas after it; the engine writes and the keeper
/// downloads each file whole before it appears under its name. No file:
/// no key. Blocking.
pub fn drain_keys<F: EngineFiles>(data_dir: &str, group: GroupId, (files, after, max): (&[FileId], Option<Key>, usize)) -> Result<Vec<Key>, String> {
    use std::io::{BufReader, Read};
    let dir = resolve(data_dir, &format!("snap/{}", group.0))?;
    let (bases, deltas) = scan_snaps(&dir)?;
    let start = chain_start_file(&dir, &bases, &deltas, LogIndex(u64::MAX)).or_else(|| deltas.first().map(|d| (Kind::Snap, *d)));
    let Some((kind, start_idx)) = start else { return Ok(Vec::new()) };
    let first = dir.join(file_name(kind, start_idx));
    let rest: Vec<PathBuf> = deltas.iter().filter(|d| **d > start_idx).map(|d| dir.join(file_name(Kind::Snap, *d))).collect();
    let open = |p: &PathBuf| std::fs::File::open(p).map(BufReader::new).map_err(|e| format!("{}: {e}", p.display()));
    let mut base = open(&first)?;
    let mut readers = rest.iter().map(open).collect::<Result<Vec<_>, String>>()?;
    let mut refs: Vec<&mut dyn Read> = readers.iter_mut().map(|r| r as &mut dyn Read).collect();
    plinth_state::snapfile::keys_referring::<F>(group, &mut base, &mut refs, (files, after, max)).map_err(|e| format!("snapshots of group {}: {e}", group.0))
}

/// Download `key` to `rel` if the store has it. Ok(false) = not there.
/// One GET, no HEAD first: a cold read waits for one round trip. With
/// `expect`, a copy of another length or CRC is refused.
pub async fn download_verified<S: ObjectStore>(store: &S, data_dir: &str, key: &str, rel: &str, expect: Option<(u64, u32)>) -> Result<bool, FetchFailed> {
    let tmp = tmp_path(data_dir, key);
    let result = match store.get_to_file(key, &tmp).await {
        Ok(None) => Ok(false),
        Ok(Some(d)) if !d.intact() => Err(FetchFailed::damaged(key, &d)),
        Ok(Some(d)) if expect.is_some_and(|e| e != (d.len, d.crc)) => Err(format!("{key}: len {} CRC {} are not what its name states", d.len, d.crc).into()),
        Ok(Some(_)) => publish(&tmp, data_dir, rel).await.map(|()| true).map_err(FetchFailed::from),
        Err(e) => Err(e.to_string().into()),
    };
    if result.is_err() {
        let _ = tokio::fs::remove_file(&tmp).await;
    }
    result
}

/// [`download_verified`] for a warm segment: published only if it is a
/// closed segment. An S3 object without a valid trailer (written before
/// segments had one, or damaged) is logged and skipped.
pub async fn download_segment<S: ObjectStore>(store: &S, data_dir: &str, key: &str, rel: &str) -> Result<bool, FetchFailed> {
    let tmp = tmp_path(data_dir, key);
    let result = match store.get_to_file(key, &tmp).await {
        Ok(None) => Ok(false),
        Ok(Some(d)) if !d.intact() => Err(FetchFailed::damaged(key, &d)),
        Ok(Some(_)) => match closed_segment(&tmp).await {
            Ok(Some(_)) => publish(&tmp, data_dir, rel).await.map(|()| true).map_err(FetchFailed::from),
            Ok(None) => {
                eprintln!("plinth-helper: ALARM: {key} in S3 is not a closed segment; not kept");
                Ok(false)
            }
            Err(e) => Err(format!("read {key}: {e}").into()),
        },
        Err(e) => Err(e.to_string().into()),
    };
    if !matches!(result, Ok(true)) {
        let _ = tokio::fs::remove_file(&tmp).await;
    }
    result
}

/// Most bytes a reindex job holds at once: the block file so far plus one
/// key's inputs (runs, records, pages). A key past it with a single slice
/// run is left out of this job, and the keys after it still get their turn:
/// it may fit the next one.
pub const REINDEX_BYTES_MAX: u64 = 768 << 20;
/// Most input bytes of one key with several slice runs (`fold_key`).
const KEY_BYTES_MAX: u64 = 128 << 20;

/// One reindex job (`FromEngine::IndexRuns`).
#[derive(Clone, Copy, Debug)]
pub struct Reindex<'a> {
    /// Group.
    pub group: GroupId,
    /// Names the block file (`FileId::gen`).
    pub gen: LogIndex,
    /// The builder's sizes and windows.
    pub limits: BlockLimits,
    /// Gens of the group's block files to empty: their pages are rewritten
    /// into the new file (`IndexRuns::drain`).
    pub drain: &'a [LogIndex],
    /// Per key, its runs: its block first if it has one, then slice runs.
    pub jobs: &'a [(Key, Vec<RunRef>)],
    /// The keys whose listed slice runs are carried into the file as they
    /// are, not folded, sorted (`IndexRuns::carry`).
    pub carry: &'a [Key],
}

/// What a job found out about the files it could not read, and the keys it
/// could not build.
#[derive(Debug, Default)]
pub struct Unread {
    /// The keys whose build failed. One that only did not fit beside the keys
    /// before it is not among them.
    pub failed: Vec<Key>,
    /// Damaged here and replaced by S3's copy: the engine must be told.
    pub replaced: Vec<String>,
    /// Those neither here nor whole in S3: another member may hold them
    /// (`Action::AskMembers`), and no read of the engine's may come to ask
    /// for them.
    pub lost: BTreeSet<Gap>,
}

/// A group's reindex job: build every key's new block
/// (its block folded with its slice runs), or carry its slice runs (
/// `carry_key`), into ONE block file named by
/// `gen`, upload it to every store, verify it, then publish it under the
/// data directory. Keys whose inputs cannot be read or built are left out;
/// an error only if none was built. An input deleted locally meanwhile (GC)
/// is read from S3; if that fails too the key is left out, and the engine
/// lists it again in a later job. The files such a key read are checked
/// (`heal::heal`), and what became of them is added to `unread`.
pub async fn reindex<F: EngineFiles, S: ObjectStore>(
    stores: &[Arc<S>],
    data_dir: &str,
    job: &Reindex<'_>,
    backoff: Backoff,
    slots: &[Semaphore],
    unread: &mut Unread,
) -> Result<Reindexed, String> {
    reindex_from_any_dc::<F, S, _, _>(stores, |_| std::future::ready(Vec::new()), data_dir, job, backoff, slots, unread).await
}

/// [`reindex`], falling back to other DCs' stores (read only) when a run's
/// file is neither local nor in this DC's `stores`: a key moved home from
/// another DC may keep naming records in files that only that DC's S3 holds.
/// `others` finds the stores for one missing S3 key and is called only on a
/// miss (at most once per foreign DC during a job).
pub async fn reindex_from_any_dc<F, S, O, Fut>(
    stores: &[Arc<S>],
    others: O,
    data_dir: &str,
    job: &Reindex<'_>,
    backoff: Backoff,
    slots: &[Semaphore],
    unread: &mut Unread,
) -> Result<Reindexed, String>
where
    F: EngineFiles,
    S: ObjectStore,
    O: FnMut(String) -> Fut,
    Fut: Future<Output = Vec<Arc<S>>>,
{
    let slots = ReindexSlots { uploads: slots, reads: read_slots() };
    reindex_limited::<F, S, O, Fut>(stores, others, data_dir, job, backoff, slots, unread).await
}

/// One set of local read slots for the helper, upload slots per store.
pub(crate) struct ReindexSlots<'a> {
    pub uploads: &'a [Semaphore],
    pub reads: Arc<Semaphore>,
}

/// Run a job with the helper's shared limits.
pub(crate) async fn reindex_limited<F, S, O, Fut>(
    stores: &[Arc<S>],
    others: O,
    data_dir: &str,
    job: &Reindex<'_>,
    backoff: Backoff,
    slots: ReindexSlots<'_>,
    unread: &mut Unread,
) -> Result<Reindexed, String>
where
    F: EngineFiles,
    S: ObjectStore,
    O: FnMut(String) -> Fut,
    Fut: Future<Output = Vec<Arc<S>>>,
{
    let own = stores.first().map(|s| s.dc());
    let mut files = Inputs {
        stores,
        others,
        remote: BTreeMap::new(),
        own,
        job_group: job.group,
        data_dir,
        fetched: BTreeMap::new(),
        read_slots: slots.reads,
        budget: 0,
        paths: BTreeSet::new(),
        lost: BTreeSet::new(),
    };
    let (mut out, mut keys, mut failed) = (Vec::new(), Vec::new(), Vec::new());
    let mut suspects = BTreeSet::new();
    for (key, runs) in job.jobs {
        let at = out.len();
        files.paths.clear();
        let done = fold_key::<F, S, O, Fut>(&mut files, job, *key, runs, &mut out).await;
        match done {
            Ok(merge) => keys.push(merge),
            Err(e) => {
                // A failed build may have written part of its block.
                out.truncate(at);
                failed.push(format!("{key:?}: {e}"));
                if e != PAST_BUDGET {
                    suspects.append(&mut files.paths);
                }
                if e != PAST_BUDGET || at == 0 {
                    unread.failed.push(*key);
                }
            }
        }
    }
    unread.lost.append(&mut files.lost);
    files.clear().await;
    for path in suspects {
        unread.lost.extend(
            crate::heal::heal_into::<F, S>(stores, data_dir, path, &mut unread.replaced)
                .await
                .filter(|gap| is_local_group(gap.group, job.group, own)),
        );
    }
    if let Some(first) = failed.first() {
        eprintln!("plinth-helper: reindex of group {}: {} of {} keys left out (first: {first})", job.group.0, failed.len(), job.jobs.len());
    }
    if keys.is_empty() {
        return Err(format!("no key built ({} failed)", failed.len()));
    }
    // The file's CRC comes with its trailer: no second pass over it.
    let (len, crc) = F::finish_file(&mut out);
    let id = FileId { group: job.group, gen: job.gen, crc, len };
    let merged = store_block(stores, data_dir, &id, &out, backoff, slots.uploads).await?;
    Ok(Reindexed { merged, keys })
}

/// True if `group` belongs to this DC (so local members may still hold its
/// files for `Action::AskMembers`).
fn is_local_group(group: GroupId, job_group: GroupId, own: Option<DcId>) -> bool {
    group == job_group || group.dc().is_none_or(|dc| Some(dc) == own)
}

/// Build one key's block, or carry its slice runs, into `out`. If its inputs
/// pass `KEY_BYTES_MAX`, only its first runs are taken, half as many at each
/// try: the swap replaces what was taken, and the engine lists the others
/// for its next job. (The reads are counted before they start, so a try that
/// passes the bound is cheap.)
async fn fold_key<F: EngineFiles, S: ObjectStore, O, Fut>(
    files: &mut Inputs<'_, S, O>,
    job: &Reindex<'_>,
    key: Key,
    mut runs: &[RunRef],
    out: &mut Vec<u8>,
) -> Result<KeyMerge, String>
where
    O: FnMut(String) -> Fut,
    Fut: Future<Output = Vec<Arc<S>>>,
{
    let room = REINDEX_BYTES_MAX.saturating_sub(out.len() as u64);
    let carry = job.carry.binary_search(&key).is_ok();
    // Its block and one slice run.
    let least = usize::from(split_runs(runs)?.0.is_some()) + 1;
    loop {
        let more = runs.len() > least;
        files.budget = if more { room.min(KEY_BYTES_MAX) } else { room };
        let done = if carry { carry_key::<F, S, O, Fut>(files, key, runs, out).await } else { build_key::<F, S, O, Fut>(files, job, key, runs, out).await };
        match done {
            Err(e) if more && e == PAST_BUDGET => runs = runs.get(..least.max(runs.len() / 2)).unwrap_or(runs),
            done => return done,
        }
    }
}

/// Carry one key's slice runs into `out`: read
/// the runs, then the record each names (where it was written, or a
/// carried run's copy), and append each record then its run, as they are
/// (`EngineFiles::carry_run`). The swap states where each run now is.
async fn carry_key<F: EngineFiles, S: ObjectStore, O, Fut>(
    files: &mut Inputs<'_, S, O>,
    key: Key,
    runs: &[RunRef],
    out: &mut Vec<u8>,
) -> Result<KeyMerge, String>
where
    O: FnMut(String) -> Fut,
    Fut: Future<Output = Vec<Arc<S>>>,
{
    let wants: Vec<Want> = runs.iter().map(|r| (run_path(r), r.offset, r.len)).collect();
    let bytes = files.read_all(&wants).await?;
    let records = runs.iter().zip(&bytes).map(|(r, b)| F::run_record(r, b)).collect::<Result<Vec<_>, _>>()?;
    let wants: Vec<Want> = records.iter().flatten().map(want::<F>).collect();
    let mut read = files.read_all(&wants).await?.into_iter();
    let mut carried = Vec::with_capacity(runs.len());
    for (run, record) in bytes.iter().zip(&records) {
        let record = match record {
            Some(_) => Some(read.next().ok_or("a read went missing")?),
            None => None,
        };
        carried.push(F::carry_run(run, record.as_deref(), out)?);
    }
    Ok(KeyMerge { key, replaces: runs.to_vec(), offset: 0, len: 0, sealed: 0, freed: Vec::new(), carried })
}

/// Build one key's block into `out`: read its runs, then what the builder
/// asks for, round by round (records, then pages), until it is done; each
/// round's reads run concurrently. A carried run's record is read from its
/// copy (`EngineFiles::carried_record`): its warm segment may be gone. The swap
/// carries the head region's place, the sealed page bytes written and the
/// old pages freed (the state's per-file byte counts, GC rule 1).
async fn build_key<F: EngineFiles, S: ObjectStore, O, Fut>(
    files: &mut Inputs<'_, S, O>,
    job: &Reindex<'_>,
    key: Key,
    runs: &[RunRef],
    out: &mut Vec<u8>,
) -> Result<KeyMerge, String>
where
    O: FnMut(String) -> Fut,
    Fut: Future<Output = Vec<Arc<S>>>,
{
    let (old, slices) = split_runs(runs)?;
    // The old block is the first run (its head region), then the slice
    // runs: all read at once.
    let first = usize::from(old.is_some());
    let wants: Vec<Want> = runs.iter().take(first).chain(slices).map(|r| (run_path(r), r.offset, r.len)).collect();
    let mut inputs = files.read_all(&wants).await?;
    let region = if first == 1 { Some(inputs.remove(0)) } else { None };
    let old = match (old, runs.first(), region.as_deref()) {
        (Some(file), Some(r), Some(region)) => Some(F::old_block(file, r.offset, region)),
        _ => None,
    };
    let input = F::input(job.group, old, &inputs, job.drain, job.limits);
    let copies: BTreeMap<F::Need, F::Need> = slices.iter().filter_map(F::carried_record).collect();
    let mut got = BTreeMap::new();
    loop {
        // Folding decodes and encodes every entry: off the async threads.
        match F::built(tokio::task::block_in_place(|| F::build(&input, &got, out))?) {
            Ok(BlockDone { offset, len, sealed, freed }) => {
                let freed = freed.into_iter().map(|(file, bytes)| PagesFreed { file, bytes }).collect();
                return Ok(KeyMerge { key, replaces: runs.to_vec(), offset, len, sealed, freed, carried: Vec::new() });
            }
            Err(needs) => {
                let new: Vec<F::Need> = needs.into_iter().filter(|n| !got.contains_key(n)).collect();
                // Each round must read something new: with the job's byte
                // budget, the loop ends.
                if new.is_empty() {
                    return Err("the builder asked again for what it was given".into());
                }
                let wants: Vec<Want> = new.iter().map(|n| copies.get(n).unwrap_or(n)).map(want::<F>).collect();
                got.extend(new.into_iter().zip(files.read_all(&wants).await?));
            }
        }
    }
}

/// The file of a job's old block (its first run, if that is in a block
/// file) and its slice runs (the rest, in warm segments or carried).
fn split_runs(runs: &[RunRef]) -> Result<(Option<FileId>, &[RunRef]), String> {
    let old = match runs.first().map(|r| &r.file) {
        Some(RunFile::Merged(o)) => Some(FileId::parse(&o.key).ok_or_else(|| format!("{} is not a block file", o.key))?),
        _ => None,
    };
    let slices = runs.get(usize::from(old.is_some())..).unwrap_or_default();
    if slices.iter().any(|r| matches!(r.file, RunFile::Merged(_))) {
        return Err("a block after the first run".into());
    }
    Ok((old, slices))
}

/// Path of a run's file under the data directory (also the S3 key of a
/// block file).
fn run_path(run: &RunRef) -> String {
    match &run.file {
        RunFile::Warm { group, seg } => local_path(*group, Kind::Warm, *seg),
        RunFile::Merged(o) => o.key.clone(),
        RunFile::Carried(c) => c.file.key.clone(),
    }
}

/// The S3 key of a file under the data directory: a block file's path is
/// its key; a warm segment is under its group's DC. `None` for any other
/// path.
fn s3_key(path: &str) -> Option<String> {
    if FileId::parse(path).is_some() {
        return Some(path.to_string());
    }
    let (group, name) = path.strip_prefix("warm/")?.split_once('/')?;
    let (group, seg) = (GroupId(group.parse().ok()?), parse_warm_name(name)?);
    (local_path(group, Kind::Warm, seg) == path).then(|| object_key(group, Kind::Warm, seg))
}

/// One read of a build: `len` bytes of the file at `path` (under the data
/// directory) from `offset`.
type Want = (String, u64, u64);

/// The read an engine's build asks for.
fn want<F: EngineFiles>(need: &F::Need) -> Want {
    let (path, offset, len) = F::need_range(need);
    (path.to_string(), offset, len)
}

/// Most reads of one build round in flight at once (each opens its file).
const READS_AT_ONCE: usize = 32;

/// Allow two full batches of local ranges across a helper's reindex jobs.
pub(crate) fn read_slots() -> Arc<Semaphore> {
    Arc::new(Semaphore::new(2 * READS_AT_ONCE))
}

type LocalReads = tokio::task::JoinSet<(usize, std::io::Result<Vec<u8>>)>;

/// Reads a job's inputs: from the local file, else from a copy downloaded
/// from S3 once per job (an archived segment, a block file not mirrored
/// here), kept in the temp directory until the job ends.
struct Inputs<'a, S, O> {
    stores: &'a [Arc<S>],
    others: O,
    /// Remote stores resolved lazily per foreign DC during this job.
    remote: BTreeMap<DcId, Vec<Arc<S>>>,
    own: Option<DcId>,
    job_group: GroupId,
    data_dir: &'a str,
    /// Downloaded copies, by path.
    fetched: BTreeMap<String, PathBuf>,
    /// Shared by jobs on the same helper.
    read_slots: Arc<Semaphore>,
    /// Bytes the current key may still read.
    budget: u64,
    /// The local files the current key read.
    paths: BTreeSet<String>,
    /// The files that are not here and that no store gives.
    lost: BTreeSet<Gap>,
}

/// Why a key is left out that needs more than the job's `REINDEX_BYTES_MAX`.
const PAST_BUDGET: &str = "past the job's bytes";

/// Try `stores` in order for `key`; return the downloaded temp path on the
/// first intact copy, otherwise update `last`.
async fn fetch_from<S: ObjectStore>(stores: &[Arc<S>], data_dir: &str, key: &str, last: &mut FetchFailed) -> Option<PathBuf> {
    for store in stores {
        let tmp = tmp_path(data_dir, key);
        match store.get_to_file(key, &tmp).await {
            Ok(Some(d)) if d.intact() => return Some(tmp),
            Ok(None) => continue,
            Ok(Some(d)) => *last = std::mem::replace(last, FetchFailed::Missing(String::new())).or(FetchFailed::damaged(key, &d)),
            Err(e) => *last = std::mem::replace(last, FetchFailed::Missing(String::new())).or(FetchFailed::Failed(format!("{key}: {e}"))),
        }
        let _ = tokio::fs::remove_file(&tmp).await;
    }
    None
}

impl<S: ObjectStore, O, Fut> Inputs<'_, S, O>
where
    O: FnMut(String) -> Fut,
    Fut: Future<Output = Vec<Arc<S>>>,
{
    /// `len` bytes of the file at `path` from `offset`.
    #[cfg(test)]
    async fn read(&mut self, path: &str, offset: u64, len: u64) -> Result<Vec<u8>, String> {
        let mut b = self.read_all(&[(path.to_string(), offset, len)]).await?;
        b.pop().ok_or_else(|| "a read went missing".to_string())
    }

    /// Queue the local ranges starting at `base` and collect their results.
    async fn local_chunk(
        &mut self,
        reads: &mut LocalReads,
        wants: &[Want],
        base: usize,
        out: &mut [Option<Vec<u8>>],
        missing: &mut Vec<usize>,
    ) -> Result<(), String> {
        let result = async {
            for (j, (path, offset, len)) in wants[base..].iter().take(READS_AT_ONCE).enumerate() {
                let file = match self.fetched.get(path) {
                    Some(copy) => copy.clone(),
                    None => {
                        if !self.paths.contains(path) {
                            self.paths.insert(path.clone());
                        }
                        resolve(self.data_dir, path)?
                    }
                };
                let (i, offset, len) = (base + j, *offset, *len);
                // Wait before submission. The worker holds the slot even
                // if the job is cancelled before the read returns.
                let slot = self.read_slots.clone().acquire_owned().await.map_err(|e| e.to_string())?;
                reads.spawn_blocking(move || (i, read_local(slot, &file, offset, len)));
            }
            while let Some(done) = reads.join_next().await {
                let (i, read) = done.map_err(|e| format!("read task: {e}"))?;
                match read {
                    Ok(bytes) => out[i] = Some(bytes),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => missing.push(i),
                    Err(e) => return Err(format!("read {}: {e}", wants[i].0)),
                }
            }
            Ok(())
        }
        .await;
        if result.is_err() {
            // Dropping the set cannot stop an active blocking read. Cancel
            // queued work and wait for the rest before reusing the budget
            // for the next key or removing a downloaded input.
            reads.shutdown().await;
        }
        result
    }

    /// The bytes of each of `wants`, in order. The round's bytes are taken
    /// from the budget first, then the reads run concurrently
    /// (`READS_AT_ONCE` at a time); a file not here is then downloaded,
    /// once per job, and read from its copy.
    async fn read_all(&mut self, wants: &[Want]) -> Result<Vec<Vec<u8>>, String> {
        let total = wants.iter().fold(0u64, |n, w| n.saturating_add(w.2));
        if total > self.budget {
            return Err(PAST_BUDGET.to_string());
        }
        let mut out: Vec<Option<Vec<u8>>> = vec![None; wants.len()];
        let mut missing = Vec::new();
        let mut reads = LocalReads::new();
        for base in (0..wants.len()).step_by(READS_AT_ONCE) {
            self.local_chunk(&mut reads, wants, base, &mut out, &mut missing).await?;
        }
        // Not here (deleted by GC, never mirrored, archived): from S3.
        missing.sort_unstable();
        for i in missing {
            let (path, offset, len) = &wants[i];
            let copy = match self.fetched.get(path) {
                Some(copy) => copy.clone(),
                None => self.fetch(path).await?,
            };
            out[i] = Some(read_range(&self.read_slots, &copy, *offset, *len).await.map_err(|e| format!("read {path}: {e}"))?);
        }
        self.budget -= total;
        out.into_iter().map(|b| b.ok_or_else(|| "a read went missing".to_string())).collect()
    }

    /// Download `path`'s file from the first store that has an intact copy,
    /// falling back to the object's home DC's store if this DC's stores do not
    /// have it.
    async fn fetch(&mut self, path: &str) -> Result<PathBuf, String> {
        let key = s3_key(path).ok_or_else(|| format!("{path} is not a segment or block file"))?;
        let mut last = FetchFailed::Missing(format!("{path} is not local and in no store"));
        if let Some(tmp) = fetch_from(self.stores, self.data_dir, &key, &mut last).await {
            self.fetched.insert(path.to_string(), tmp.clone());
            return Ok(tmp);
        }
        let foreign = crate::remote::dc_of_key(&key).filter(|dc| dc.check().is_ok() && Some(*dc) != self.own);
        if let Some(dc) = foreign {
            let stores = match self.remote.get(&dc) {
                Some(stores) => stores.clone(),
                None => {
                    let stores = (self.others)(key.clone()).await;
                    self.remote.insert(dc, stores.clone());
                    stores
                }
            };
            if !stores.is_empty() {
                let mut remote_last = FetchFailed::Missing(format!("{path} is not local and in no store"));
                if let Some(tmp) = fetch_from(&stores, self.data_dir, &key, &mut remote_last).await {
                    self.fetched.insert(path.to_string(), tmp.clone());
                    return Ok(tmp);
                }
                if !matches!(remote_last, FetchFailed::Missing(_)) {
                    last = last.or(remote_last);
                }
            }
        }
        if let Some(group) = crate::heal::group_of(path).filter(|&g| is_local_group(g, self.job_group, self.own)) {
            self.lost.extend(Gap::of(group, &last));
        }
        Err(last.to_string())
    }

    /// Remove the downloaded copies.
    async fn clear(self) {
        for copy in self.fetched.values() {
            let _ = tokio::fs::remove_file(copy).await;
        }
    }
}

/// Read a range in one blocking job. Keep the file and buffer on
/// the same worker through open, seek and the exact read.
async fn read_range(slots: &Arc<Semaphore>, path: &Path, offset: u64, len: u64) -> std::io::Result<Vec<u8>> {
    let slot = slots.clone().acquire_owned().await.map_err(std::io::Error::other)?;
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || read_local(slot, &path, offset, len)).await?
}

fn read_local(_slot: tokio::sync::OwnedSemaphorePermit, path: &Path, offset: u64, len: u64) -> std::io::Result<Vec<u8>> {
    use std::io::Seek;
    let len = usize::try_from(len).map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "run too long"))?;
    let mut f = std::fs::File::open(path)?;
    f.seek(std::io::SeekFrom::Start(offset))?;
    let mut buf = vec![0u8; len];
    f.read_exact(&mut buf)?;
    Ok(buf)
}

/// Upload the finished block file `bytes` (named by `id`) to the home store
/// (the first of `stores`) and verify it, then publish it durably at its key
/// under the data directory. The local file appears only after that store
/// holds it, so the engine is told of it exactly then, and a crash in between
/// leaves at most an object in S3 that no key refers to (a retry of the same
/// job finds it identical; a later job has another `gen`, so another name).
/// The other stores get it from here afterwards (`UploadWhat::Block`): a job
/// never waits for another DC. `slots` are the stores' upload slots (index as
/// `stores`).
pub async fn store_block<S: ObjectStore>(
    stores: &[Arc<S>],
    data_dir: &str,
    id: &FileId,
    bytes: &[u8],
    backoff: Backoff,
    slots: &[Semaphore],
) -> Result<ObjectRef, String> {
    let key = id.key();
    let tmp = tmp_path(data_dir, &key);
    let result = async {
        write_synced(&tmp, bytes).await.map_err(|e| format!("write {key}: {e}"))?;
        let (Some(home), Some(slots)) = (stores.first(), slots.first()) else { return Err(format!("{key}: no home store")) };
        // The key names the CRC: an existing object is the same file.
        upload_path(home.as_ref(), &tmp, &key, &key, Some((id.len, id.crc)), PutRule::CreateOnly, backoff, slots.into()).await?;
        publish(&tmp, data_dir, &key).await
    }
    .await;
    if let Err(e) = result {
        let _ = tokio::fs::remove_file(&tmp).await;
        return Err(e);
    }
    Ok(ObjectRef { key, len: id.len, crc: id.crc })
}

/// True when a group's deltas should be merged into a new base: `count`
/// deltas after the base reached `merge_after`, or (with `merge_pct` > 0)
/// their bytes reached `merge_pct` percent of the base's. The byte rule
/// keeps a restore's read at most `1 + merge_pct/100` times the state (a
/// new leader's load time) however often snapshots run, and an idle
/// group's base is never rewritten; the count rule bounds the files.
pub(crate) fn merge_due(count: usize, base_bytes: u64, delta_bytes: u64, merge_after: usize, merge_pct: u64) -> bool {
    if count == 0 {
        return false;
    }
    let by_bytes = merge_pct > 0 && u128::from(delta_bytes) * 100 >= u128::from(base_bytes) * u128::from(merge_pct);
    count >= merge_after.max(1) || by_bytes
}

/// Merge a group's newest base with the deltas after it up to `upto` into
/// a new base, once `merge_due` says so. Blocking: run it with
/// `spawn_blocking`. Returns the new base's index, or `None` if not due.
///
/// `upto` is a snapshot verified in this DC's store, so its side part and
/// segments are there too. The base goes to the stores at once: one that
/// took a newer local delta would reach them before that delta's side part,
/// and a leader restoring from it would start without the part.
///
/// A base at index i holds the state of the newest base before it plus every
/// delta up to i. With no base yet, the group's first delta serves as the
/// base: the engine writes only deltas, and only a group's first holds every
/// key (`since` 0); `snapfile::merge` refuses any other start, and a gap.
///
/// With `pidx` (the leader here keeps a RAM cache, `GroupStatus::snap_floor`)
/// the new base gets its `.pidx` sidecar (`write_sidecar`).
pub fn merge_group(data_dir: &str, group: GroupId, upto: LogIndex, merge_after: usize, merge_pct: u64, pidx: bool) -> Result<Option<LogIndex>, String> {
    let dir = resolve(data_dir, &format!("snap/{}", group.0))?;
    let (bases, deltas) = scan_snaps(&dir)?;
    let newest_base = bases.last().copied();
    let pending: Vec<LogIndex> = deltas.iter().copied().filter(|d| *d <= upto && newest_base.is_none_or(|b| *d > b)).collect();
    let Some(&last) = pending.last() else { return Ok(None) };
    // Start from the newest whole file (base or whole delta) at or below `upto`
    // so superseded gaps or leading non-whole deltas never wedge merges; if no
    // whole file exists yet, start from `pending[0]` so an incomplete/damaged
    // chain still surfaces an error when due.
    let Some((start_kind, start_idx)) = chain_start_file(&dir, &bases, &deltas, upto).or_else(|| pending.first().map(|&d| (Kind::Snap, d))) else {
        return Ok(None);
    };
    let base_path = dir.join(file_name(start_kind, start_idx));
    let tail: Vec<LogIndex> = pending.iter().copied().filter(|d| *d > start_idx).collect();
    let size = |p: &Path| std::fs::metadata(p).map(|m| m.len()).unwrap_or(0);
    let delta_bytes: u64 = tail.iter().map(|d| size(&dir.join(file_name(Kind::Snap, *d)))).sum();
    if !merge_due(pending.len(), size(&base_path), delta_bytes, merge_after, merge_pct) {
        return Ok(None);
    }
    let inputs: Vec<PathBuf> = std::iter::once(base_path).chain(tail.iter().map(|d| dir.join(file_name(Kind::Snap, *d)))).collect();
    let tmp = tmp_path(data_dir, "merge");
    let write = || -> std::io::Result<()> {
        merge_snapshots(&inputs, &tmp)?;
        std::fs::rename(&tmp, dir.join(file_name(Kind::Base, last)))?;
        std::fs::File::open(&dir)?.sync_all()
    };
    if let Err(e) = write() {
        let _ = std::fs::remove_file(&tmp);
        return Err(format!("merge group {}: {e}", group.0));
    }
    if pidx {
        // Without it the leader keeps reading the older files (the floor
        // keeps them): a missing sidecar costs disk, never a unit.
        if let Err(e) = write_sidecar(data_dir, &dir, last) {
            eprintln!("plinth-helper: sidecar of group {} base {}: {e}", group.0, last.0);
        }
    }
    Ok(Some(last))
}

/// Name of the `.pidx` sidecar of the base at `index`.
fn sidecar_name(index: LogIndex) -> String {
    format!("{}.pidx", file_name(Kind::Base, index))
}

/// Write the `.pidx` sidecar of the base at `index` in `dir`: its page
/// index and key filter (`plinth_state::cache::index_file`), for the
/// leader's RAM cache to adopt the base without reading it. Local only,
/// never uploaded; written after the base, so a crash between leaves a
/// base without one.
fn write_sidecar(data_dir: &str, dir: &Path, index: LogIndex) -> std::io::Result<()> {
    let base = std::fs::File::open(dir.join(file_name(Kind::Base, index)))?;
    let (pages, filter) = plinth_state::cache::index_file(&mut std::io::BufReader::new(base))?;
    let tmp = tmp_path(data_dir, "pidx");
    let write = || {
        std::fs::write(&tmp, plinth_state::cache::encode_sidecar(&pages, &filter))?;
        std::fs::File::open(&tmp)?.sync_all()?;
        std::fs::rename(&tmp, dir.join(sidecar_name(index)))?;
        std::fs::File::open(dir)?.sync_all()
    };
    write().inspect_err(|_| _ = std::fs::remove_file(&tmp))
}

/// True if a snapshot file at `index` is below `floor` (a RAM cache's
/// oldest needed file; `None`: no cache, every file may go).
fn below(floor: Option<LogIndex>, index: LogIndex) -> bool {
    floor.is_none_or(|f| index < f)
}

fn file_name(kind: Kind, index: LogIndex) -> String {
    match kind {
        Kind::Base => format!("{:020}.base", index.0),
        Kind::Sec => format!("{:020}.sec", index.0),
        Kind::Snap | Kind::Warm => format!("{:020}.snap", index.0),
    }
}

/// Sorted base and delta indexes in a snapshot directory.
fn scan_snaps(dir: &Path) -> Result<(Vec<LogIndex>, Vec<LogIndex>), String> {
    let mut bases = Vec::new();
    let mut deltas = Vec::new();
    let failed = |e: std::io::Error| format!("list {}: {e}", dir.display());
    let entries = match std::fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok((bases, deltas)),
        Err(e) => return Err(failed(e)),
    };
    for entry in entries {
        let entry = entry.map_err(failed)?;
        match entry.file_name().to_str().and_then(parse_snap_name) {
            Some((Kind::Base, i)) => bases.push(i),
            Some((Kind::Snap, i)) => deltas.push(i),
            _ => {}
        }
    }
    bases.sort();
    deltas.sort();
    Ok((bases, deltas))
}

/// Sorted side part indexes in a snapshot directory.
fn scan_sides(dir: &Path) -> Result<Vec<LogIndex>, String> {
    let failed = |e: std::io::Error| format!("list {}: {e}", dir.display());
    let entries = match std::fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(failed(e)),
    };
    let mut out = Vec::new();
    for entry in entries {
        let entry = entry.map_err(failed)?;
        if let Some((Kind::Sec, i)) = entry.file_name().to_str().and_then(parse_snap_name) {
            out.push(i);
        }
    }
    out.sort();
    Ok(out)
}

/// Remove snapshot files that the verified base at `base` replaces: older
/// bases and deltas up to it, but none at or above `floor` (a leader's
/// RAM cache still reads them: `GroupStatus::snap_floor`). Blocking.
/// Returns the removed files' relative paths (the engine must be told).
pub fn cleanup_superseded(data_dir: &str, group: GroupId, base: LogIndex, floor: Option<LogIndex>) -> Result<Vec<String>, String> {
    let dir = resolve(data_dir, &format!("snap/{}", group.0))?;
    let (bases, deltas) = scan_snaps(&dir)?;
    if !bases.contains(&base) {
        return Ok(vec![]);
    }
    let mut removed = Vec::new();
    let old = bases.iter().filter(|b| **b < base).map(|b| (Kind::Base, *b));
    let covered = deltas.iter().filter(|d| **d <= base).map(|d| (Kind::Snap, *d));
    for (kind, i) in old.chain(covered).filter(|(_, i)| below(floor, *i)) {
        if std::fs::remove_file(dir.join(file_name(kind, i))).is_ok() {
            removed.push(local_path(group, kind, i));
        }
        if kind == Kind::Base {
            let _ = std::fs::remove_file(dir.join(sidecar_name(i)));
        }
    }
    let _ = std::fs::File::open(&dir).and_then(|d| d.sync_all());
    Ok(removed)
}

/// The newest local snapshot file at or below `limit` that a restore can
/// start from: a base, or a whole delta (`since` 0: a leadership's first,
/// or one written while the one before was not yet verified). Blocking:
/// reads the headers of the deltas after the newest such base, newest
/// first.
fn chain_start_file(dir: &Path, bases: &[LogIndex], deltas: &[LogIndex], limit: LogIndex) -> Option<(Kind, LogIndex)> {
    let base = bases.iter().rev().find(|b| **b <= limit).copied();
    let newer = deltas.iter().rev().filter(|d| **d <= limit && base.is_none_or(|b| **d > b));
    newer.copied().find(|d| is_whole(&dir.join(file_name(Kind::Snap, *d)))).map(|d| (Kind::Snap, d)).or_else(|| base.map(|b| (Kind::Base, b)))
}

fn chain_start(dir: &Path, bases: &[LogIndex], deltas: &[LogIndex], limit: LogIndex) -> Option<LogIndex> {
    chain_start_file(dir, bases, deltas, limit).map(|(_, i)| i)
}

/// True if the delta file at `path` holds every key (it starts at 0). An
/// unreadable file is not whole.
fn is_whole(path: &Path) -> bool {
    let since = std::fs::File::open(path).and_then(|f| plinth_state::snapfile::since(&mut std::io::BufReader::new(f)));
    since.is_ok_and(|s| s == LogIndex(0))
}

/// Remove the local snapshot files of `group` that a restore never reads
/// again: those below the newest base or whole delta before `replays`, the
/// first log entry it needs to replay (`replays_from`). Without this,
/// between merges a node keeps every delta and every earlier whole file
/// (one per group per snapshot interval). Blocking.
/// Returns the removed files' relative paths (the engine must be told).
///
/// Deltas go newest first, then bases: stopped part way (a crash), what
/// is left still restores. Removing a delta before a later one would leave
/// a gap, and the base before them a chain with no whole start; either
/// makes the node refuse its chain and fetch a base.
///
/// No snapshot file at or above `floor` goes (`GroupStatus::snap_floor`).
pub fn prune_snapshots(data_dir: &str, group: GroupId, replays: LogIndex, floor: Option<LogIndex>) -> Result<Vec<String>, String> {
    let Some(limit) = replays.0.checked_sub(1) else { return Ok(vec![]) };
    let dir = resolve(data_dir, &format!("snap/{}", group.0))?;
    let (bases, deltas) = scan_snaps(&dir)?;
    let Some(start) = chain_start(&dir, &bases, &deltas, LogIndex(limit)) else { return Ok(vec![]) };
    // Side parts too, no newer ones: a restore reads only its chain's last
    // part, but one not stored yet holds its snapshot's upload back.
    let sides: Vec<(Kind, LogIndex)> = scan_sides(&dir)?.into_iter().filter(|i| *i < start).map(|i| (Kind::Sec, i)).collect();
    let deltas = deltas.iter().rev().filter(|d| **d < start).map(|d| (Kind::Snap, *d));
    let bases = bases.iter().rev().filter(|b| **b < start).map(|b| (Kind::Base, *b));
    let mut removed = Vec::new();
    let snaps = deltas.chain(bases).filter(|(_, i)| below(floor, *i));
    for (kind, i) in sides.into_iter().chain(snaps) {
        if std::fs::remove_file(dir.join(file_name(kind, i))).is_ok() {
            removed.push(local_path(group, kind, i));
        }
        if kind == Kind::Base {
            let _ = std::fs::remove_file(dir.join(sidecar_name(i)));
        }
    }
    if !removed.is_empty() {
        std::fs::File::open(&dir).and_then(|d| d.sync_all()).map_err(|e| format!("sync {}: {e}", dir.display()))?;
    }
    Ok(removed)
}

/// The first log entry a restore of `s`'s group here needs to replay: the
/// log's first (S3 has a snapshot of all before it), or the one after the
/// newest whole snapshot this leader wrote.
fn replays_from(s: &GroupStatus) -> LogIndex {
    let after_whole = s.snap_whole.map_or(0, |w| w.0 + 1);
    LogIndex(after_whole.max(s.first_index.0))
}

/// Prune the snapshot files of every group ([`prune_snapshots`]), but none
/// of a loading one: its engine is reading them, and its first index is not
/// final yet. Local files only, so it goes on while the stores are away.
/// Blocking. Returns the files removed (the engine must be told) and the
/// lines to log.
pub fn prune_pass(data_dir: &str, statuses: &[GroupStatus]) -> (Vec<String>, Vec<String>) {
    let (mut removed, mut lines) = (Vec::new(), Vec::new());
    for s in statuses.iter().filter(|s| !s.loading) {
        match prune_snapshots(data_dir, s.group, replays_from(s), s.snap_floor) {
            Ok(files) => removed.extend(files),
            Err(e) => lines.push(format!("prune: snapshots of group {}: {e}", s.group.0)),
        }
    }
    if !removed.is_empty() {
        lines.push(format!("prune: removed {} snapshot files", removed.len()));
    }
    (removed, lines)
}

/// Where a keeper without a cursor starts (inclusive) on a group's warm
/// segments, from the local files:
/// - the lowest local segment younger than `window` (file mtime, as
///   archive judges age). Everything below it was archived or is past the
///   window; everything from it on is checked, so a gap inside the window
///   (a crash mid-download) is still fetched;
/// - with none that young (the node was down longer than the window), the
///   newest local segment: older ones were had and archived;
/// - with no local segment at all, `None`: a new keeper back-fills every
///   segment (nothing local tells where the window starts).
///
/// Downloads and the engine write segments in index order, so local
/// in-window segments have no older missing neighbour inside the window.
fn warm_start(data_dir: &str, group: GroupId, window: Duration, now: SystemTime) -> Result<Option<LogIndex>, String> {
    let dir = format!("warm/{}", group.0);
    let failed = |e: std::io::Error| format!("{dir}: {e}");
    let entries = match std::fs::read_dir(Path::new(data_dir).join(&dir)) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(failed(e)),
    };
    let mut young: Option<LogIndex> = None;
    let mut newest: Option<LogIndex> = None;
    for e in entries {
        let e = e.map_err(failed)?;
        let Some(index) = e.file_name().to_str().and_then(parse_warm_name) else { continue };
        newest = newest.max(Some(index));
        // An unreadable or future mtime counts as young, as in `archive`.
        let age = e.metadata().ok().and_then(|m| m.modified().ok()).and_then(|t| now.duration_since(t).ok());
        if age.is_none_or(|a| a < window) {
            young = Some(young.map_or(index, |y| y.min(index)));
        }
    }
    Ok(young.or(newest))
}

/// S3 has this long to answer the listing of a reader's next segment. An
/// engine asks once and waits for the answer, so one that never comes would
/// hold the reader until the store client gives up, minutes later. Less than
/// the time after which the engine sends the question again.
const NEXT_SEGMENT_WAIT: Duration = Duration::from_secs(5);

/// The first warm segment of `group` named after `after` and below
/// `below` (both exclusive), for a feed reader whose last record is at
/// `read` (`FromEngine::NextSegment`): the local folder's first, if its
/// header says that no record between lies in another one, so what is on
/// this disk is read whatever S3 does. Else the lower of it and the S3
/// listings' first under `prefix` across `home_s3` (`stores[0]`) and any
/// answering backup stores: `home_s3` must answer so a lagging backup store
/// never causes feed readers to permanently skip warm segments not yet copied
/// there, while taking the minimum across answering stores still recovers an
/// archived segment lost from `home_s3`.
pub async fn next_segment<S: ObjectStore>(
    stores: &[Arc<S>],
    data_dir: &str,
    group: GroupId,
    prefix: &str,
    (after, read, below): (LogIndex, LogIndex, Option<LogIndex>),
) -> Result<Option<LogIndex>, String> {
    let counts = |i: &LogIndex| *i > after && below.is_none_or(|b| *i < b);
    let local = first_local_segment(data_dir, group, counts)?;
    if local.is_some_and(|seg| segment_follows(data_dir, group, seg, read)) {
        return Ok(local);
    }
    if stores.is_empty() {
        return Err("no store".into());
    }
    let start = format!("{prefix}{:020}", after.0);
    let mut lists = tokio::task::JoinSet::new();
    for (idx, store) in stores.iter().enumerate() {
        let (store, prefix, start) = (store.clone(), prefix.to_string(), start.clone());
        lists.spawn(async move {
            let listed = tokio::time::timeout(NEXT_SEGMENT_WAIT, store.list(&prefix, Some(&start), 1)).await;
            let res = listed
                .map_err(|_| format!("listing {prefix}: no answer in {NEXT_SEGMENT_WAIT:?}"))
                .and_then(|r| r.map_err(|e| format!("listing {prefix}: {e}")));
            (idx, res)
        });
    }
    let mut stored: Option<LogIndex> = None;
    let mut home_ok = false;
    let mut home_err = None;
    while let Some(done) = lists.join_next().await {
        match done {
            Ok((idx, Ok(listed))) => {
                if idx == 0 {
                    home_ok = true;
                }
                if let Some(i) = listed.first().and_then(|k| parse_object_key(prefix, k)).filter(counts) {
                    stored = Some(stored.map_or(i, |s| s.min(i)));
                }
            }
            Ok((0, Err(e))) => home_err = Some(e),
            Ok((_, Err(_))) => {}
            Err(e) => {
                home_err.get_or_insert_with(|| format!("listing {prefix}: {e}"));
            }
        }
    }
    if !home_ok {
        return Err(home_err.unwrap_or_else(|| format!("listing {prefix}: home store did not answer")));
    }
    Ok(match (local, stored) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    })
}

/// True if the header of local segment `seg` says that no feed record after
/// the one at `read` lies before it (`warm::follows`). A file that cannot be
/// read says nothing.
fn segment_follows(data_dir: &str, group: GroupId, seg: LogIndex, read: LogIndex) -> bool {
    let path = Path::new(data_dir).join(segment_path(group, seg));
    let mut head = Vec::with_capacity(SEG_HEAD_BYTES);
    let got = std::fs::File::open(path).and_then(|f| f.take(SEG_HEAD_BYTES as u64).read_to_end(&mut head));
    got.is_ok() && follows(&head, read)
}

/// The first local warm segment of `group` that `counts`. No folder means
/// none; a folder or entry that cannot be read is an error, since the
/// segment it hides may be one S3 lacks.
fn first_local_segment(data_dir: &str, group: GroupId, counts: impl Fn(&LogIndex) -> bool) -> Result<Option<LogIndex>, String> {
    let dir = Path::new(data_dir).join(format!("warm/{}", group.0));
    let entries = match std::fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("listing {}: {e}", dir.display())),
    };
    let names = entries.map(|entry| entry.map(|e| e.file_name()));
    first_segment_named(names, counts).map_err(|e| format!("listing {}: {e}", dir.display()))
}

/// The lowest segment name among a folder's entry `names` that `counts`.
/// An entry that fails to list fails it all: it may be the lowest.
fn first_segment_named(names: impl Iterator<Item = std::io::Result<std::ffi::OsString>>, counts: impl Fn(&LogIndex) -> bool) -> std::io::Result<Option<LogIndex>> {
    let mut first = None;
    for name in names {
        if let Some(i) = name?.to_str().and_then(parse_warm_name).filter(&counts) {
            first = Some(first.map_or(i, |f: LogIndex| f.min(i)));
        }
    }
    Ok(first)
}

/// Key of the group's newest local block file (by `gen`), if any.
fn newest_block(data_dir: &str, group: GroupId) -> Result<Option<String>, String> {
    Ok(local_blocks(data_dir, group)?.into_iter().map(|id| (id.gen, id.key())).max().map(|(_, k)| k))
}

/// Download block file `id` to its path if the store has it. A copy that
/// is not the file its name states (length and CRC) is never kept.
async fn download_block<S: ObjectStore>(store: &S, data_dir: &str, id: &FileId) -> Result<bool, FetchFailed> {
    let key = id.key();
    let tmp = tmp_path(data_dir, &key);
    let result = match store.get_to_file(&key, &tmp).await {
        Ok(None) => Ok(false),
        Ok(Some(d)) if (d.len, d.crc) == (id.len, id.crc) => publish(&tmp, data_dir, &key).await.map(|()| true).map_err(FetchFailed::from),
        Ok(Some(d)) => Err(FetchFailed::damaged(&key, &d)),
        Err(e) => Err(e.to_string().into()),
    };
    if !matches!(result, Ok(true)) {
        let _ = tokio::fs::remove_file(&tmp).await;
    }
    result
}

/// S3 key of a group's dead list: the block files the leader's state lists
/// as dead (at most the last hour's) and that are not on its disk any more,
/// one key per line. The leader rewrites it as it changes, and the members
/// remove theirs, each once every store has it (the leader may never have had
/// one). What is on no such list any more goes by [`KeptBlocks`].
pub fn dead_list_key(group: GroupId) -> String {
    format!("runs/{}/dead-list", group.0)
}

/// S3 key of the [`KeptBlocks`] of a group, which the leader writes for its
/// keepers.
pub fn kept_blocks_key(group: GroupId) -> String {
    format!("runs/{}/kept", group.0)
}

/// Which block files the members of a group keep, as its leader's state
/// tells (`FromEngine::KeptBlocks`). It says so of every file, so one that
/// this member did not hear was dead goes too, whatever kept it from that.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeptBlocks {
    /// A file with a `gen` from here on may be newer than the list: kept.
    pub below: LogIndex,
    /// The files kept, sorted.
    pub files: Vec<FileId>,
}

impl KeptBlocks {
    /// Whether the members keep a copy of block file `id` of this group.
    pub fn keeps(&self, id: &FileId) -> bool {
        id.gen >= self.below || self.files.binary_search(id).is_ok()
    }

    /// The object's bytes: `below`, then the files' keys, one per line.
    fn encode(&self) -> Vec<u8> {
        let mut out = format!("{}\n", self.below.0);
        for id in &self.files {
            out.push_str(&id.key());
            out.push('\n');
        }
        out.into_bytes()
    }

    /// The list of `group` in an object's bytes; `None` for anything else.
    fn decode(group: GroupId, bytes: &[u8]) -> Option<Self> {
        let mut lines = std::str::from_utf8(bytes).ok()?.lines();
        let below = LogIndex(lines.next()?.parse().ok()?);
        let files: Vec<FileId> = lines.map(|key| FileId::parse(key).filter(|id| id.group == group)).collect::<Option<_>>()?;
        files.is_sorted().then_some(Self { below, files })
    }
}

/// Per group led here, the list to work on in the next GC pass.
pub type KeptLists = Arc<Mutex<BTreeMap<GroupId, KeptBlocks>>>;

/// Per group not led here, the local block files that its members do not
/// keep, for the next GC pass.
pub type Unkept = Arc<Mutex<BTreeMap<GroupId, Vec<FileId>>>>;

/// Per group not led here, the dead list that its leader last wrote: the list's
/// length and CRC, and the files on it that no GC pass has removed yet.
pub type DeadLists = Arc<Mutex<BTreeMap<GroupId, (ObjectMeta, BTreeSet<FileId>)>>>;

/// The groups this engine left since each keeper last asked.
#[derive(Clone)]
pub struct LeftGroups(Arc<Vec<Mutex<BTreeSet<GroupId>>>>);

impl LeftGroups {
    /// For this many keepers.
    pub fn new(keepers: usize) -> Self {
        Self(Arc::new((0..keepers).map(|_| Mutex::default()).collect()))
    }

    /// This engine left `group`.
    pub fn add(&self, group: GroupId) {
        self.0.iter().for_each(|of| _ = lock(of).insert(group));
    }

    /// Those that keeper number `keeper` did not hear of yet.
    pub fn take(&self, keeper: usize) -> BTreeSet<GroupId> {
        self.0.get(keeper).map(|of| std::mem::take(&mut *lock(of))).unwrap_or_default()
    }
}

/// S3 key of a group's warm floor ([`Floor`]), which the leader writes for
/// its keepers.
pub fn floor_key(group: GroupId) -> String {
    format!("warm/{}/floor", group.0)
}

/// Where a group's covered warm segments end (the GC contract): a segment
/// below the floor holds no live slice run of the group, so its local copy
/// may go once every store has it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Floor {
    /// Not known (no leader status, no floor object): only the warm window
    /// applies.
    #[default]
    Unknown,
    /// Every closed segment is covered.
    All,
    /// Segments with a lower index are covered.
    Below(LogIndex),
}

impl Floor {
    /// A leader's own floor (`GroupStatus.warm_floor`; `None` = no key has
    /// a slice run of the group, so every closed segment is covered).
    /// `Unknown` while its state loads (its `None` means nothing then).
    pub fn of_leader(status: &GroupStatus) -> Floor {
        if status.loading {
            return Floor::Unknown;
        }
        status.warm_floor.map_or(Floor::All, Floor::Below)
    }

    /// The floor a leader gives its keepers: its own, lowered to its lowest
    /// `keep_warm` segment, as keepers do not see that list.
    pub fn for_keepers(status: &GroupStatus) -> Floor {
        if status.loading {
            return Floor::Unknown;
        }
        let keep = status.keep_warm.iter().min().copied();
        status.warm_floor.into_iter().chain(keep).min().map_or(Floor::All, Floor::Below)
    }

    /// True if segment `index` is covered.
    pub fn covers(self, index: LogIndex) -> bool {
        match self {
            Floor::Unknown => false,
            Floor::All => true,
            Floor::Below(f) => index < f,
        }
    }

    /// The floor object's bytes: `all`, or the index in decimal.
    fn encode(self) -> Option<Vec<u8>> {
        match self {
            Floor::Unknown => None,
            Floor::All => Some(b"all".to_vec()),
            Floor::Below(f) => Some(f.0.to_string().into_bytes()),
        }
    }

    /// The floor in an object's bytes; `Unknown` for anything else.
    pub(crate) fn decode(bytes: &[u8]) -> Floor {
        match std::str::from_utf8(bytes) {
            Ok("all") => Floor::All,
            Ok(n) => n.parse().map_or(Floor::Unknown, |n| Floor::Below(LogIndex(n))),
            Err(_) => Floor::Unknown,
        }
    }
}

/// A group's floor as its leader last wrote it; `Unknown` if there is none.
pub async fn read_floor<S: ObjectStore>(store: &S, data_dir: &str, group: GroupId) -> Result<Floor, String> {
    Ok(get_small(store, data_dir, &floor_key(group)).await?.map_or(Floor::Unknown, |b| Floor::decode(&b)))
}

/// A small object's bytes (`None` if there is none), through a temp file.
async fn get_small<S: ObjectStore>(store: &S, data_dir: &str, key: &str) -> Result<Option<Vec<u8>>, FetchFailed> {
    let tmp = tmp_path(data_dir, key);
    let result = match store.get_to_file(key, &tmp).await {
        Ok(None) => Ok(None),
        Ok(Some(d)) if d.intact() => tokio::fs::read(&tmp).await.map(Some).map_err(|e| format!("read {key}: {e}").into()),
        Ok(Some(d)) => Err(FetchFailed::damaged(key, &d)),
        Err(e) => Err(format!("{key}: {e}").into()),
    };
    let _ = tokio::fs::remove_file(&tmp).await;
    result
}

/// The [`KeptBlocks`] of `group` as its leader last wrote them; `None` if it
/// wrote none yet.
async fn read_kept<S: ObjectStore>(store: &S, data_dir: &str, group: GroupId) -> Result<Option<KeptBlocks>, FetchFailed> {
    let bytes = get_small(store, data_dir, &kept_blocks_key(group)).await?;
    Ok(bytes.and_then(|b| KeptBlocks::decode(group, &b)))
}

/// The block files on the dead list of `group` in `store`.
async fn read_dead<S: ObjectStore>(store: &S, data_dir: &str, group: GroupId) -> Result<BTreeSet<FileId>, FetchFailed> {
    let bytes = get_small(store, data_dir, &dead_list_key(group)).await?.unwrap_or_default();
    Ok(String::from_utf8_lossy(&bytes).lines().filter_map(FileId::parse).filter(|id| id.group == group).collect())
}

/// Put a small object once, over one with other contents (no retry loop:
/// the caller's next pass tries again), through a temp file.
async fn put_small<S: ObjectStore>(store: &S, data_dir: &str, key: &str, bytes: &[u8], rule: PutRule) -> Result<(), String> {
    let tmp = tmp_path(data_dir, key);
    let result = async {
        tokio::fs::write(&tmp, bytes).await.map_err(|e| format!("write {key}: {e}"))?;
        let crc = crc32c::crc32c(bytes);
        match put_and_verify(store, key, &tmp, bytes.len() as u64, crc, rule).await.map_err(|e| format!("{key}: {e}"))? {
            Put::Done => Ok(()),
            Put::Differs(_) | Put::NotVisible => Err(format!("{key} not visible after the put")),
        }
    }
    .await;
    let _ = tokio::fs::remove_file(&tmp).await;
    result
}

/// Remove the local file at `rel`, durably. `Ok(false)` if it was not
/// there (deletes repeat: the state lists a dead file for an hour).
pub(crate) async fn remove_local(data_dir: &str, rel: &str) -> Result<bool, String> {
    let path = resolve(data_dir, rel)?;
    match tokio::fs::remove_file(&path).await {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(format!("remove {rel}: {e}")),
    }
    // Else a crash could bring the file back after the state forgot it.
    if let Some(dir) = path.parent() {
        sync_dir(dir).await.map_err(|e| format!("sync dir of {rel}: {e}"))?;
    }
    Ok(true)
}

/// Remove the local copy of block file `id`, dead or not kept, once each of
/// `stores` holds it: a key that moved to another group may still need it, and this
/// may be the last copy of one that S3 lost. `Ok(false)` if there is none
/// here. An error keeps it (the next pass tries again).
async fn remove_dead_file<S: ObjectStore>(stores: &[Arc<S>], data_dir: &str, id: &FileId) -> Result<bool, String> {
    let key = id.key();
    let path = resolve(data_dir, &key)?;
    if !tokio::fs::try_exists(&path).await.map_err(|e| format!("{key}: {e}"))? {
        return Ok(false);
    }
    for store in stores {
        if verifies(store.head(&key).await.map_err(|e| format!("{key}: {e}"))?, id.len, id.crc) {
            continue;
        }
        if file_crc(&path).await.map_err(|e| format!("{key}: {e}"))? != (id.len, id.crc) {
            return Err(format!("{key} is damaged here and S3 lacks it: kept"));
        }
        match put_and_verify(store.as_ref(), &key, &path, id.len, id.crc, PutRule::CreateOnly).await {
            Ok(Put::Done) => eprintln!("plinth-helper: {key} was not in S3: stored again"),
            Ok(_) => return Err(format!("ALARM: {key} in S3 has other contents: kept here")),
            Err(e) => return Err(format!("{key}: {e}")),
        }
    }
    remove_local(data_dir, &key).await
}

/// [`remove_dead_file`] for each of `files`, as long as every store answers:
/// none goes before each holds it. Those that were here are added to `changed`.
/// Returns those that are not here any more; a failure is logged.
async fn drop_blocks<S: ObjectStore>(stores: &[Arc<S>], data_dir: &str, files: Vec<FileId>, changed: &mut Vec<String>) -> BTreeSet<FileId> {
    let mut gone = BTreeSet::new();
    for id in files {
        if stores.iter().any(|s| s.is_away()) {
            break;
        }
        match remove_dead_file(stores, data_dir, &id).await {
            Ok(removed) => {
                changed.extend(removed.then(|| id.key()));
                gone.insert(id);
            }
            Err(e) => eprintln!("plinth-helper: gc: {e}"),
        }
    }
    gone
}

/// The local block files of `group`, sorted: those its members keep and the
/// others.
fn split_blocks(data_dir: &str, group: GroupId, keep: &KeptBlocks) -> Result<(Vec<FileId>, Vec<FileId>), String> {
    let mut files = tokio::task::block_in_place(|| local_blocks(data_dir, group))?;
    files.sort_unstable();
    Ok(files.into_iter().partition(|id| keep.keeps(id)))
}

/// The leader side of GC, one pass per GC pass
/// ([`gc_pass`]) over the groups this node leads: remove the block files the
/// state lists as dead (`GroupStatus.dead_blocks`, sent every 30 s and at
/// once by a new leader; `None` in the statuses between), then write the
/// group's dead list and warm floor for its keepers; once an hour also what
/// else its members do not keep ([`KeptBlocks`]). Of the other groups it
/// removes what their keeper found ([`DeadLists`], [`Unkept`]).
/// Nothing is deleted from S3. What it did is kept in memory only, so after
/// a restart it repeats the removals (missing files are fine).
#[derive(Default)]
pub struct Collector {
    groups: BTreeMap<GroupId, Collected>,
    /// Lists of block files to keep that no pass has seen yet.
    kept: KeptLists,
    /// What the keeper found to be removed.
    dead: DeadLists,
    unkept: Unkept,
    /// Files removed since the last `take_changed`.
    changed: Vec<String>,
}

/// What a [`Collector`] did for one led group.
#[derive(Default)]
struct Collected {
    /// Dead block files that are not here any more (pruned to the state's
    /// current list).
    removed: BTreeSet<String>,
    /// Dead files that stay on the dead list, though the state may have
    /// forgotten them, until every store has a list of the files to keep
    /// without them: a member would fetch them again.
    still_listed: BTreeSet<FileId>,
    /// The dead list object last written to every store.
    list: Option<Vec<u8>>,
    /// The floor object last written to every store.
    floor: Option<Vec<u8>>,
}

impl Collector {
    /// A collector that takes the lists of block files to keep from `kept`.
    pub fn new(kept: KeptLists) -> Self {
        Self { kept, ..Self::default() }
    }

    /// Remove what this keeper finds that the members of its groups do not
    /// keep.
    pub fn with_keeper(mut self, keeper: &Keeper) -> Self {
        (self.dead, self.unkept) = (keeper.dead_lists.clone(), keeper.unkept.clone());
        self
    }

    /// Relative paths of the files removed since the last call (the engine
    /// must be told).
    pub fn take_changed(&mut self) -> Vec<String> {
        std::mem::take(&mut self.changed)
    }

    /// One pass over the groups. Returns how many local files were removed; a
    /// group's error does not stop the others (the first is returned after the
    /// pass).
    pub async fn pass<S: ObjectStore>(&mut self, stores: &[Arc<S>], data_dir: &str, statuses: &[GroupStatus]) -> Result<usize, String> {
        let led: Vec<&GroupStatus> = statuses.iter().filter(|s| s.role == Role::Leader).collect();
        // A group led again later rewrites its objects.
        self.groups.retain(|g, _| led.iter().any(|s| s.group == *g));
        let mut kept = std::mem::take(&mut *lock(&self.kept));
        let (before, mut first_err) = (self.changed.len(), None);
        for s in led {
            let keep = kept.remove(&s.group);
            if let Err(e) = self.collect_group(stores, data_dir, s, keep.as_ref()).await {
                first_err.get_or_insert(format!("group {}: {e}", s.group.0));
                if let Some(keep) = keep {
                    // For the next pass, unless a newer one came.
                    lock(&self.kept).entry(s.group).or_insert(keep);
                }
            }
        }
        let mut unkept = std::mem::take(&mut *lock(&self.unkept));
        for s in statuses.iter().filter(|s| s.role != Role::Leader) {
            let mut files = unkept.remove(&s.group).unwrap_or_default();
            files.extend(lock(&self.dead).get(&s.group).iter().flat_map(|(_, dead)| dead));
            let gone = drop_blocks(stores, data_dir, files, &mut self.changed).await;
            if let Some((_, dead)) = lock(&self.dead).get_mut(&s.group) {
                dead.retain(|id| !gone.contains(id));
            }
        }
        first_err.map_or(Ok(self.changed.len() - before), Err)
    }

    /// Remove the block files of the group that the state lists as dead and,
    /// with a list of those to `keep`, the others that are not on it, each
    /// once every store holds it; what fails waits for the next list. Then
    /// tell the keepers.
    async fn collect_group<S: ObjectStore>(&mut self, stores: &[Arc<S>], data_dir: &str, s: &GroupStatus, keep: Option<&KeptBlocks>) -> Result<(), String> {
        let Self { groups, changed, .. } = self;
        let c = groups.entry(s.group).or_default();
        if let Some(list) = &s.dead_blocks {
            c.remove_dead(changed, stores, data_dir, s.group, list).await;
        }
        if let Some(keep) = keep {
            match split_blocks(data_dir, s.group, keep) {
                Ok((_, unkept)) => {
                    drop_blocks(stores, data_dir, unkept, changed).await;
                }
                Err(e) => eprintln!("plinth-helper: gc: {e}"),
            }
            // In use again.
            c.still_listed.retain(|id| keep.files.binary_search(id).is_err());
        }
        c.tell_keepers(stores, data_dir, s, keep).await
    }
}

impl Collected {
    /// Remove the files of the state's full dead `list`. One that could not
    /// be removed yet is not noted as removed.
    async fn remove_dead<S: ObjectStore>(&mut self, changed: &mut Vec<String>, stores: &[Arc<S>], data_dir: &str, group: GroupId, list: &[String]) {
        // Only this group's block files (the state names only those).
        let dead: BTreeMap<&str, FileId> =
            list.iter().filter_map(|k| FileId::parse(k).filter(|id| id.group == group).map(|id| (k.as_str(), id))).collect();
        let (removed, forgotten): (BTreeSet<_>, BTreeSet<_>) = std::mem::take(&mut self.removed).into_iter().partition(|k| dead.contains_key(k.as_str()));
        self.removed = removed;
        self.still_listed.extend(forgotten.iter().filter_map(|k| FileId::parse(k)));
        let left = dead.into_iter().filter(|(key, _)| !self.removed.contains(*key)).map(|(_, id)| id).collect();
        let gone = drop_blocks(stores, data_dir, left, changed).await;
        self.removed.extend(gone.iter().map(FileId::key));
    }

    /// Write what the keepers read of the group to every store: what changed
    /// and, with a new list of the files to `keep`, all of it, as a store may
    /// have lost or damaged it. One store that fails holds back no other.
    async fn tell_keepers<S: ObjectStore>(&mut self, stores: &[Arc<S>], data_dir: &str, s: &GroupStatus, keep: Option<&KeptBlocks>) -> Result<(), String> {
        if let (None, Some(_), Some(home)) = (&self.list, &s.dead_blocks, stores.first()) {
            // From before this helper's start, or from the last leader's.
            match read_dead(home.as_ref(), data_dir, s.group).await {
                Ok(listed) => self.still_listed.extend(listed),
                Err(FetchFailed::Damaged { .. }) => {}
                Err(e) => return Err(e.to_string()),
            }
        }
        let list = (self.list.is_some() || s.dead_blocks.is_some()).then(|| self.dead_list());
        let floor = Floor::for_keepers(s).encode().or_else(|| self.floor.clone());
        let mut objects: Vec<(String, &[u8])> = Vec::new();
        let kept = keep.map(KeptBlocks::encode);
        objects.extend(kept.as_ref().map(|bytes| (kept_blocks_key(s.group), bytes.as_slice())));
        for (key, now, was) in [(dead_list_key(s.group), &list, &self.list), (floor_key(s.group), &floor, &self.floor)] {
            objects.extend(now.as_ref().filter(|_| keep.is_some() || now != was).map(|bytes| (key, bytes.as_slice())));
        }
        let rule = if keep.is_some() { PutRule::Rewrite } else { PutRule::Replace };
        let mut written = Ok(());
        for store in stores {
            written = written.and(put_all(store.as_ref(), data_dir, &objects, rule).await);
        }
        written?;
        (self.list, self.floor) = (list, floor);
        if let Some(keep) = keep {
            self.still_listed.retain(|id| id.gen >= keep.below);
        }
        Ok(())
    }

    /// The dead list object.
    fn dead_list(&self) -> Vec<u8> {
        let names: BTreeSet<String> = self.removed.iter().cloned().chain(self.still_listed.iter().map(FileId::key)).collect();
        names.iter().flat_map(|name| [name, "\n"]).collect::<String>().into_bytes()
    }
}

/// [`put_small`] for each of `objects`, up to the first that fails.
async fn put_all<S: ObjectStore>(store: &S, data_dir: &str, objects: &[(String, &[u8])], rule: PutRule) -> Result<(), String> {
    for (key, bytes) in objects {
        put_small(store, data_dir, key, bytes, rule).await?;
    }
    Ok(())
}

/// One GC pass of a helper, whatever its groups' roles (every
/// `archive_scan_ms`): the leader side of block GC ([`Collector`]), then the
/// warm archive by floor and window ([`archive`]; keepers' floors from the
/// home store, `stores[0]`). Another DC's store that does not answer holds
/// back the files it may lack, not the pass ([`ForPass`]). Returns the files
/// removed (the engine must be told) and the lines to log: one per led group
/// ([`gc_lines`]) and any error.
pub async fn gc_pass<S: ObjectStore>(
    collector: &mut Collector,
    stores: &[Arc<S>],
    data_dir: &str,
    window: Duration,
    statuses: &[GroupStatus],
) -> (Vec<String>, Vec<String>) {
    let (stores, mut lines) = (&ForPass::of(stores), Vec::new());
    if let Err(e) = collector.pass(stores, data_dir, statuses).await {
        lines.push(format!("gc: blocks: {e}"));
    }
    let mut removed = collector.take_changed();
    let rules = match stores.first() {
        Some(home) => warm_rules(home.as_ref(), data_dir, statuses).await,
        None => BTreeMap::new(),
    };
    match archive(stores, data_dir, window, &rules).await {
        Ok(segments) => removed.extend(segments),
        Err(e) => lines.push(format!("gc: archive: {e}")),
    }
    let away = stores.iter().filter(|s| s.is_away());
    lines.extend(away.map(|s| format!("gc: the store of DC {} does not answer: files that it may lack stay here", s.dc().0)));
    lines.extend(gc_lines(statuses, &removed));
    (removed, lines)
}

/// One line per led group: the dead names its last status carried (`none`:
/// no list yet), the block files and warm segments this pass removed, and
/// its floor; then the copies removed for groups this node does not lead.
/// With no group led, one line says so (statuses may not arrive at all).
pub fn gc_lines(statuses: &[GroupStatus], removed: &[String]) -> Vec<String> {
    let mut blocks: BTreeMap<GroupId, usize> = BTreeMap::new();
    let mut segments: BTreeMap<GroupId, usize> = BTreeMap::new();
    let group_under = |prefix: &str, path: &str| path.strip_prefix(prefix).and_then(|p| p.split_once('/')).and_then(|(g, _)| g.parse().ok()).map(GroupId);
    for path in removed {
        if let Some(id) = FileId::parse(path) {
            *blocks.entry(id.group).or_default() += 1;
        } else if let Some(group) = group_under("warm/", path) {
            *segments.entry(group).or_default() += 1;
        }
    }
    let mut lines = Vec::new();
    for s in statuses.iter().filter(|s| s.role == Role::Leader) {
        let dead = s.dead_blocks.as_ref().map_or("none".to_string(), |d| d.len().to_string());
        let floor = match Floor::of_leader(s) {
            Floor::Unknown => "unknown".to_string(),
            Floor::All => "all".to_string(),
            Floor::Below(f) => f.0.to_string(),
        };
        let (b, sg) = (blocks.remove(&s.group).unwrap_or(0), segments.remove(&s.group).unwrap_or(0));
        lines.push(format!("gc: group {} dead names {dead}, removed {b} blocks, {sg} segments, floor {floor}", s.group.0));
    }
    if lines.is_empty() {
        lines.push(format!("gc: no group led here ({} statuses)", statuses.len()));
    }
    let others = blocks.values().chain(segments.values()).sum::<usize>();
    if others > 0 {
        lines.push(format!("gc: removed {others} copies of groups not led here"));
    }
    lines
}

/// Local warm segment indexes of a group (tests: the keeper never reads
/// the directory, see `sync_group`).
#[cfg(test)]
fn local_warm(data_dir: &str, group: GroupId) -> BTreeSet<LogIndex> {
    let Ok(entries) = std::fs::read_dir(Path::new(data_dir).join(format!("warm/{}", group.0))) else { return BTreeSet::new() };
    entries.flatten().filter_map(|e| e.file_name().to_str().and_then(parse_warm_name)).collect()
}

/// Every S3 key under `prefix` after `after`, in order.
pub(crate) async fn list_all<S: ObjectStore>(store: &S, prefix: &str, after: Option<String>) -> Result<Vec<String>, String> {
    list_until(store, prefix, after, None).await
}

/// Keys asked for in one listing (S3's most).
pub(crate) const LIST_PAGE: usize = 1000;

/// Every S3 key under `prefix` after `after` and below `end`, in order;
/// listing stops at the first key at or past `end`.
pub(crate) async fn list_until<S: ObjectStore>(store: &S, prefix: &str, after: Option<String>, end: Option<&str>) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    let mut after = after;
    loop {
        let page = store.list(prefix, after.as_deref(), LIST_PAGE).await.map_err(|e| e.to_string())?;
        let full = page.len() == LIST_PAGE;
        after = page.last().cloned();
        for key in page {
            if end.is_some_and(|e| key.as_str() >= e) {
                return Ok(out);
            }
            out.push(key);
        }
        if !full {
            return Ok(out);
        }
    }
}

/// Keepers, learners and candidates keep local copies of their groups'
/// objects, so a takeover reads local files: the newest base,
/// every delta after it (`sync_snapshots`), every warm segment and every block
/// file (`sync_history`, whose downloads may take hours: another keeper does
/// that, so that no snapshot waits for them). A node
/// that becomes keeper of an existing group back-fills all of that on its
/// first pass; later passes list only keys after a per-(group, DC, kind)
/// cursor (per group for block files). Cursors are in memory: after a
/// restart the warm cursor starts from the local files (see
/// `warm_start`), so segments archived past the window are not
/// downloaded again; the block cursor starts where the leader's list of the
/// files to keep ends (`look`). Of a group led here only the block files on
/// that list are fetched: a leader may take over before it has them all, and
/// writes the rest itself. What is remembered of a group goes when this
/// engine leaves it.
pub struct Keeper {
    /// The archive window (`warm_window_ms`).
    window: Duration,
    cursors: BTreeMap<(GroupId, Kind), String>,
    /// Per group, where block file listing restarts (block keys have no DC).
    blocks: BTreeMap<GroupId, BlockCursor>,
    /// The dead lists last read. The GC pass removes these files, as each store
    /// must hold them first, and this one never waits for another DC's.
    dead_lists: DeadLists,
    /// Per group, the look at which block files it keeps.
    looks: BTreeMap<GroupId, KeptLook>,
    /// The local files that the looks did not find on the lists: for the GC pass
    /// too.
    unkept: Unkept,
    /// Per group, the floor object last read (its length and CRC) and its value.
    floors: BTreeMap<GroupId, (ObjectMeta, Floor)>,
    /// Files created, replaced or removed since the last `take_changed`.
    changed: Vec<String>,
    /// Damaged objects met since the last `take_gaps`.
    gaps: BTreeSet<Gap>,
    /// True if this node leads a group now (the newest status, read live;
    /// `None`: only the pass's statuses count).
    leads: Option<Leads>,
}

/// How often a member reads which block files a group keeps (its leader
/// writes that as often).
const KEPT_LOOK_EVERY: Duration = Duration::from_secs(3600);

/// What a look at the [`KeptBlocks`] of a group left to do. It outlives a
/// pass that S3 cuts short.
struct KeptLook {
    /// When the next look is due.
    due: Instant,
    /// Files on the list that are not here, still to be fetched, last first.
    missing: Vec<FileId>,
}

/// Reads the newest status: true if this node leads the group.
pub type Leads = Arc<dyn Fn(GroupId) -> bool + Send + Sync>;

/// A keeper's block listing cursor of one group. Listing restarts at the
/// cursor's gen, not after the last name: two files can share a gen (an
/// abandoned job's and a later one's at the same applied index of an idle
/// group), and names of one gen sort by CRC, so a live file may sort before
/// one handled already. The names of that gen handled already are skipped.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct BlockCursor {
    /// The highest gen handled.
    gen: LogIndex,
    /// Names of that gen handled already.
    handled: BTreeSet<String>,
}

impl BlockCursor {
    /// A cursor at `key`'s gen with `key` handled (`None` if `key` is not a
    /// block file name).
    fn at(key: &str) -> Option<Self> {
        let id = FileId::parse(key)?;
        Some(Self { gen: id.gen, handled: BTreeSet::from([key.to_string()]) })
    }

    /// Note `key` (of block file `id`) as handled; a newer gen starts a new set.
    fn handle(&mut self, id: &FileId, key: String) {
        if id.gen > self.gen {
            self.gen = id.gen;
            self.handled.clear();
        }
        self.handled.insert(key);
    }
}

impl Keeper {
    /// A keeper with no cursors; `window` is the archive window.
    pub fn new(window: Duration) -> Self {
        Self { window, cursors: BTreeMap::new(), blocks: BTreeMap::new(), dead_lists: DeadLists::default(), looks: BTreeMap::new(), unkept: Unkept::default(), floors: BTreeMap::new(), changed: Vec::new(), gaps: BTreeSet::new(), leads: None }
    }

    /// Check the newest status with `leads` before removing a group's
    /// snapshot files.
    pub fn with_leads(mut self, leads: Leads) -> Self {
        self.leads = Some(leads);
        self
    }

    /// Relative paths of the files the passes since the last call created,
    /// replaced or removed, once each (the engine must be told).
    pub fn take_changed(&mut self) -> Vec<String> {
        std::mem::take(&mut self.changed)
    }

    /// The damaged objects the passes since the last call met: the members
    /// must be asked to replace them.
    pub fn take_gaps(&mut self) -> BTreeSet<Gap> {
        std::mem::take(&mut self.gaps)
    }

    /// Whether a download for `group` brought its file. A damaged object is
    /// passed over, or the group's later ones would wait for it: the members
    /// replace it in the store, where whoever needs it finds it then.
    fn got(&mut self, group: GroupId, result: Result<bool, FetchFailed>) -> Result<bool, String> {
        match result {
            Err(e @ FetchFailed::Damaged { .. }) => {
                self.gaps.extend(Gap::of(group, &e));
                Ok(false)
            }
            other => Ok(other?),
        }
    }

    /// This engine left these groups, and their files go with it: one that it
    /// joins again is mirrored from the start.
    pub fn forget(&mut self, left: &BTreeSet<GroupId>) {
        self.retain(|group| !left.contains(&group));
    }

    /// Forget how far it is with the groups that are not to `stay`.
    fn retain(&mut self, stay: impl Fn(GroupId) -> bool) {
        self.cursors.retain(|(group, _), _| stay(*group));
        self.blocks.retain(|group, _| stay(*group));
        lock(&self.dead_lists).retain(|group, _| stay(*group));
        self.looks.retain(|group, _| stay(*group));
        self.floors.retain(|group, _| stay(*group));
    }

    /// A pass over these groups begins: what it knew of any other is forgotten.
    pub fn begin(&mut self, statuses: &[GroupStatus]) {
        let here: BTreeSet<GroupId> = statuses.iter().map(|s| s.group).collect();
        self.retain(|group| here.contains(&group));
    }

    /// One pass over both, for tests: how many files were downloaded, or the
    /// first error.
    #[cfg(test)]
    pub async fn sync<S: ObjectStore>(&mut self, store: &S, data_dir: &str, statuses: &[GroupStatus]) -> Result<usize, String> {
        self.begin(statuses);
        let (mut n, mut first_err) = (0, None);
        for s in statuses {
            let snapshots = self.sync_snapshots(store, data_dir, s).await;
            let history = if snapshots.is_ok() { self.sync_history(store, data_dir, s).await } else { Ok(0) };
            match snapshots.and_then(|k| Ok(k + history?)) {
                Ok(k) => n += k,
                Err(e) => {
                    first_err.get_or_insert(format!("group {}: {e}", s.group.0));
                }
            }
        }
        first_err.map_or(Ok(n), Err)
    }

    /// The snapshots of a group led elsewhere. Returns how many files were
    /// downloaded.
    pub async fn sync_snapshots<S: ObjectStore>(&mut self, store: &S, data_dir: &str, s: &GroupStatus) -> Result<usize, String> {
        let group = s.group;
        if s.role == Role::Leader {
            return Ok(0);
        }
        let snap_dir = resolve(data_dir, &format!("snap/{}", group.0))?;
        // The newest local base or whole delta: nothing older is needed (a
        // pruned delta is never fetched again).
        let (deltas, start) = tokio::task::block_in_place(|| {
            scan_snaps(&snap_dir).map(|(bases, deltas)| {
                let start = chain_start(&snap_dir, &bases, &deltas, LogIndex(u64::MAX));
                (deltas, start)
            })
        })?;
        let mut n = 0;

        // The newest base after it; older ones are never needed.
        let mut floor = start.unwrap_or(LogIndex(0));
        let prefix = object_prefix(group, Kind::Base);
        let keys = list_all(store, &prefix, self.cursors.get(&(group, Kind::Base)).cloned()).await?;
        let mut newer: Vec<(LogIndex, &String)> = keys.iter().filter_map(|k| Some((parse_object_key(&prefix, k)?, k))).filter(|(i, _)| *i > floor).collect();
        while let Some((index, key)) = newer.pop() {
            let rel = local_path(group, Kind::Base, index);
            // An error leaves the cursors where they were: the base is
            // listed again next pass, never skipped.
            let result = download_verified(store, data_dir, key, &rel, None).await;
            if result == Ok(false) {
                // Listed but gone: list again next pass.
                self.cursors.remove(&(group, Kind::Base));
                return Err(format!("{key} vanished"));
            }
            if self.got(group, result)? {
                n += 1;
                self.changed.push(rel);
                floor = index;
                self.supersede(data_dir, group, index, start);
                break;
            }
        }
        if let Some(last) = keys.last() {
            self.cursors.insert((group, Kind::Base), last.clone());
        }

        // Every delta after the base that is not local.
        let start = object_key(group, Kind::Snap, floor);
        let after = self.cursors.get(&(group, Kind::Snap)).filter(|c| **c > start).cloned().unwrap_or(start);
        n += self.fetch_missing(store, data_dir, (group, Kind::Snap), after, |i| deltas.contains(&i)).await?;
        Ok(n + self.newest_side(store, data_dir, group).await?)
    }

    /// The group's segments and block files; of one led here, the block files
    /// it is to have and has not. A member that applies (a follower with its own
    /// copy of the state) writes its own segments: none is downloaded, or one
    /// could replace a file its writer has open. Returns how many files were
    /// downloaded.
    pub async fn sync_history<S: ObjectStore>(&mut self, store: &S, data_dir: &str, s: &GroupStatus) -> Result<usize, String> {
        let group = s.group;
        if s.role == Role::Leader {
            self.cursors.remove(&(group, Kind::Warm));
            self.look(store, data_dir, group).await?;
            return self.fetch_kept(store, data_dir, group).await;
        }
        if s.applies {
            self.cursors.remove(&(group, Kind::Warm));
            return self.sync_blocks(store, data_dir, group).await;
        }
        // Every warm segment that is not local and not covered by the
        // leader's floor (a new keeper back-fills the rest; covered ones
        // would only be removed again). Only keys past the cursor are looked at, each with one
        // `stat` of its own file: no directory scan (a group holds up to
        // ~130k segments), so a pass costs O(new segments).
        let window = self.window;
        let floor = self.floor(store, data_dir, group).await?;
        let floor_after = match floor {
            Floor::Below(f) => f.0.checked_sub(1).map(|i| object_key(group, Kind::Warm, LogIndex(i))),
            _ => None,
        };
        let mut after = match self.cursors.get(&(group, Kind::Warm)) {
            Some(c) => c.clone(),
            None => {
                // No cursor (first pass or a restart): one directory
                // scan per group, then the cursor carries on.
                let s = tokio::task::block_in_place(|| warm_start(data_dir, group, window, SystemTime::now()))?;
                // Listing is "after a key": start one below, so the
                // start segment itself is checked (it may be partial).
                s.and_then(|i| i.0.checked_sub(1)).map(|i| object_key(group, Kind::Warm, LogIndex(i))).unwrap_or_default()
            }
        };
        if let Some(fa) = floor_after.filter(|fa| *fa > after) {
            after = fa;
        }
        if !after.is_empty() {
            // Kept even if S3 has nothing yet: no rescan next pass.
            self.cursors.insert((group, Kind::Warm), after.clone());
        }
        // Only a `Below` floor: a stale `All` would cover a segment
        // written since, and the cursor would pass it for good.
        let n = self.fetch_missing(store, data_dir, (group, Kind::Warm), after, |i| matches!(floor, Floor::Below(f) if i < f)).await?;
        Ok(n + self.sync_blocks(store, data_dir, group).await?)
    }

    /// The new base at `index` replaces older local snapshot files, but not
    /// the chain this pass began with (from `start`): a node made leader
    /// meanwhile (its status says so only up to a status interval later)
    /// restored from it, and a RAM cache reads its units there.
    /// `prune_snapshots` removes that chain later. None at all if the newest
    /// status says this node leads the group now.
    fn supersede(&mut self, data_dir: &str, group: GroupId, index: LogIndex, start: Option<LogIndex>) {
        if self.leads.as_ref().is_some_and(|leads| leads(group)) {
            return;
        }
        if let Ok(removed) = tokio::task::block_in_place(|| cleanup_superseded(data_dir, group, index, start)) {
            self.changed.extend(removed);
        }
    }

    /// The group's block files: read which ones go, download the new ones.
    async fn sync_blocks<S: ObjectStore>(&mut self, store: &S, data_dir: &str, group: GroupId) -> Result<usize, String> {
        self.read_dead_list(store, data_dir, group).await?;
        self.look(store, data_dir, group).await?;
        Ok(self.fetch_kept(store, data_dir, group).await? + self.mirror_blocks(store, data_dir, group).await?)
    }

    /// The group's floor as its leader last wrote it, read again only when
    /// the object changed; `Unknown` if there is none.
    async fn floor<S: ObjectStore>(&mut self, store: &S, data_dir: &str, group: GroupId) -> Result<Floor, String> {
        let key = floor_key(group);
        let Some(meta) = store.head(&key).await.map_err(|e| format!("{key}: {e}"))? else { return Ok(Floor::Unknown) };
        if let Some((seen, floor)) = self.floors.get(&group) {
            if *seen == meta {
                return Ok(*floor);
            }
        }
        let floor = read_floor(store, data_dir, group).await?;
        self.floors.insert(group, (meta, floor));
        Ok(floor)
    }

    /// Read the block files the leader lists as dead (its dead list object),
    /// when that list changed since the last pass, for the GC pass. What it does
    /// not name any more goes with the next look.
    async fn read_dead_list<S: ObjectStore>(&mut self, store: &S, data_dir: &str, group: GroupId) -> Result<(), String> {
        let key = dead_list_key(group);
        let Some(meta) = store.head(&key).await.map_err(|e| format!("{key}: {e}"))? else { return Ok(()) };
        if lock(&self.dead_lists).get(&group).is_some_and(|(read, _)| *read == meta) {
            return Ok(());
        }
        // A newer list than this HEAD showed is read again too, which is
        // harmless.
        let dead = read_dead(store, data_dir, group).await?;
        lock(&self.dead_lists).insert(group, (meta, dead));
        Ok(())
    }

    /// Read which block files the group's members keep, if that is due: after
    /// a start and then once per `KEPT_LOOK_EVERY`. The list says of every
    /// file from before `below` whether it is kept, so the listing for new
    /// ones goes on from there. There is none before the leader wrote its
    /// first: then the listing finds them all.
    async fn look<S: ObjectStore>(&mut self, store: &S, data_dir: &str, group: GroupId) -> Result<(), String> {
        let now = Instant::now();
        if self.looks.get(&group).is_some_and(|look| now < look.due) {
            return Ok(());
        }
        let keep = match read_kept(store, data_dir, group).await {
            Ok(Some(keep)) => keep,
            Ok(None) => {
                self.looks.insert(group, KeptLook { due: now + KEPT_LOOK_EVERY, missing: Vec::new() });
                return Ok(());
            }
            // What the last look left to do stays right.
            Err(FetchFailed::Damaged { .. }) if self.looks.contains_key(&group) => return Ok(()),
            Err(e) => return Err(e.to_string()),
        };
        let (here, unkept) = split_blocks(data_dir, group, &keep)?;
        let mut missing: Vec<FileId> = keep.files.iter().rev().filter(|id| here.binary_search(id).is_err()).copied().collect();
        if !missing.is_empty() {
            // They died since the leader wrote the list.
            let dead = read_dead(store, data_dir, group).await?;
            missing.retain(|id| !dead.contains(id));
        }
        self.looks.insert(group, KeptLook { due: now + KEPT_LOOK_EVERY, missing });
        // Those that died while this member was away or cut off from S3, or its
        // leader was, and those of jobs that never applied.
        lock(&self.unkept).insert(group, unkept);
        let cursor = self.blocks.entry(group).or_default();
        if cursor.gen < keep.below {
            *cursor = BlockCursor { gen: keep.below, handled: BTreeSet::new() };
        }
        Ok(())
    }

    /// Download what the last look found on the list and not here: a new
    /// member lacks them all, others one that came to S3 after the listing
    /// went past its gen, was damaged there, or is in use again since a key
    /// came back.
    async fn fetch_kept<S: ObjectStore>(&mut self, store: &S, data_dir: &str, group: GroupId) -> Result<usize, String> {
        let mut n = 0;
        while let Some(id) = self.looks.get(&group).and_then(|look| look.missing.last().copied()) {
            let result = download_block(store, data_dir, &id).await;
            if result == Ok(false) {
                self.gaps.insert(Gap::lost(group));
            }
            if self.got(group, result)? {
                n += 1;
                self.changed.push(id.key());
            }
            if let Some(look) = self.looks.get_mut(&group) {
                look.missing.pop();
            }
        }
        Ok(n)
    }

    /// Download the group's new block files: they hold its folded history, so
    /// a takeover reads them locally. Names sort by `gen`, so a cursor finds
    /// the new ones; the listing restarts at the cursor's gen
    /// ([`BlockCursor`]). A file that shows up at a lower `gen` is from an
    /// earlier leader's job, which most often never applies: if it did, the
    /// next look finds it. Without a list of the files to keep the cursor
    /// starts at the newest local block file.
    async fn mirror_blocks<S: ObjectStore>(&mut self, store: &S, data_dir: &str, group: GroupId) -> Result<usize, String> {
        if let std::collections::btree_map::Entry::Vacant(e) = self.blocks.entry(group) {
            // No cursor (first pass or a restart): one directory scan,
            // kept even if S3 has nothing newer, so no rescan next pass.
            let start = tokio::task::block_in_place(|| newest_block(data_dir, group))?;
            if let Some(c) = start.as_deref().and_then(BlockCursor::at) {
                e.insert(c);
            }
        }
        let dir = format!("runs/{}/", group.0);
        // Listing is "after a key": the bare gen sorts before every name of it.
        let after = self.blocks.get(&group).map(|c| format!("{dir}{:020}", c.gen.0));
        let mut n = 0;
        // Block names start with their 20-digit gen and ':' sorts right
        // after '9': the listing ends before the GC objects (`dead-list`,
        // `kept`).
        for key in list_until(store, &dir, after, Some(&format!("{dir}:"))).await? {
            // Other names under `runs/` are not block files: skipped, and the
            // cursor stays.
            let Some(id) = FileId::parse(&key) else { continue };
            if self.blocks.get(&group).is_some_and(|c| c.handled.contains(&key)) {
                continue;
            }
            let missing = match tokio::fs::metadata(resolve(data_dir, &key)?).await {
                Ok(_) => false,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
                Err(e) => return Err(format!("{key}: {e}")),
            };
            if missing {
                let result = download_block(store, data_dir, &id).await;
                if self.got(group, result)? {
                    n += 1;
                    self.changed.push(key.clone());
                }
            }
            self.blocks.entry(group).or_default().handle(&id, key);
        }
        Ok(n)
    }

    /// Download keys under `prefix` after `after` that `have` says are not
    /// local, moving the cursor past each one handled.
    #[allow(clippy::too_many_arguments)]
    /// Download the group's newest side part if it is newer than every
    /// local one (a takeover restores only its chain's last part; older
    /// local parts go at the next GC pass, `prune_snapshots`).
    async fn newest_side<S: ObjectStore>(&mut self, store: &S, data_dir: &str, group: GroupId) -> Result<usize, String> {
        let local = tokio::task::block_in_place(|| resolve(data_dir, &format!("snap/{}", group.0)).and_then(|d| scan_sides(&d)))?;
        let mut newest: Option<(LogIndex, String)> = None;
        let mut listed = None;
        let prefix = object_prefix(group, Kind::Sec);
        let keys = list_all(store, &prefix, self.cursors.get(&(group, Kind::Sec)).cloned()).await?;
        for k in &keys {
            if let Some((i, _)) = parse_side_key(&prefix, k) {
                if newest.as_ref().is_none_or(|(b, _)| i > *b) {
                    newest = Some((i, k.clone()));
                }
            }
        }
        if let Some(last) = keys.last() {
            listed = Some(last.clone());
        }
        let mut n = 0;
        if let Some((index, key)) = newest.filter(|(i, _)| local.last().is_none_or(|l| i > l)) {
            let rel = local_path(group, Kind::Sec, index);
            // An error leaves the cursors: listed again next pass.
            let result = download_verified(store, data_dir, &key, &rel, None).await;
            if result == Ok(false) {
                return Err(format!("{key} vanished"));
            }
            if self.got(group, result)? {
                self.changed.push(rel);
                n = 1;
            }
        }
        if let Some(last) = listed {
            self.cursors.insert((group, Kind::Sec), last);
        }
        Ok(n)
    }

    async fn fetch_missing<S: ObjectStore>(
        &mut self,
        store: &S,
        data_dir: &str,
        (group, kind): (GroupId, Kind),
        after: String,
        have: impl Fn(LogIndex) -> bool,
    ) -> Result<usize, String> {
        let prefix = &object_prefix(group, kind);
        let after = if after.is_empty() { None } else { Some(after) };
        let mut n = 0;
        for key in list_all(store, prefix, after).await? {
            if let Some(index) = parse_object_key(prefix, &key).filter(|i| !have(*i)) {
                let rel = local_path(group, kind, index);
                // Not local and not written meanwhile by the engine (it may
                // have become leader).
                let local = resolve(data_dir, &rel)?;
                let need = match tokio::fs::metadata(&local).await {
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => !have(index),
                    Err(e) => return Err(format!("{rel}: {e}")),
                    // A crashed leader may have left this segment open or
                    // partial; S3 holds the closed one (only closed
                    // segments are uploaded): replace it, or a takeover
                    // here would serve the partial file. So is one the disk
                    // cannot read.
                    Ok(_) if kind == Kind::Warm => !matches!(closed_segment(&local).await, Ok(Some(_))),
                    Ok(_) => false,
                };
                let result = match (need, kind) {
                    (false, _) => Ok(false),
                    (true, Kind::Warm) => download_segment(store, data_dir, &key, &rel).await,
                    (true, _) => download_verified(store, data_dir, &key, &rel, None).await,
                };
                if self.got(group, result)? {
                    n += 1;
                    self.changed.push(rel);
                }
            }
            self.cursors.insert((group, kind), key);
        }
        Ok(n)
    }
}

/// The newest local warm segment of each group: the only one that can be
/// open (appended to in 1 s slices until closed; a closed one is announced
/// by the engine). Archive never touches it.
pub fn newest_warm(files: impl Iterator<Item = (GroupId, Kind, LogIndex)>) -> BTreeMap<GroupId, LogIndex> {
    let mut newest: BTreeMap<GroupId, LogIndex> = BTreeMap::new();
    for (g, _, i) in files.filter(|(_, k, _)| *k == Kind::Warm) {
        let n = newest.entry(g).or_insert(i);
        *n = (*n).max(i);
    }
    newest
}

/// The segments of `files` that the engine may still write: the newest of a
/// group, unless a snapshot at or after it is here. None is open when a
/// snapshot begins, and no replay goes back past the newest one here.
pub(crate) fn open_segments(files: &[(GroupId, Kind, LogIndex)]) -> BTreeMap<GroupId, LogIndex> {
    let mut open = newest_warm(files.iter().copied());
    for (group, _, index) in files.iter().filter(|(_, kind, _)| matches!(kind, Kind::Snap | Kind::Base)) {
        if open.get(group).is_some_and(|segment| segment <= index) {
            open.remove(group);
        }
    }
    open
}

/// What [`archive`] may remove of one group's local warm segments.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WarmRule {
    /// Segments below it are covered by blocks.
    pub floor: Floor,
    /// Segments kept whatever their age (the leader's `keep_warm`: they
    /// hold outbox entries not yet delivered).
    pub keep: BTreeSet<LogIndex>,
}

/// Each group's [`WarmRule`]: a leader's from its status; a keeper's from
/// the floor its leader wrote to `store` (`Unknown` if it cannot be read,
/// so only the window applies). Groups without a status are not listed
/// (the window only).
pub async fn warm_rules<S: ObjectStore>(store: &S, data_dir: &str, statuses: &[GroupStatus]) -> BTreeMap<GroupId, WarmRule> {
    let mut rules = BTreeMap::new();
    for s in statuses {
        let rule = if s.role == Role::Leader {
            WarmRule { floor: Floor::of_leader(s), keep: s.keep_warm.iter().copied().collect() }
        } else {
            WarmRule { floor: read_floor(store, data_dir, s.group).await.unwrap_or_default(), keep: BTreeSet::new() }
        };
        rules.insert(s.group, rule);
    }
    rules
}

/// Remove local warm segments once every store has a verified copy
/// and they are covered by blocks (below the group's floor)
/// or older than `window`; never one its rule keeps, nor a group's newest
/// segment (it may be open). Block files are removed by [`Collector`] and
/// keepers. Nothing is deleted from S3. Returns the removed files'
/// relative paths (the engine must be told).
pub async fn archive<S: ObjectStore>(
    stores: &[Arc<S>],
    data_dir: &str,
    window: Duration,
    rules: &BTreeMap<GroupId, WarmRule>,
) -> Result<Vec<String>, String> {
    let root = Path::new(data_dir).join("warm");
    let Ok(mut groups) = tokio::fs::read_dir(&root).await else { return Ok(vec![]) };
    let now = SystemTime::now();
    let none = WarmRule::default();
    let mut removed = Vec::new();
    while let Ok(Some(g)) = groups.next_entry().await {
        let Some(group) = g.file_name().to_str().and_then(|s| s.parse().ok()).map(GroupId) else { continue };
        let rule = rules.get(&group).unwrap_or(&none);
        let Ok(mut dir) = tokio::fs::read_dir(g.path()).await else { continue };
        let mut files = Vec::new();
        while let Ok(Some(f)) = dir.next_entry().await {
            if let Some(index) = f.file_name().to_str().and_then(parse_warm_name) {
                files.push((index, f));
            }
        }
        let open = files.iter().map(|(i, _)| *i).max();
        for (index, f) in files {
            if rule.keep.contains(&index) || Some(index) == open {
                continue;
            }
            // Age by file mtime: no control message
            // carries the segment's log time. Read only if not covered.
            let aged = async { f.metadata().await.ok().and_then(|m| m.modified().ok()).and_then(|t| now.duration_since(t).ok()).is_some_and(|age| age >= window) };
            if !(rule.floor.covers(index) || aged.await) {
                continue;
            }
            // The file is read only once every store has one.
            let Some(stored) = everywhere(stores, group, index).await else { continue };
            let path = f.path();
            let Ok((len, crc)) = file_crc(&path).await else { continue };
            if stored.into_iter().all(|meta| verifies(Some(meta), len, crc)) && tokio::fs::remove_file(&path).await.is_ok() {
                removed.push(local_path(group, Kind::Warm, index));
            }
        }
    }
    Ok(removed)
}

/// What every store says of its copy of the segment; `None` if one has none
/// or does not say.
async fn everywhere<S: ObjectStore>(stores: &[Arc<S>], group: GroupId, index: LogIndex) -> Option<Vec<ObjectMeta>> {
    if stores.iter().any(|s| s.is_away()) {
        return None;
    }
    let mut stored = Vec::new();
    for store in stores {
        stored.push(store.head(&object_key(group, Kind::Warm, index)).await.ok()??);
    }
    Some(stored)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn local_inputs<'a, S: ObjectStore>(stores: &'a [Arc<S>], data_dir: &'a str, budget: u64) -> Inputs<'a, S, impl FnMut(String) -> std::future::Ready<Vec<Arc<S>>>> {
        Inputs {
            stores,
            others: |_| std::future::ready(Vec::new()),
            remote: BTreeMap::new(),
            own: stores.first().map(|s| s.dc()),
            job_group: GroupId(0),
            data_dir,
            fetched: BTreeMap::new(),
            read_slots: read_slots(),
            budget,
            paths: BTreeSet::new(),
            lost: BTreeSet::new(),
        }
    }

    /// `merge_group` with every local delta verified.
    const NEWEST: LogIndex = LogIndex(u64::MAX);

    /// The lowest counted segment name of a listing; an entry that fails
    /// to list fails the listing, whatever the others are.
    #[test]
    fn a_listing_entry_that_fails_fails_the_first_local_segment() {
        let name = |i: u64| Ok(std::ffi::OsString::from(format!("{i:020}.seg")));
        let all = |_: &LogIndex| true;
        let names = vec![name(9), Ok("other".into()), name(5), name(7)];
        assert_eq!(first_segment_named(names.into_iter(), all).unwrap(), Some(LogIndex(5)));
        let below_6 = |i: &LogIndex| i.0 < 6;
        assert_eq!(first_segment_named(vec![name(9), name(5)].into_iter(), below_6).unwrap(), Some(LogIndex(5)));
        assert_eq!(first_segment_named(vec![name(9)].into_iter(), below_6).unwrap(), None);
        let failing = vec![name(9), Err(std::io::Error::other("entry unreadable")), name(5)];
        assert_eq!(first_segment_named(failing.into_iter(), all).map_err(|e| e.to_string()), Err("entry unreadable".to_string()));
    }
    use crate::core::UploadWhat;
    use crate::files::{reset_tmp, sealed};
    use crate::store::{lock, MemStore};
    use plinth_core::control::Uploaded;
    use plinth_core::LogTime;

    /// A group state of the test engine: its snapshots and side parts.
    type KvState = plinth_state::State<plinth_kvtest::Kv>;

    struct Dir(std::path::PathBuf);
    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    async fn data(name: &str) -> (Dir, String) {
        let d = std::env::temp_dir().join(format!("plinth-jobs-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let s = d.to_string_lossy().to_string();
        reset_tmp(&s).await.unwrap();
        (Dir(d), s)
    }

    fn put(data: &str, rel: &str, bytes: &[u8]) {
        let p = Path::new(data).join(rel);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, bytes).unwrap();
    }

    const B: Backoff = Backoff { min: Duration::from_millis(1), max: Duration::from_millis(5) };
    /// Upload slots of two stores.
    static SLOTS: [Semaphore; 2] = [Semaphore::const_new(4), Semaphore::const_new(4)];

    fn job(path: &str, expect: Option<(u64, u32)>) -> UploadJob {
        UploadJob {
            group: GroupId(1),
            what: UploadWhat::Engine(Uploaded::Warm { index: LogIndex(1) }),
            path: path.into(),
            expect,
            key: "1/1/warm/00000000000000000001".into(),
            store: 0,
            of_move: false,
        }
    }

    #[tokio::test]
    async fn upload_verifies_and_retries() {
        let (_d, data) = data("up").await;
        let seg = sealed(b"seg");
        put(&data, "warm/1/a.seg", &seg);
        let s = MemStore::new(DcId(1));
        *lock(&s.fail_puts) = 2;
        let (len, crc) = (seg.len() as u64, crc32c::crc32c(&seg));
        assert_eq!(upload(&s, &data, &job("warm/1/a.seg", Some((len, crc))), B, &SLOTS[0]).await, Ok((len, crc)));
        assert_eq!(s.get("1/1/warm/00000000000000000001").unwrap(), seg);
        // Identical re-upload: a no-op (nothing sent, so no failure either).
        *lock(&s.fail_puts) = 100;
        assert_eq!(upload(&s, &data, &job("warm/1/a.seg", None), B, &SLOTS[0]).await, Ok((len, crc)));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_failing_upload_waits_without_its_slot() {
        // A store error must not keep the store's slot through the
        // retry wait, or a few failing uploads stop every other one.
        let (_d, data) = data("slotwait").await;
        put(&data, "snap/1/a.snap", b"a");
        put(&data, "snap/1/b.snap", b"b");
        let s = Arc::new(MemStore::new(DcId(1)));
        *lock(&s.fail_puts) = 1;
        let slots = Arc::new(Semaphore::new(1));
        let slow = Backoff { min: Duration::from_secs(60), max: Duration::from_secs(60) };
        let snap = |path: &str, key: &str| UploadJob {
            group: GroupId(1),
            what: UploadWhat::Engine(Uploaded::Snapshot { index: LogIndex(1) }),
            path: path.into(),
            expect: None,
            key: key.into(),
            store: 0,
            of_move: false,
        };
        let a = {
            let (s, data, slots, job) = (s.clone(), data.clone(), slots.clone(), snap("snap/1/a.snap", "a"));
            tokio::spawn(async move { upload(s.as_ref(), &data, &job, slow, &*slots).await })
        };
        // `a` failed once and now waits a minute before its retry.
        while *lock(&s.fail_puts) > 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let b = tokio::time::timeout(Duration::from_secs(5), upload(s.as_ref(), &data, &snap("snap/1/b.snap", "b"), slow, &*slots)).await;
        assert_eq!(b.expect("the other job got the slot"), Ok((1, crc32c::crc32c(b"b"))));
        assert!(!a.is_finished(), "still waiting to retry");
        assert_eq!(slots.available_permits(), 1);
        a.abort();
    }

    /// A unit's exports share one local file. While the base waits to be
    /// tried again at the backup store, the delta takes its place: the
    /// base's upload ends, and nothing is stored under its key.
    #[tokio::test]
    async fn an_upload_whose_file_was_replaced_ends() {
        let (_d, data) = data("upreplaced").await;
        put(&data, "move/v1.exp", b"the base ");
        let s = MemStore::new(DcId(2));
        let unit = plinth_core::MoveUnit::VShard(plinth_core::VShardId(1));
        let export = |key: &str| UploadJob { what: UploadWhat::Engine(Uploaded::Export { unit }), key: key.into(), ..job("move/v1.exp", None) };
        *lock(&s.fail_puts) = 1;
        let base = export("move/v1/1");
        let slow = Backoff { min: Duration::from_millis(100), max: Duration::from_millis(100) };
        let replaced = async {
            while *lock(&s.fail_puts) > 0 {
                tokio::task::yield_now().await;
            }
            put(&data, "move/v1.next", b"the delta");
            std::fs::rename(Path::new(&data).join("move/v1.next"), Path::new(&data).join("move/v1.exp")).unwrap();
        };
        let (base, ()) = tokio::join!(upload(&s, &data, &base, slow, &SLOTS[1]), replaced);
        assert!(s.get("move/v1/1").is_none(), "the delta's bytes under the base's key, {base:?}");
        assert!(base.unwrap_err().contains("replaced"));
        assert!(upload(&s, &data, &export("move/v1/2"), B, &SLOTS[1]).await.is_ok());
        assert_eq!(s.get("move/v1/2").unwrap(), b"the delta");
    }

    #[tokio::test]
    async fn partial_segments_are_never_uploaded() {
        let (_d, data) = data("uppartial").await;
        let seg = sealed(b"records");
        // Open (no trailer) and cut short (a crashed leader's file).
        put(&data, "warm/1/open.seg", b"records");
        put(&data, "warm/1/cut.seg", &seg[..seg.len() - 3]);
        let s = MemStore::new(DcId(1));
        for path in ["warm/1/open.seg", "warm/1/cut.seg"] {
            let e = upload(&s, &data, &job(path, None), B, &SLOTS[0]).await.unwrap_err();
            assert!(e.contains("not a closed segment"), "{e}");
        }
        assert!(s.keys().is_empty());
        // Snapshots have no trailer rule.
        put(&data, "snap/1/x.snap", b"snap");
        let snap = UploadJob { what: UploadWhat::Engine(Uploaded::Snapshot { index: LogIndex(1) }), ..job("snap/1/x.snap", None) };
        assert!(upload(&s, &data, &snap, B, &SLOTS[0]).await.is_ok());
    }

    #[tokio::test]
    async fn existing_objects_are_never_overwritten() {
        let (_d, data) = data("upexists").await;
        let (ours, theirs) = (sealed(b"ours"), sealed(b"theirs"));
        put(&data, "warm/1/a.seg", &ours);
        put(&data, "snap/1/x.snap", b"snap-ours");
        let s = MemStore::new(DcId(1));
        s.insert("1/1/warm/00000000000000000001", theirs.clone());
        let e = upload(&s, &data, &job("warm/1/a.seg", None), B, &SLOTS[0]).await.unwrap_err();
        assert!(e.starts_with("ALARM"), "{e}");
        assert_eq!(s.get("1/1/warm/00000000000000000001").unwrap(), theirs, "original intact");
        // Snapshots and bases are create-only too.
        s.insert("1/1/snap/x", b"snap-theirs".to_vec());
        let snap = UploadJob { what: UploadWhat::Engine(Uploaded::Snapshot { index: LogIndex(1) }), key: "1/1/snap/x".into(), ..job("snap/1/x.snap", None) };
        assert!(upload(&s, &data, &snap, B, &SLOTS[0]).await.unwrap_err().starts_with("ALARM"));
        assert_eq!(s.get("1/1/snap/x").unwrap(), b"snap-theirs");
        assert_eq!(put_rule(&UploadWhat::Base(LogIndex(1))), PutRule::CreateOnly);
        let unit = plinth_core::MoveUnit::VShard(plinth_core::VShardId(1));
        assert_eq!(put_rule(&UploadWhat::Engine(Uploaded::Export { unit })), PutRule::CreateOnly);
    }

    #[tokio::test]
    async fn upload_refuses_mismatch_and_missing() {
        let (_d, data) = data("upbad").await;
        put(&data, "warm/1/a.seg", &sealed(b"seg"));
        let s = MemStore::new(DcId(1));
        assert!(upload(&s, &data, &job("warm/1/a.seg", Some((3, 0))), B, &SLOTS[0]).await.unwrap_err().contains("engine said"));
        assert!(upload(&s, &data, &job("warm/1/none.seg", None), B, &SLOTS[0]).await.is_err());
        assert!(upload(&s, &data, &job("../x", None), B, &SLOTS[0]).await.is_err());
        assert!(s.keys().is_empty());
    }

    /// GC removes a segment every store has, or a read copy writes it again,
    /// while the engine still waits to hear that it is stored (its upload
    /// was refused, the queue was full): asked again, the upload is done,
    /// else the group's snapshots wait for ever.
    #[tokio::test]
    async fn an_archived_segment_counts_as_uploaded() {
        let (_d, data) = data("uparchived").await;
        let (seg, newest) = (sealed(b"seg"), sealed(b"newest"));
        let expect = Some((seg.len() as u64, crc32c::crc32c(&seg)));
        let job = UploadJob { key: object_key(GroupId(1), Kind::Warm, LogIndex(1)), ..job("warm/1/00000000000000000001.seg", expect) };
        put(&data, &job.path, &seg);
        put(&data, "warm/1/00000000000000000002.seg", &newest);
        let stores = [Arc::new(MemStore::new(DcId(1)))];
        stores[0].insert(&job.key, seg);
        assert_eq!(archive(&stores, &data, Duration::ZERO, &BTreeMap::new()).await, Ok(vec![job.path.clone()]));
        assert_eq!(upload(stores[0].as_ref(), &data, &job, B, &SLOTS[0]).await, Ok(job.expect.unwrap()));
        // As well with a part of it here: a read copy began to write it again.
        put(&data, &job.path, &newest[..4]);
        assert_eq!(upload(stores[0].as_ref(), &data, &job, B, &SLOTS[0]).await, Ok(job.expect.unwrap()));
        // Not what the engine wrote, or nowhere: never done.
        stores[0].insert(&job.key, newest);
        assert!(upload(stores[0].as_ref(), &data, &job, B, &SLOTS[0]).await.is_err());
        let empty = MemStore::new(DcId(1));
        assert!(upload(&empty, &data, &job, B, &SLOTS[0]).await.unwrap_err().contains("not a closed segment"));
        std::fs::remove_file(Path::new(&data).join(&job.path)).unwrap();
        assert!(upload(&empty, &data, &job, B, &SLOTS[0]).await.is_err());
        assert!(empty.keys().is_empty());
        // A segment its engine found damaged, so without its sum: done once
        // a store has it, whatever is left of it here.
        let damaged = UploadJob { expect: None, ..job.clone() };
        let stored = stores[0].get(&job.key).map(|b| (b.len() as u64, crc32c::crc32c(&b)));
        for left in [None, Some(4)] {
            if let Some(n) = left {
                put(&data, &job.path, &sealed(b"seg")[..n]);
            }
            assert_eq!(upload(stores[0].as_ref(), &data, &damaged, B, &SLOTS[0]).await.ok(), stored);
            assert!(upload(&empty, &data, &damaged, B, &SLOTS[0]).await.is_err());
        }
        assert!(empty.keys().is_empty());
    }

    /// If `archive` removes a local warm segment during retry backoff after
    /// another path already uploaded it to all stores, the retry checks
    /// `store.head(key)` and verifies instead of failing. If the store lacks
    /// the verified object (or for `PutRule::Rewrite`), the retry still fails.
    #[tokio::test]
    async fn retry_upload_verifies_via_head_when_archived_during_backoff() {
        let (_d, data) = data("uparchived-retry").await;
        let (seg, newest) = (sealed(b"seg"), sealed(b"newest"));
        let expect = (seg.len() as u64, crc32c::crc32c(&seg));
        let g = GroupId(1);
        let rel = local_path(g, Kind::Warm, LogIndex(1));
        let key = object_key(g, Kind::Warm, LogIndex(1));
        let j = UploadJob {
            group: g,
            what: UploadWhat::Engine(Uploaded::Warm { index: LogIndex(1) }),
            path: rel.clone(),
            expect: Some(expect),
            key: key.clone(),
            store: 0,
            of_move: false,
        };
        put(&data, &rel, &seg);
        put(&data, &local_path(g, Kind::Warm, LogIndex(2)), &newest);

        let store = Arc::new(MemStore::new(DcId(1)));
        *lock(&store.fail_puts) = 1;
        let slow = Backoff { min: Duration::from_millis(100), max: Duration::from_millis(100) };
        let archived = async {
            while *lock(&store.fail_puts) > 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            store.insert(&key, seg.clone());
            assert_eq!(archive(std::slice::from_ref(&store), &data, Duration::ZERO, &BTreeMap::new()).await, Ok(vec![rel.clone()]));
        };
        let (res, ()) = tokio::join!(upload(store.as_ref(), &data, &j, slow, &SLOTS[0]), archived);
        assert_eq!(res, Ok(expect), "archived segment already verified in store must succeed on retry");

        // Without a matching copy in the store, removal during backoff still fails.
        put(&data, &rel, &seg);
        let empty = Arc::new(MemStore::new(DcId(1)));
        *lock(&empty.fail_puts) = 1;
        let removed = async {
            while *lock(&empty.fail_puts) > 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            std::fs::remove_file(Path::new(&data).join(&rel)).unwrap();
        };
        let (res_missing, ()) = tokio::join!(upload(empty.as_ref(), &data, &j, slow, &SLOTS[0]), removed);
        assert!(res_missing.is_err(), "removed file missing in store must still fail: {res_missing:?}");

        // `PutRule::Rewrite` must never trust `store.head(key)` on retry because
        // damaged objects still carry matching length and CRC metadata.
        put(&data, &rel, &seg);
        let damaged = Arc::new(MemStore::new(DcId(1)));
        damaged.insert(&key, seg.clone());
        damaged.damage(&key);
        *lock(&damaged.fail_puts) = 1;
        let removed_rw = async {
            while *lock(&damaged.fail_puts) > 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            std::fs::remove_file(Path::new(&data).join(&rel)).unwrap();
        };
        let (res_rw, ()) = tokio::join!(upload_file(damaged.as_ref(), &data, &rel, &key, Some(expect), PutRule::Rewrite, slow, (&SLOTS[0]).into()), removed_rw);
        assert!(res_rw.is_err(), "PutRule::Rewrite must not treat damaged object's HEAD as verified: {res_rw:?}");
    }

    #[tokio::test]
    async fn upload_trusts_the_head_metadata() {
        let (_d, data) = data("upcorrupt").await;
        put(&data, "warm/1/a.seg", &sealed(b"seg"));
        let s = MemStore::new(DcId(1));
        *lock(&s.corrupt_next) = true;
        // MemStore's HEAD reports the stored length but our metadata CRC; a
        // corrupt body shows up on download, so the uploader's HEAD check
        // passes here. The fetch side catches it (see fetch tests).
        assert!(upload(&s, &data, &job("warm/1/a.seg", None), B, &SLOTS[0]).await.is_ok());
    }

    #[tokio::test]
    async fn fetch_tries_keys_and_stores_and_checks_crc() {
        let (_d, data) = data("fetch").await;
        let a = Arc::new(MemStore::new(DcId(1)));
        let b = Arc::new(MemStore::new(DcId(2)));
        b.insert("k2", b"two".to_vec());
        let stores = vec![a.clone(), b.clone()];
        let j = FetchJob { request: 4, keys: vec!["k1".into(), "k2".into()], expect: None, base: None, side: None };
        assert_eq!(fetch(&stores, &data, &j).await, Ok(("fetch/4".into(), None)));
        assert_eq!(std::fs::read(Path::new(&data).join("fetch/4")).unwrap(), b"two");
        let missing = FetchJob { request: 5, keys: vec!["k9".into()], expect: None, base: None, side: None };
        assert!(fetch(&stores, &data, &missing).await.is_err());
        // A corrupt copy in the first store is skipped for a good one.
        put(&data, "src", b"three");
        *lock(&a.corrupt_next) = true;
        a.put_file("k3", &Path::new(&data).join("src"), 5, crc32c::crc32c(b"three"), false).await.unwrap();
        b.insert("k3", b"three".to_vec());
        let j = FetchJob { request: 6, keys: vec!["k3".into()], expect: None, base: None, side: None };
        assert_eq!(fetch(&stores, &data, &j).await, Ok(("fetch/6".into(), None)));
        assert_eq!(std::fs::read(Path::new(&data).join("fetch/6")).unwrap(), b"three");
        // A block file must be what its name states, or it is not handed over.
        let id = FileId::of(GroupId(1), LogIndex(5), b"block");
        b.insert(&id.key(), b"other".to_vec());
        let j = FetchJob { request: 7, keys: vec![id.key()], expect: Some((id.len, id.crc)), base: None, side: None };
        assert!(fetch(&stores, &data, &j).await.unwrap_err().to_string().contains("not what its name states"));
        assert!(!Path::new(&data).join("fetch/7").exists());
        assert_eq!(tmp_files(&data), 0);
        a.insert(&id.key(), b"block".to_vec());
        assert_eq!(fetch(&stores, &data, &j).await, Ok(("fetch/7".into(), None)));
        assert_eq!(std::fs::read(Path::new(&data).join("fetch/7")).unwrap(), b"block");
    }

    #[tokio::test]
    async fn fetch_falls_back_to_other_dcs_only_on_a_miss() {
        // A moved key's records may be in segments only another DC's
        // S3 holds. Each object has one key (its group's DC): only the
        // store differs.
        let (_d, data) = data("remote").await;
        let home = Arc::new(MemStore::new(DcId(2)));
        let other = Arc::new(MemStore::new(DcId(1)));
        let (stores, remote) = (vec![home.clone()], async || vec![other.clone()]);
        let g = GroupId::in_dc(DcId(1), 1).unwrap();
        let seg = |i: u64| object_key(g, Kind::Warm, LogIndex(i));
        let job = |request: u64, i: u64| FetchJob { request, keys: vec![seg(i)], expect: None, base: None, side: None };
        // A hit in this DC never touches the other DC's store (it would fail).
        home.insert(&seg(4), b"here".to_vec());
        *lock(&other.fail_gets) = 1;
        assert_eq!(fetch_from_any_dc(&stores, remote(), &data, &job(1, 4)).await, Ok(("fetch/1".into(), None)));
        assert_eq!(std::fs::read(Path::new(&data).join("fetch/1")).unwrap(), b"here");
        assert_eq!(*lock(&other.fail_gets), 1, "the other DC's store was not asked");
        // Unreachable: an error (the engine answers RETRY_LATER and asks again).
        let missing = job(2, 5);
        let e = fetch_from_any_dc(&stores, remote(), &data, &missing).await.unwrap_err();
        assert!(matches!(&e, FetchFailed::Failed(why) if why.contains("injected get failure")), "{e}");
        // Missing in every store: an error.
        assert!(matches!(fetch_from_any_dc(&stores, remote(), &data, &missing).await, Err(FetchFailed::Missing(_))));
        // Not known missing while this DC's store fails.
        *lock(&home.fail_gets) = 1;
        assert!(matches!(fetch_from_any_dc(&stores, remote(), &data, &missing).await, Err(FetchFailed::Failed(_))));
        // Only the other DC's store holds it: served from there.
        other.insert(&seg(5), b"there".to_vec());
        let only_there = FetchJob { request: 3, ..missing.clone() };
        assert_eq!(fetch_from_any_dc(&stores, remote(), &data, &only_there).await, Ok(("fetch/3".into(), None)));
        assert_eq!(std::fs::read(Path::new(&data).join("fetch/3")).unwrap(), b"there");
        assert!(!Path::new(&data).join("fetch/2").exists());
        assert_eq!(tmp_files(&data), 0);
    }

    /// The mover asks the source's next leader for a base its first one
    /// uploads too slowly. That late upload must leave the object the target
    /// group imported meanwhile as it is: its log names the contents, and
    /// each later leader of it reads them again.
    #[tokio::test]
    async fn a_late_export_never_replaces_the_one_imported() {
        use crate::core::{Action, Core, CoreEvent};
        use crate::proto::AdminRequest;
        use plinth_core::control::{Admin, FromEngine};
        use plinth_core::{MoveUnit, VShardId};
        let unit = MoveUnit::VShard(VShardId(4));
        // What the helper beside a leader uploads for the move's step.
        let job = |export: &[u8]| {
            let mut c = Core::new(vec![DcId(1)], 10);
            c.handle(CoreEvent::EngineUp);
            let ask = AdminRequest::Export { step: Admin::ExportLive { group: GroupId(1), unit, epoch: 3, base: None }, key: "move/v4/3b".into() };
            c.handle(CoreEvent::Admin((ask, tokio::sync::oneshot::channel().0)));
            let (len, crc) = (export.len() as u64, crc32c::crc32c(export));
            let up = FromEngine::Upload { group: GroupId(1), object: Uploaded::Export { unit }, path: "move/v4.exp".into(), sum: Some((len, crc)) };
            match c.handle(CoreEvent::Engine(up)).remove(0) {
                Action::Upload(job) => job,
                other => panic!("{other:?}"),
            }
        };
        let (_a, first) = data("lateexport1").await;
        let (_b, next) = data("lateexport2").await;
        put(&first, "move/v4.exp", b"the first leader's base");
        put(&next, "move/v4.exp", b"the next leader's base");
        let (late, imported) = (job(b"the first leader's base"), job(b"the next leader's base"));
        let s = MemStore::new(DcId(1));
        assert!(upload(&s, &next, &imported, B, &SLOTS[0]).await.is_ok());
        assert!(upload(&s, &first, &late, B, &SLOTS[0]).await.is_ok());
        assert_eq!(s.get(&imported.key).as_deref(), Some(&b"the next leader's base"[..]));
    }

    #[tokio::test]
    async fn merge_is_not_due_below_threshold() {
        let (_d, data) = data("merge0").await;
        assert_eq!(merge_group(&data, GroupId(1), NEWEST, 2, 0, false), Ok(None));
        put(&data, "snap/1/00000000000000000005.snap", b"x");
        assert_eq!(merge_group(&data, GroupId(1), NEWEST, 3, 0, false), Ok(None));
        // The threshold counts every delta after the newest base.
        put(&data, "snap/1/00000000000000000006.snap", b"y");
        assert_eq!(merge_group(&data, GroupId(1), NEWEST, 3, 0, false), Ok(None));
        // By bytes: the delta (1 byte) is under 25% of the base (1 byte)?
        // No: 100% of it, so due by bytes (it then fails on the garbage).
        assert!(merge_group(&data, GroupId(1), NEWEST, 3, 25, false).is_err());
        // A base and nothing after it: never due.
        let (_d2, data2) = super::tests::data("merge0b").await;
        put(&data2, "snap/1/00000000000000000005.base", b"x");
        assert_eq!(merge_group(&data2, GroupId(1), NEWEST, 1, 25, false), Ok(None));
    }

    /// Owner choice B (10 s snapshots): a merge is due by count, or once
    /// the deltas reach the percentage of the base; an idle group (no
    /// delta) never rewrites its base.
    #[test]
    fn merge_is_due_by_count_or_by_delta_bytes() {
        assert!(!merge_due(0, 100, 0, 1, 100), "nothing to merge");
        assert!(merge_due(60, 1_000, 1, 60, 100), "by count");
        assert!(!merge_due(59, 1_000, 999, 60, 100), "under both");
        assert!(merge_due(5, 1_000, 1_000, 60, 100), "by bytes");
        assert!(merge_due(5, 1_000, 250, 60, 25), "a lower percentage merges sooner");
        assert!(!merge_due(5, 1_000, 999, 60, 0), "bytes rule off");
        assert!(merge_due(1, 0, 0, 60, 100), "an empty base: any delta");
        assert!(!merge_due(1, u64::MAX, u64::MAX / 2, 60, 100), "no overflow");
    }

    #[tokio::test]
    async fn merge_of_garbage_fails_and_leaves_no_base() {
        let (_d, data) = data("mergebad").await;
        put(&data, "snap/1/00000000000000000005.snap", b"not a snapshot");
        put(&data, "snap/1/00000000000000000006.snap", b"nor this");
        assert!(merge_group(&data, GroupId(1), NEWEST, 1, 0, false).is_err());
        let (bases, _) = scan_snaps(&Path::new(&data).join("snap/1")).unwrap();
        assert!(bases.is_empty());
    }

    #[tokio::test]
    async fn cleanup_removes_only_superseded() {
        let (_d, data) = data("cleanup").await;
        for f in ["00000000000000000002.base", "00000000000000000003.snap", "00000000000000000009.base", "00000000000000000009.snap", "00000000000000000011.snap"] {
            put(&data, &format!("snap/1/{f}"), b"x");
        }
        assert_eq!(cleanup_superseded(&data, GroupId(1), LogIndex(7), None), Ok(vec![]), "unknown base: nothing removed");
        let removed = cleanup_superseded(&data, GroupId(1), LogIndex(9), None).unwrap();
        assert_eq!(removed, vec!["snap/1/00000000000000000002.base", "snap/1/00000000000000000003.snap", "snap/1/00000000000000000009.snap"]);
        let (bases, deltas) = scan_snaps(&Path::new(&data).join("snap/1")).unwrap();
        assert_eq!(bases, vec![LogIndex(9)]);
        assert_eq!(deltas, vec![LogIndex(11)]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn keeper_downloads_new_objects_of_non_leader_groups() {
        let (_d, data) = data("keeper").await;
        let s = MemStore::new(DcId(1));
        s.insert(&object_key(GroupId(1), Kind::Warm, LogIndex(3)), sealed(b"w3"));
        s.insert(&object_key(GroupId(1), Kind::Snap, LogIndex(4)), b"s4".to_vec());
        s.insert(&object_key(GroupId(2), Kind::Warm, LogIndex(3)), b"leader".to_vec());
        put(&data, "warm/1/00000000000000000001.seg", b"have");
        let st = |g, role| GroupStatus {
            group: GroupId(g),
            role,
            term: 1,
            commit: LogIndex(1),
            applied: LogIndex(1),
            first_index: LogIndex(1),
            learner_match: None,
            loading: false,
            load: 0,
            hot: vec![],
            keep_warm: vec![],
            warm_floor: None,
            snap_floor: None,
            snap_whole: None,
            dead_blocks: None,
            dead_goes_on: false,
            trim_stopped: false,
            tail_guard: false,
            tail_unguarded: 0,
            applies: false,
            replicas: 0,
            members: None,
            frozen: vec![],
            strays: vec![],
            state_bytes: 0,
        };
        let statuses = vec![st(1, Role::Keeper), st(2, Role::Leader)];
        let mut k = Keeper::new(HOUR);
        assert_eq!(k.sync(&s, &data, &statuses).await, Ok(2));
        assert_eq!(k.take_changed(), vec!["snap/1/00000000000000000004.snap".to_string(), "warm/1/00000000000000000003.seg".into()]);
        assert_eq!(std::fs::read(Path::new(&data).join("warm/1/00000000000000000003.seg")).unwrap(), sealed(b"w3"));
        assert_eq!(std::fs::read(Path::new(&data).join("snap/1/00000000000000000004.snap")).unwrap(), b"s4");
        assert!(!Path::new(&data).join("warm/2").exists());
        assert_eq!(k.sync(&s, &data, &statuses).await, Ok(0));
        // Only block files are mirrored from `runs/`.
        s.insert("runs/1/5-3.run", b"run".to_vec());
        assert_eq!(k.sync(&s, &data, &statuses).await, Ok(0));
        assert!(!Path::new(&data).join("runs").exists());
    }

    /// A segment the disk cannot read is fetched again, and holds up none
    /// of what comes behind it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_segment_that_cannot_be_read_is_replaced() {
        use std::os::unix::fs::PermissionsExt;
        let (_d, data) = data("keeperunread").await;
        let s = MemStore::new(DcId(1));
        let rel = |i: u64| local_path(GroupId(1), Kind::Warm, LogIndex(i));
        for i in 1..=3 {
            s.insert(&object_key(GroupId(1), Kind::Warm, LogIndex(i)), sealed(format!("w{i}").as_bytes()));
        }
        put(&data, &rel(1), &sealed(b"w1"));
        put(&data, &rel(2), b"?");
        std::fs::set_permissions(Path::new(&data).join(rel(2)), std::fs::Permissions::from_mode(0o0)).unwrap();
        let mut k = Keeper::new(HOUR);
        let n = k.fetch_missing(&s, &data, (GroupId(1), Kind::Warm), String::new(), |_| false).await;
        assert_eq!((n, k.take_changed()), (Ok(2), vec![rel(2), rel(3)]));
        assert_eq!(std::fs::read(Path::new(&data).join(rel(2))).unwrap(), sealed(b"w2"));
    }

    fn run_ref(file: RunFile, offset: u64, len: u64) -> RunRef {
        RunRef { file, offset, len }
    }

    fn warm(seg: u64, offset: u64, len: u64) -> RunRef {
        run_ref(RunFile::Warm { group: GroupId(1), seg: LogIndex(seg) }, offset, len)
    }

    fn block_run(id: &FileId, offset: u64, len: u64) -> RunRef {
        run_ref(RunFile::Merged(ObjectRef { key: id.key(), len: id.len, crc: id.crc }), offset, len)
    }

    fn tmp_files(data: &str) -> usize {
        std::fs::read_dir(Path::new(data).join(crate::files::TMP_DIR)).unwrap().count()
    }

    #[test]
    fn runs_split_into_the_old_block_and_slice_runs() {
        let id = FileId { group: GroupId(1), gen: LogIndex(4), crc: 1, len: 9 };
        let block = block_run(&id, 3, 5);
        let runs = vec![block.clone(), warm(1, 0, 1), warm(2, 0, 1)];
        assert_eq!(split_runs(&runs), Ok((Some(id), &runs[1..])));
        assert_eq!(split_runs(&runs[1..]), Ok((None, &runs[1..])));
        assert_eq!(split_runs(&runs[..0]), Ok((None, &runs[..0])));
        assert!(split_runs(&[warm(1, 0, 1), block.clone()]).unwrap_err().contains("after the first run"));
        let not_block = run_ref(RunFile::Merged(ObjectRef { key: "runs/1/a-1.run".into(), len: 1, crc: 0 }), 0, 1);
        assert!(split_runs(&[not_block]).unwrap_err().contains("not a block file"));
        assert_eq!(run_path(&warm(3, 0, 1)), "warm/1/00000000000000000003.seg");
        assert_eq!(run_path(&block), id.key());
    }

    #[test]
    fn s3_key_of_segments_and_block_files() {
        let g = GroupId::in_dc(DcId(2), 1).unwrap();
        let seg = format!("warm/{}/00000000000000000003.seg", g.0);
        assert_eq!(s3_key(&seg), Some(format!("2/{}/warm/00000000000000000003", g.0)), "under the group's DC");
        let blk = FileId { group: GroupId(1), gen: LogIndex(4), crc: 1, len: 9 }.key();
        assert_eq!(s3_key(&blk), Some(blk.clone()));
        for other in ["warm/1/3.seg", "warm/x/00000000000000000003.seg", "warm/01/00000000000000000003.seg", "warm/1", "runs/1/a-1.run", "snap/1/x.snap"] {
            assert_eq!(s3_key(other), None, "{other}");
        }
    }

    #[tokio::test]
    async fn inputs_are_read_locally_or_from_s3_once_per_job() {
        let (_d, data) = data("inputs").await;
        put(&data, "warm/281474976710657/00000000000000000002.seg", b"..AAAA..");
        let s = Arc::new(MemStore::new(DcId(1)));
        // Warm segment 3 was archived: only S3 has it.
        s.insert(&object_key(GroupId(281474976710657), Kind::Warm, LogIndex(3)), b"BBBB".to_vec());
        let blk = FileId { group: GroupId(281474976710657), gen: LogIndex(4), crc: 1, len: 4 }.key();
        s.insert(&blk, b"xxCC".to_vec());
        let stores = vec![s.clone()];
        let mut f = local_inputs(&stores, &data, 100);
        assert_eq!(f.read("warm/281474976710657/00000000000000000002.seg", 2, 4).await.unwrap(), b"AAAA");
        assert_eq!(f.read("warm/281474976710657/00000000000000000003.seg", 0, 4).await.unwrap(), b"BBBB");
        assert_eq!(f.read(&blk, 2, 2).await.unwrap(), b"CC");
        assert!(!Path::new(&data).join("warm/281474976710657/00000000000000000003.seg").exists(), "a download for a job is not published");
        // Downloaded once per job: the next read of it asks no store.
        *lock(&s.fail_gets) = 5;
        assert_eq!(f.read("warm/281474976710657/00000000000000000003.seg", 1, 2).await.unwrap(), b"BB");
        assert_eq!(f.budget, 100 - 12);
        // Past the budget or past the end of the file.
        assert!(f.read("warm/281474976710657/00000000000000000002.seg", 0, 89).await.unwrap_err().contains("past the job's"));
        assert!(f.read("warm/281474976710657/00000000000000000002.seg", 6, 10).await.is_err());
        assert!(f.read("warm/281474976710657/00000000000000000003.seg", 2, 10).await.is_err(), "past the end of a downloaded copy");
        // Missing everywhere, or every try failed: the last error.
        *lock(&s.fail_gets) = 0;
        assert!(f.read("warm/281474976710657/00000000000000000009.seg", 0, 1).await.unwrap_err().contains("in no store"));
        *lock(&s.fail_gets) = 1;
        assert!(f.read("warm/281474976710657/00000000000000000009.seg", 0, 1).await.unwrap_err().contains("injected"));
        assert_eq!(*lock(&s.fail_gets), 0, "one store, one try");
        // Not a file a job reads, or not a safe path.
        assert!(f.read("snap/281474976710657/x.snap", 0, 1).await.unwrap_err().contains("not a segment or block file"));
        assert!(f.read("../x", 0, 1).await.unwrap_err().contains("unsafe"));
        f.clear().await;
        assert_eq!(tmp_files(&data), 0, "copies are removed when the job ends");

        // A failing store is skipped for the next; a copy whose CRC does
        // not match its metadata is never used.
        let broken = Arc::new(MemStore::new(DcId(1)));
        *lock(&broken.fail_gets) = 1;
        put(&data, "src", b"DDDD");
        broken.put_file(&object_key(GroupId(281474976710657), Kind::Warm, LogIndex(5)), &Path::new(&data).join("src"), 4, 7, false).await.unwrap();
        let both = vec![broken.clone(), s.clone()];
        let mut g = local_inputs(&both, &data, 100);
        assert_eq!(g.read("warm/281474976710657/00000000000000000003.seg", 0, 4).await.unwrap(), b"BBBB");
        assert!(g.read("warm/281474976710657/00000000000000000005.seg", 0, 4).await.unwrap_err().contains("does not match"));
        let damaged = object_key(GroupId(281474976710657), Kind::Warm, LogIndex(5));
        assert_eq!(g.lost, [Gap { group: GroupId(281474976710657), damaged: Some(damaged) }].into());
        g.clear().await;
        assert_eq!(tmp_files(&data), 0);

        // A failed download is an error, not "not there".
        *lock(&s.fail_gets) = 1;
        assert!(download_verified(s.as_ref(), &data, &blk, "snap/281474976710657/x.snap", None).await.is_err());
        assert_eq!(download_verified(s.as_ref(), &data, "nope", "snap/281474976710657/x.snap", None).await, Ok(false));
        *lock(&s.fail_gets) = 1;
        assert!(download_segment(s.as_ref(), &data, &blk, "warm/281474976710657/00000000000000000007.seg").await.is_err());
        assert_eq!(download_segment(s.as_ref(), &data, "nope", "warm/281474976710657/00000000000000000007.seg").await, Ok(false));
    }

    // Keep an earlier range in a worker while the next range fails.
    // The job still owns its input budget until the worker has finished.
    async fn failed_chunk(bad_path: bool) {
        use std::task::{Context, Waker};
        let (_d, data) = data("drain").await;
        let stores = vec![Arc::new(MemStore::new(DcId(1)))];
        let mut f = local_inputs(&stores, &data, 100);
        let mut reads = LocalReads::new();
        let (started, live) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel::<()>();
        reads.spawn_blocking(move || {
            let _ = started.send(());
            let _ = wait.recv();
            (0, Ok(vec![1]))
        });
        live.await.unwrap();
        let wants = [("a".to_string(), 0, 1), ("../b".to_string(), 0, 1)];
        let mut out = [None, None];
        let mut missing = Vec::new();
        let base = if bad_path {
            1
        } else {
            // Both have started. The second read has already failed.
            let failed = reads.spawn(async { (1, Err(std::io::Error::other("short range"))) });
            while !failed.is_finished() {
                tokio::task::yield_now().await;
            }
            2
        };
        {
            let mut chunk = std::pin::pin!(f.local_chunk(&mut reads, &wants, base, &mut out, &mut missing));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(chunk.as_mut().poll(&mut cx).is_pending(), "returned while a range was still running");
            drop(release);
            let error = chunk.await.unwrap_err();
            assert!(error.contains(if bad_path { "unsafe path" } else { "short range" }));
        }
        assert!(reads.is_empty(), "left a range behind");
    }

    #[tokio::test]
    async fn drain_ranges_on_bad_path() {
        failed_chunk(true).await;
    }

    #[tokio::test]
    async fn drain_ranges_on_read_failure() {
        failed_chunk(false).await;
    }

    #[test]
    fn reindex_jobs_bound_their_combined_local_reads() {
        use std::task::{Context, Waker};
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().max_blocking_threads(1).build().unwrap();
        rt.block_on(async {
            let (_d, data) = data("read-slots").await;
            std::fs::write(Path::new(&data).join("range"), b"x").unwrap();
            let stores = vec![Arc::new(MemStore::new(DcId(1)))];
            let slots = read_slots();
            let limit = slots.available_permits();
            assert_eq!(limit, 2 * READS_AT_ONCE);
            let wants = vec![("range".to_owned(), 0, 1); READS_AT_ONCE];
            // Hold the only worker, then start three independent builds.
            let (started, ready) = tokio::sync::oneshot::channel();
            let (release, wait) = std::sync::mpsc::channel::<()>();
            tokio::task::spawn_blocking(move || {
                let _ = started.send(());
                let _ = wait.recv();
            });
            ready.await.unwrap();
            let mut batches = Vec::new();
            for _ in 0..3 {
                let mut f = local_inputs(&stores, &data, 100);
                f.read_slots = slots.clone();
                let mut reads = LocalReads::new();
                let mut out = vec![None; wants.len()];
                let mut missing = Vec::new();
                {
                    let mut chunk = std::pin::pin!(f.local_chunk(&mut reads, &wants, 0, &mut out, &mut missing));
                    assert!(chunk.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
                }
                // A cancelled caller must leave the slot with the worker.
                batches.push(reads);
            }
            let submitted = batches.iter().map(LocalReads::len).sum::<usize>();
            let in_use = limit - slots.available_permits();
            drop(release);
            for mut reads in batches {
                while let Some(done) = reads.join_next().await {
                    assert_eq!(done.unwrap().1.unwrap(), b"x");
                }
            }
            assert_eq!(submitted, limit, "local ranges submitted together");
            assert_eq!(in_use, submitted);
            assert_eq!(slots.available_permits(), limit);
            // Once the backlog clears another build gets its complete batch.
            let mut f = local_inputs(&stores, &data, 100);
            f.read_slots = slots.clone();
            assert_eq!(f.read_all(&wants).await.unwrap(), vec![vec![b'x']; wants.len()]);
            assert_eq!(slots.available_permits(), limit);
        });
    }

    #[test]
    fn one_blocking_job_per_local_range() {
        use std::task::{Context, Poll, Waker};
        // With the only blocking worker held, let the read queue one
        // job. Once it finishes, hold the worker again before polling.
        async fn hold_worker() -> std::sync::mpsc::Sender<()> {
            let (started, ready) = tokio::sync::oneshot::channel();
            let (release, wait) = std::sync::mpsc::channel();
            tokio::task::spawn_blocking(move || {
                let _ = started.send(());
                let _ = wait.recv();
            });
            ready.await.unwrap();
            release
        }
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().max_blocking_threads(1).build().unwrap();
        rt.block_on(async {
            let (_d, data) = data("one-read").await;
            let file = Path::new(&data).join("range");
            std::fs::write(&file, b"012345").unwrap();
            let worker = hold_worker().await;
            let slots = read_slots();
            let mut read = std::pin::pin!(read_range(&slots, &file, 2, 3));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(read.as_mut().poll(&mut cx).is_pending());
            drop(worker);
            let worker = hold_worker().await;
            assert!(matches!(read.as_mut().poll(&mut cx), Poll::Ready(Ok(bytes)) if bytes == b"234"), "extra blocking job for one range");
            drop(worker);
            assert_eq!(read_range(&slots, &file, 4, 3).await.unwrap_err().kind(), std::io::ErrorKind::UnexpectedEof);
            assert!(read_range(&slots, &file, 6, 0).await.unwrap().is_empty());
            std::fs::remove_file(&file).unwrap();
            assert_eq!(read_range(&slots, &file, 0, 1).await.unwrap_err().kind(), std::io::ErrorKind::NotFound);
        });
    }

    #[tokio::test]
    async fn a_round_is_read_at_once_in_order_within_the_budget() {
        let (_d, data) = data("read-all").await;
        put(&data, "warm/1/00000000000000000002.seg", b"0123456789");
        let s = Arc::new(MemStore::new(DcId(1)));
        s.insert(&object_key(GroupId(1), Kind::Warm, LogIndex(3)), b"abcdef".to_vec());
        let stores = vec![s.clone()];
        let mut f = local_inputs(&stores, &data, 100);
        let (local, remote) = ("warm/1/00000000000000000002.seg".to_string(), "warm/1/00000000000000000003.seg".to_string());
        // More reads than run at once; two of a file only S3 has, among them.
        let mut wants: Vec<Want> = (0..READS_AT_ONCE as u64 + 5).map(|i| (local.clone(), i % 10, 1)).collect();
        wants.insert(3, (remote.clone(), 0, 2));
        wants.push((remote.clone(), 4, 2));
        let got = f.read_all(&wants).await.unwrap();
        let mut want: Vec<Vec<u8>> = (0..READS_AT_ONCE as u8 + 5).map(|i| vec![b'0' + i % 10]).collect();
        want.insert(3, b"ab".to_vec());
        want.push(b"ef".to_vec());
        assert_eq!(got, want, "in the order asked");
        assert_eq!(f.fetched.len(), 1, "downloaded once");
        assert_eq!(f.budget, 100 - (READS_AT_ONCE as u64 + 5) - 4);
        // A round past what is left fails whole, and takes nothing.
        let left = f.budget;
        let big = vec![(local.clone(), 0, 10); 10];
        assert!(f.read_all(&big).await.unwrap_err().contains("past the job's"));
        assert_eq!(f.budget, left);
        // One failed read fails the round.
        assert!(f.read_all(&[(local.clone(), 0, 1), (local.clone(), 9, 5)]).await.is_err());
        f.clear().await;
        assert_eq!(tmp_files(&data), 0);
    }

    /// The home store alone decides about a job's file: folding goes on
    /// whatever another DC's store does.
    #[tokio::test]
    async fn a_block_file_is_published_once_the_home_store_holds_it() {
        let (_d, data) = data("storeblock").await;
        let a = Arc::new(MemStore::new(DcId(1)));
        let b = Arc::new(MemStore::new(DcId(2)));
        let stores = vec![a.clone(), b.clone()];
        *lock(&b.hangs) = true;
        let id = FileId::of(GroupId(1), LogIndex(9), b"abc");
        *lock(&a.fail_puts) = 2;
        let o = tokio::time::timeout(Duration::from_secs(5), store_block(&stores, &data, &id, b"abc", B, &SLOTS)).await.expect("in time").unwrap();
        assert_eq!(o, ObjectRef { key: id.key(), len: 3, crc: crc32c::crc32c(b"abc") });
        assert_eq!(std::fs::read(Path::new(&data).join(id.key())).unwrap(), b"abc");
        assert_eq!(a.get(&id.key()).unwrap(), b"abc");
        // It holds other bytes under the name: no local file.
        let other = FileId::of(GroupId(1), LogIndex(10), b"abc");
        a.insert(&other.key(), b"other".to_vec());
        assert!(store_block(&stores, &data, &other, b"abc", B, &SLOTS).await.unwrap_err().contains("ALARM"));
        assert!(!Path::new(&data).join(other.key()).exists());
        assert_eq!(tmp_files(&data), 0);
    }

    /// The store has the file from an earlier attempt of the job, so nothing
    /// is read back from here.
    #[tokio::test]
    async fn a_block_file_that_the_disk_has_no_room_for_is_not_published() {
        if !crate::files::without_room("jobs::tests::a_block_file_that_the_disk_has_no_room_for_is_not_published") {
            return;
        }
        let (_d, data) = data("storeblock-full").await;
        let id = FileId::of(GroupId(1), LogIndex(9), b"abc");
        let s = Arc::new(MemStore::new(DcId(1)));
        s.insert(&id.key(), b"abc".to_vec());
        let stored = store_block(&[s], &data, &id, b"abc", B, &SLOTS).await;
        assert!(!Path::new(&data).join(id.key()).exists(), "{stored:?}");
        assert!(matches!(&stored, Err(e) if e.contains("too large")), "{stored:?}");
        assert_eq!(tmp_files(&data), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn keeper_mirrors_block_files_in_gen_order() {
        let (_d, data) = data("keeperblocks").await;
        let s = MemStore::new(DcId(1));
        let file = |gen, bytes: &[u8]| {
            let key = FileId::of(GroupId(1), LogIndex(gen), bytes).key();
            s.insert(&key, bytes.to_vec());
            key
        };
        let local = |key: &str| Path::new(&data).join(key);
        let (k5, k9) = (file(5, b"five"), file(9, b"nine"));
        s.insert("runs/1/5-3.run", b"not a block file".to_vec());
        let statuses = keeper_status();
        let mut k = Keeper::new(HOUR);
        assert_eq!(k.sync(&s, &data, &statuses).await, Ok(2));
        assert_eq!(k.take_changed(), vec![k5.clone(), k9.clone()]);
        assert_eq!(std::fs::read(local(&k9)).unwrap(), b"nine");
        assert!(!local("runs/1/5-3.run").exists());
        // A deposed leader's late file (a gen behind the cursor) is not
        // fetched; a newer one is.
        let (k7, k12) = (file(7, b"seven"), file(12, b"twelve"));
        assert_eq!(k.sync(&s, &data, &statuses).await, Ok(1));
        assert_eq!(k.take_changed(), vec![k12.clone()]);
        assert!(!local(&k7).exists());
        // A copy that is not the file its name states is never kept.
        let bad = FileId { group: GroupId(1), gen: LogIndex(20), crc: 1, len: 4 }.key();
        s.insert(&bad, b"oops".to_vec());
        assert_eq!(k.sync(&s, &data, &statuses).await, Ok(0));
        assert!(!local(&bad).exists());
        assert_eq!(tmp_files(&data), 0);
        // A store error ends the pass; the next pass retries.
        let k25 = file(25, b"twenty-five");
        *lock(&s.fail_gets) = 1;
        assert!(k.sync(&s, &data, &statuses).await.unwrap_err().contains("injected"));
        assert_eq!(k.sync(&s, &data, &statuses).await, Ok(1));
        assert!(local(&k25).exists());
        // A restarted keeper carries on after its newest local block file
        // (k7, behind it, is still not fetched).
        assert_eq!(newest_block(&data, GroupId(1)), Ok(Some(k25)));
        let k30 = file(30, b"thirty");
        let mut k = Keeper::new(HOUR);
        assert_eq!(k.sync(&s, &data, &statuses).await, Ok(1));
        assert_eq!(k.take_changed(), vec![k30.clone()]);
        assert!(!local(&k7).exists());
        assert_eq!(newest_block(&data, GroupId(1)), Ok(Some(k30.clone())));
        assert_eq!(newest_block(&data, GroupId(2)), Ok(None));
        // A restart with nothing newer in S3 still sets the cursor (no
        // directory scan on every pass).
        let mut k = Keeper::new(HOUR);
        assert_eq!(k.sync(&s, &data, &statuses).await, Ok(0));
        assert_eq!(k.blocks.get(&GroupId(1)), BlockCursor::at(&k30).as_ref());
        // Listed, then gone before the download: not there, no error.
        let gone = FileId::of(GroupId(1), LogIndex(40), b"gone");
        assert_eq!(download_block(&s, &data, &gone).await, Ok(false));
        assert_eq!(tmp_files(&data), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn keeper_mirrors_a_later_file_of_the_cursors_gen_that_sorts_first() {
        // An abandoned job and a later one at the same applied index
        // (an idle group) share a gen; their names sort by CRC.
        let (_d, data) = data("keepersamegen").await;
        let s = MemStore::new(DcId(1));
        let local = |key: &str| Path::new(&data).join(key);
        let name = |bytes: &'static [u8]| (FileId::of(GroupId(1), LogIndex(5), bytes).key(), bytes);
        let (mut first, mut second) = (name(b"abandoned job"), name(b"later job"));
        if first.0 < second.0 {
            std::mem::swap(&mut first, &mut second);
        }
        // `first` is mirrored first and sorts after `second`.
        s.insert(&first.0, first.1.to_vec());
        let statuses = keeper_status();
        let mut k = Keeper::new(HOUR);
        assert_eq!(k.sync(&s, &data, &statuses).await, Ok(1));
        s.insert(&second.0, second.1.to_vec());
        assert_eq!(k.sync(&s, &data, &statuses).await, Ok(1), "the cursor's gen is listed again");
        assert_eq!(k.take_changed(), vec![first.0.clone(), second.0.clone()]);
        assert_eq!(std::fs::read(local(&second.0)).unwrap(), second.1);
        // Names handled already are not downloaded again (even if removed here).
        std::fs::remove_file(local(&first.0)).unwrap();
        assert_eq!(k.sync(&s, &data, &statuses).await, Ok(0));
        assert!(!local(&first.0).exists());
        // A newer gen moves the cursor on; the older gen is not listed again.
        let k6 = FileId::of(GroupId(1), LogIndex(6), b"six").key();
        s.insert(&k6, b"six".to_vec());
        assert_eq!(k.sync(&s, &data, &statuses).await, Ok(1));
        assert_eq!(k.blocks.get(&GroupId(1)), BlockCursor::at(&k6).as_ref());
        // A restarted keeper lists its newest local file's gen again too.
        put(&data, &first.0, first.1);
        std::fs::remove_file(local(&k6)).unwrap();
        let k5b = name(b"third job at five").0;
        s.insert(&k5b, b"third job at five".to_vec());
        let mut k = Keeper::new(HOUR);
        assert_eq!(k.sync(&s, &data, &statuses).await, Ok(2), "k6 and the gen-5 file it never saw");
        assert!(local(&k5b).exists() && local(&k6).exists());
    }

    fn keeper_status() -> Vec<GroupStatus> {
        vec![GroupStatus {
            group: GroupId(1),
            role: Role::Learner,
            term: 1,
            commit: LogIndex(1),
            applied: LogIndex(0),
            first_index: LogIndex(1),
            learner_match: None,
            loading: false,
            load: 0,
            hot: vec![],
            keep_warm: vec![],
            warm_floor: None,
            snap_floor: None,
            snap_whole: None,
            dead_blocks: None,
            dead_goes_on: false,
            trim_stopped: false,
            tail_guard: false,
            tail_unguarded: 0,
            applies: false,
            replicas: 0,
            members: None,
            frozen: vec![],
            strays: vec![],
            state_bytes: 0,
        }]
    }

    const HOUR: Duration = Duration::from_secs(3600);

    /// Set `rel`'s mtime `secs` seconds in the past.
    fn age(data: &str, rel: &str, secs: u64) {
        let f = std::fs::File::options().write(true).open(Path::new(data).join(rel)).unwrap();
        f.set_modified(SystemTime::now() - Duration::from_secs(secs)).unwrap();
    }

    #[test]
    fn warm_start_is_the_window_edge_else_the_newest_local() {
        let d = std::env::temp_dir().join(format!("plinth-jobs-ws-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let data = d.to_string_lossy().to_string();
        let now = SystemTime::now();
        assert_eq!(warm_start(&data, GroupId(1), HOUR, now), Ok(None), "no directory");
        for i in [2, 5, 7] {
            put(&data, &format!("warm/1/{i:020}.seg"), b"x");
        }
        put(&data, "warm/1/notes.txt", b"ignored");
        age(&data, &format!("warm/1/{:020}.seg", 2), 7200);
        assert_eq!(warm_start(&data, GroupId(1), HOUR, now), Ok(Some(LogIndex(5))), "lowest young");
        for i in [5, 7] {
            age(&data, &format!("warm/1/{i:020}.seg"), 7200);
        }
        assert_eq!(warm_start(&data, GroupId(1), HOUR, now), Ok(Some(LogIndex(7))), "all old: the newest");
        // A future mtime counts as young.
        let f = std::fs::File::options().write(true).open(Path::new(&data).join(format!("warm/1/{:020}.seg", 5))).unwrap();
        f.set_modified(now + HOUR).unwrap();
        assert_eq!(warm_start(&data, GroupId(1), HOUR, now), Ok(Some(LogIndex(5))));
        let _ = std::fs::remove_dir_all(&d);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_restarted_keeper_fetches_only_gaps_inside_the_window() {
        let (_d, data) = data("restart").await;
        let s = MemStore::new(DcId(1));
        let g = GroupId(1);
        let seg = |i: u64| sealed(format!("w{i}").as_bytes());
        for i in 1..=6 {
            s.insert(&object_key(g, Kind::Warm, LogIndex(i)), seg(i));
        }
        // 1 and 2 were archived; 3 is local but past the window; 5 is a
        // gap inside it (a crash mid-download).
        for i in [3, 4, 6] {
            put(&data, &format!("warm/1/{i:020}.seg"), &seg(i));
        }
        age(&data, &format!("warm/1/{:020}.seg", 3), 7200);
        let mut k = Keeper::new(HOUR);
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(1));
        assert_eq!(k.take_changed(), vec![local_path(g, Kind::Warm, LogIndex(5))], "only the gap");
        assert_eq!(local_warm(&data, g), [3, 4, 5, 6].into_iter().map(LogIndex).collect(), "nothing past the window");
        // Another restart with every file local: nothing downloaded.
        let mut k = Keeper::new(HOUR);
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(0));
        assert!(k.take_changed().is_empty());
        // Later segments still arrive past the restored cursor.
        s.insert(&object_key(g, Kind::Warm, LogIndex(7)), seg(7));
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(1));
        // Down longer than the window: start at the newest local segment.
        for i in [4, 5, 6, 7] {
            age(&data, &format!("warm/1/{i:020}.seg"), 7200);
        }
        std::fs::remove_file(Path::new(&data).join(local_path(g, Kind::Warm, LogIndex(4)))).unwrap();
        s.insert(&object_key(g, Kind::Warm, LogIndex(8)), seg(8));
        let mut k = Keeper::new(HOUR);
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(1));
        assert_eq!(k.take_changed(), vec![local_path(g, Kind::Warm, LogIndex(8))], "4 is past the window: not fetched");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn new_keeper_back_fills_newest_base_later_deltas_and_all_warm() {
        let (_d, data) = data("backfill").await;
        let s = MemStore::new(DcId(2));
        let g = GroupId(1);
        for i in [5, 10] {
            s.insert(&object_key(g, Kind::Base, LogIndex(i)), format!("b{i}").into_bytes());
        }
        for i in [3, 7, 12, 14] {
            s.insert(&object_key(g, Kind::Snap, LogIndex(i)), format!("s{i}").into_bytes());
        }
        for i in [1, 2] {
            s.insert(&object_key(g, Kind::Warm, LogIndex(i)), sealed(format!("w{i}").as_bytes()));
        }
        let mut k = Keeper::new(HOUR);
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(5));
        let (bases, deltas) = scan_snaps(&Path::new(&data).join("snap/1")).unwrap();
        assert_eq!(bases, vec![LogIndex(10)], "only the newest base");
        assert_eq!(deltas, vec![LogIndex(12), LogIndex(14)], "only deltas after it");
        assert_eq!(local_warm(&data, g).len(), 2);
        // One notice per file created.
        let lp = |kind, i| local_path(g, kind, LogIndex(i));
        assert_eq!(
            k.take_changed(),
            vec![lp(Kind::Base, 10), lp(Kind::Snap, 12), lp(Kind::Snap, 14), lp(Kind::Warm, 1), lp(Kind::Warm, 2)]
        );
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(0));
        assert!(k.take_changed().is_empty());
        // Later objects arrive incrementally; a newer base drops covered deltas.
        s.insert(&object_key(g, Kind::Snap, LogIndex(15)), b"s15".to_vec());
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(1));
        assert_eq!(k.take_changed(), vec![lp(Kind::Snap, 15)]);
        s.insert(&object_key(g, Kind::Base, LogIndex(14)), b"b14".to_vec());
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(1));
        // The new base; the chain the pass began with (base 10 on) stays
        // (`a_new_base_keeps_the_chain_the_pass_began_with`).
        assert_eq!(k.take_changed(), vec![lp(Kind::Base, 14)]);
        let (bases, deltas) = scan_snaps(&Path::new(&data).join("snap/1")).unwrap();
        assert_eq!(bases, vec![LogIndex(10), LogIndex(14)]);
        assert_eq!(deltas, vec![LogIndex(12), LogIndex(14), LogIndex(15)]);
        // The next newer base removes what is below base 14's chain.
        s.insert(&object_key(g, Kind::Base, LogIndex(16)), b"b16".to_vec());
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(1));
        assert_eq!(k.take_changed(), vec![lp(Kind::Base, 16), lp(Kind::Base, 10), lp(Kind::Snap, 12)]);
    }

    /// This node leaves a group, which takes its files along, and joins it
    /// again empty while the helper runs on: everything is fetched again.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_group_that_left_and_came_back_is_mirrored_from_the_start() {
        let (_d, data) = data("cameback").await;
        let s = MemStore::new(DcId(1));
        let g = GroupId(1);
        for (kind, i) in [(Kind::Base, 10), (Kind::Snap, 12), (Kind::Snap, 14), (Kind::Warm, 1), (Kind::Warm, 2)] {
            s.insert(&object_key(g, kind, LogIndex(i)), sealed(b"bytes"));
        }
        s.insert(&sec_key(14, 14), b"part".to_vec());
        let [old, new] = stored_blocks(&s, [5, 9]);
        s.insert(&kept_blocks_key(g), kept(8, &[&old]).encode());
        let here = |data: &str| (local_files(data), local_gens(data));
        let mut k = Keeper::new(HOUR);
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(8));
        let all = here(&data);
        assert_eq!(all.1, [old.gen.0, new.gen.0]);
        let leave = || ["snap", "warm", "runs"].map(|kind| std::fs::remove_dir_all(Path::new(&data).join(kind).join("1")).unwrap());
        leave();
        assert_eq!(k.sync(&s, &data, &[]).await, Ok(0));
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(8));
        assert_eq!(here(&data), all);
        // It left and came back while one pass ran: no pass saw it gone.
        leave();
        k.forget(&BTreeSet::from([g]));
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(8));
        assert_eq!(here(&data), all);
    }

    /// A damaged object is passed over: what comes after it is mirrored, and
    /// the members hear of it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_damaged_object_does_not_stop_the_mirror() {
        let (_d, data) = data("mirrordamage").await;
        let s = MemStore::new(DcId(1));
        let g = GroupId(1);
        let mut damaged = BTreeSet::new();
        let mut hurt = |key: String| {
            s.damage(&key);
            damaged.insert(Gap { group: g, damaged: Some(key) });
        };
        for (kind, i) in [(Kind::Snap, 2), (Kind::Base, 3), (Kind::Base, 5), (Kind::Snap, 6), (Kind::Snap, 7), (Kind::Warm, 1), (Kind::Warm, 2)] {
            s.insert(&object_key(g, kind, LogIndex(i)), sealed(b"bytes"));
        }
        s.insert(&sec_key(7, 7), b"part".to_vec());
        let (first, second) = (FileId::of(g, LogIndex(3), b"one"), FileId::of(g, LogIndex(4), b"two"));
        s.insert(&first.key(), b"one".to_vec());
        s.insert(&second.key(), b"two".to_vec());
        for key in [object_key(g, Kind::Base, LogIndex(5)), object_key(g, Kind::Snap, LogIndex(6)), sec_key(7, 7), object_key(g, Kind::Warm, LogIndex(1)), first.key()] {
            hurt(key);
        }
        let mut k = Keeper::new(HOUR);
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(4));
        assert_eq!(k.take_changed(), vec![local_path(g, Kind::Base, LogIndex(3)), local_path(g, Kind::Snap, LogIndex(7)), local_path(g, Kind::Warm, LogIndex(2)), second.key()]);
        assert_eq!(k.take_gaps(), damaged);
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(0));
        assert_eq!(k.take_gaps(), BTreeSet::new(), "not read again");
        assert_eq!(tmp_files(&data), 0);
    }

    /// Local chain of group 1: base 10, deltas 12 and 14; S3 has base 14.
    async fn chain_and_newer_base(name: &str) -> (Dir, String, MemStore) {
        let (d, data) = data(name).await;
        let s = MemStore::new(DcId(1));
        let g = GroupId(1);
        s.insert(&object_key(g, Kind::Base, LogIndex(10)), b"b10".to_vec());
        for i in [12, 14] {
            s.insert(&object_key(g, Kind::Snap, LogIndex(i)), format!("s{i}").into_bytes());
        }
        let mut k = Keeper::new(HOUR);
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(3));
        s.insert(&object_key(g, Kind::Base, LogIndex(14)), b"b14".to_vec());
        (d, data, s)
    }

    /// A node made leader during a keeper pass (its status says so only
    /// later) restored from the local chain the pass began with: a newer
    /// base downloaded meanwhile removes none of that chain, so a RAM
    /// cache's unit reads still find their files. `prune_snapshots` removes
    /// it once the log is trimmed past the new base.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_new_base_keeps_the_chain_the_pass_began_with() {
        let (_d, data, s) = chain_and_newer_base("keepchain").await;
        let g = GroupId(1);
        let mut k = Keeper::new(HOUR);
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(1));
        assert_eq!(k.take_changed(), vec![local_path(g, Kind::Base, LogIndex(14))], "nothing removed");
        let (bases, deltas) = scan_snaps(&Path::new(&data).join("snap/1")).unwrap();
        assert_eq!(bases, vec![LogIndex(10), LogIndex(14)]);
        assert_eq!(deltas, vec![LogIndex(12), LogIndex(14)]);
        // (Delta 14 stays until a newer chain start: a restore of base 10
        // reads it.)
        let removed = prune_snapshots(&data, g, LogIndex(15), None).unwrap();
        assert_eq!(removed, vec![local_path(g, Kind::Snap, LogIndex(12)), local_path(g, Kind::Base, LogIndex(10))]);
        let (bases, deltas) = scan_snaps(&Path::new(&data).join("snap/1")).unwrap();
        assert_eq!((bases, deltas), (vec![LogIndex(14)], vec![LogIndex(14)]));
    }

    /// The newest status, read just before removing, says this node leads
    /// the group now: no snapshot file of it is removed.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_keeper_removes_no_snapshot_file_of_a_group_led_now() {
        let (_d, data, s) = chain_and_newer_base("ledsince").await;
        // A file below the chain's start, which a pass of a group not led
        // removes.
        put(&data, "snap/1/00000000000000000003.base", b"b3");
        let led = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let now = led.clone();
        let mut k = Keeper::new(HOUR).with_leads(Arc::new(move |g| g == GroupId(1) && now.load(std::sync::atomic::Ordering::Relaxed)));
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(1));
        let (bases, _) = scan_snaps(&Path::new(&data).join("snap/1")).unwrap();
        assert_eq!(bases, vec![LogIndex(3), LogIndex(10), LogIndex(14)], "led now: nothing removed");
        // Not led: the next newer base removes what is below the chain.
        led.store(false, std::sync::atomic::Ordering::Relaxed);
        s.insert(&object_key(GroupId(1), Kind::Base, LogIndex(16)), b"b16".to_vec());
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(1));
        let (bases, _) = scan_snaps(&Path::new(&data).join("snap/1")).unwrap();
        assert_eq!(bases, vec![LogIndex(14), LogIndex(16)], "not led: below the chain's start (14) removed");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_base_download_is_retried_next_pass() {
        // The base cursor moves only once the download worked.
        let (_d, data) = data("basefail").await;
        let s = MemStore::new(DcId(1));
        let g = GroupId(1);
        s.insert(&object_key(g, Kind::Base, LogIndex(10)), b"b10".to_vec());
        let mut k = Keeper::new(HOUR);
        *lock(&s.fail_gets) = 1;
        assert!(k.sync(&s, &data, &keeper_status()).await.unwrap_err().contains("injected"));
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(1));
        assert_eq!(k.take_changed(), vec![local_path(g, Kind::Base, LogIndex(10))]);
        let (bases, _) = scan_snaps(&Path::new(&data).join("snap/1")).unwrap();
        assert_eq!(bases, vec![LogIndex(10)]);
        // Downloaded: the cursor is past it now, no second download.
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(0));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn one_groups_error_does_not_stop_the_keeper_for_the_others() {
        // Group 1's download fails; group 2 is still synced in that pass.
        let (_d, data) = data("keepergroups").await;
        let s = MemStore::new(DcId(1));
        for g in [1, 2] {
            s.insert(&object_key(GroupId(g), Kind::Base, LogIndex(10)), format!("b{g}").into_bytes());
        }
        let two = GroupStatus { group: GroupId(2), ..keeper_status().remove(0) };
        let statuses = vec![keeper_status().remove(0), two];
        let mut k = Keeper::new(HOUR);
        *lock(&s.fail_gets) = 1;
        let e = k.sync(&s, &data, &statuses).await.unwrap_err();
        assert!(e.contains("group 1") && e.contains("injected"), "{e}");
        assert_eq!(k.take_changed(), vec![local_path(GroupId(2), Kind::Base, LogIndex(10))]);
        // Group 1 next pass.
        assert_eq!(k.sync(&s, &data, &statuses).await, Ok(1));
        assert_eq!(k.take_changed(), vec![local_path(GroupId(1), Kind::Base, LogIndex(10))]);
    }

    #[test]
    fn local_files_lists_snap_base_and_warm_of_every_group() {
        let d = std::env::temp_dir().join(format!("plinth-jobs-lf-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let _guard = Dir(d.clone());
        let data = d.to_string_lossy().to_string();
        assert_eq!(local_files(&data), vec![], "no directories yet");
        put(&data, "snap/2/00000000000000000004.snap", b"s");
        put(&data, "snap/2/00000000000000000003.base", b"b");
        put(&data, "warm/7/00000000000000000001.seg", b"w");
        put(&data, "warm/7/notes.txt", b"x");
        put(&data, "snap/abc/00000000000000000001.snap", b"x");
        assert_eq!(
            local_files(&data),
            vec![
                (GroupId(2), Kind::Snap, LogIndex(4)),
                (GroupId(2), Kind::Base, LogIndex(3)),
                (GroupId(7), Kind::Warm, LogIndex(1)),
            ]
        );
        // One group's directory cannot be read: the others' files are there.
        std::fs::write(Path::new(&data).join("snap/7"), b"no directory").unwrap();
        assert!(group_files(&data, GroupId(7)).is_err());
        assert_eq!(local_files(&data).len(), 2);
    }

    const DAY: u64 = plinth_core::limits::DAY_MS;

    fn sec_key(index: u64, time: u64) -> String {
        crate::files::side_key(GroupId(1), LogIndex(index), LogTime(time))
    }

    /// Group 1's snapshot file at `index`, taken at log time `time`.
    fn snapshot_at(index: u64, time: LogTime) -> Vec<u8> {
        let mut st = KvState::new(GroupId(1), DcId(1), &plinth_core::config::Tune::default());
        st.apply(LogIndex(index), 1, time, &[], &mut plinth_state::Effects::default());
        empty_snapshot(&mut st)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_side_part_fetch_takes_that_index_or_an_empty_file_when_an_old_one_is_deleted() {
        let (_d, data) = data("fetch-side").await;
        let a = Arc::new(MemStore::new(DcId(1)));
        let b = Arc::new(MemStore::new(DcId(2)));
        b.insert(&sec_key(5, 50), b"part5".to_vec());
        b.insert(&sec_key(6, 60), b"part6".to_vec());
        let stores = vec![a.clone(), b.clone()];
        let job = |request, index| FetchJob { request, keys: vec![], expect: None, base: None, side: Some((GroupId(1), LogIndex(index))) };
        assert_eq!(fetch(&stores, &data, &job(1, 5)).await, Ok(("fetch/1".into(), None)));
        assert_eq!(std::fs::read(Path::new(&data).join("fetch/1")).unwrap(), b"part5");
        // None stored (deleted: old): an empty file.
        put(&data, &local_path(GroupId(1), Kind::Snap, LogIndex(4)), &snapshot_at(4, LogTime(40)));
        assert_eq!(fetch(&stores, &data, &job(2, 4)).await, Ok(("fetch/2".into(), None)));
        assert_eq!(std::fs::read(Path::new(&data).join("fetch/2")).unwrap(), b"");
        // A store error is an error, never "none".
        *lock(&b.fail_gets) = 1;
        assert!(fetch(&stores, &data, &job(3, 6)).await.is_err());
        assert_eq!(fetch(&stores, &data, &job(3, 6)).await, Ok(("fetch/3".into(), None)));
        assert_eq!(std::fs::read(Path::new(&data).join("fetch/3")).unwrap(), b"part6");
        assert_eq!(tmp_files(&data), 0);
    }

    /// The stores lost a part: no empty file stands for it while what it
    /// holds counts, 8 days from its snapshot. The members may have it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_side_part_the_stores_lost_is_missing() {
        let (_d, data) = data("lost-side").await;
        let a = Arc::new(MemStore::new(DcId(1)));
        let b = Arc::new(MemStore::new(DcId(2)));
        for i in [3, 5] {
            a.insert(&sec_key(i, i * DAY), b"part".to_vec());
        }
        let stores = vec![a.clone(), b.clone()];
        let at = |request, index, day| fetch_side(&stores, &data, request, (GroupId(1), LogIndex(index)), LogTime(day * DAY));
        put(&data, &local_path(GroupId(1), Kind::Base, LogIndex(4)), &snapshot_at(4, LogTime(4 * DAY)));
        assert!(matches!(at(1, 4, 12).await, Err(FetchFailed::Missing(why)) if why.contains("side part")));
        *lock(&b.fail_lists) = 1;
        assert!(matches!(at(1, 4, 12).await, Err(FetchFailed::Failed(_))), "b may have it");
        // Which snapshot it is of cannot be told: no reason to go on without.
        assert!(matches!(at(1, 6, 99).await, Err(FetchFailed::Missing(_))));
        assert_eq!(at(1, 4, 13).await, Ok("fetch/1".into()));
        assert_eq!(std::fs::read(Path::new(&data).join("fetch/1")).unwrap(), b"");
        // Nothing in it counts any more: nor does what the other store says.
        *lock(&b.hangs) = true;
        let alone = tokio::time::timeout(Duration::from_secs(5), at(3, 4, 13)).await;
        assert_eq!(alone, Ok(Ok("fetch/3".into())), "the home store is enough");
        *lock(&b.hangs) = false;
        // One store has it damaged: the members are asked, whatever the
        // other says.
        a.insert(&sec_key(4, 4 * DAY), b"part".to_vec());
        a.damage(&sec_key(4, 4 * DAY));
        *lock(&b.fail_lists) = 1;
        assert!(matches!(at(1, 4, 13).await, Err(FetchFailed::Damaged { key, .. }) if key == sec_key(4, 4 * DAY)));
        // An operator gives it up: an empty part.
        b.insert(&sec_key(4, 4 * DAY), Vec::new());
        assert_eq!(at(2, 4, 12).await, Ok("fetch/2".into()));
        assert_eq!(tmp_files(&data), 0);
    }

    /// Hours of log time.
    const H: u64 = DAY / 24;

    /// A store with group 1's snapshots `(kind, index)`, each delta with a
    /// side part of its index's hour, and another group's.
    fn stored(snaps: &[(Kind, u64)]) -> MemStore {
        let s = MemStore::new(DcId(1));
        for &(kind, i) in snaps {
            s.insert(&object_key(GroupId(1), kind, LogIndex(i)), vec![1]);
            s.insert(&object_key(GroupId(2), kind, LogIndex(i)), vec![1]);
            if kind == Kind::Snap {
                s.insert(&sec_key(i, i * H), vec![1]);
            }
        }
        s.insert(&object_key(GroupId(1), Kind::Warm, LogIndex(1)), vec![1]);
        s
    }

    /// What `s` holds of group 1 as `(kind, index)`; the other group's
    /// snapshots and the segment are all there.
    fn left(s: &MemStore) -> Vec<(Kind, u64)> {
        let keys = s.keys();
        assert!(keys.contains(&object_key(GroupId(1), Kind::Warm, LogIndex(1))));
        let of = |g, kind| {
            let prefix = object_prefix(GroupId(g), kind);
            keys.iter().filter_map(|k| parse_object_key(&prefix, k)).map(|i| (kind, i.0)).collect::<Vec<_>>()
        };
        let sides = keys.iter().filter_map(|k| parse_side_key(&object_prefix(GroupId(1), Kind::Sec), k)).map(|(i, _)| (Kind::Sec, i.0));
        [of(1, Kind::Base), of(1, Kind::Snap), sides.collect()].concat()
    }

    /// Group 1's part at `index`, an hour of log time each, was verified.
    async fn pruned(s: &MemStore, index: u64, keep: u64, floor: Option<u64>) -> Result<usize, String> {
        prune_stored(s, GroupId(1), (LogIndex(index), LogTime(index * H)), keep, floor.map(LogIndex)).await
    }

    const CHAIN: [(Kind, u64); 9] = [
        (Kind::Snap, 1),
        (Kind::Snap, 2),
        (Kind::Base, 2),
        (Kind::Snap, 3),
        (Kind::Snap, 4),
        (Kind::Base, 4),
        (Kind::Snap, 5),
        (Kind::Base, 5),
        (Kind::Snap, 6),
    ];

    #[tokio::test]
    async fn old_side_parts_go_once_a_newer_one_is_8_days_younger() {
        let s = MemStore::new(DcId(1));
        for (i, t) in [(3, 0), (4, DAY), (5, 9 * DAY), (6, 9 * DAY)] {
            s.insert(&sec_key(i, t), vec![1]);
        }
        s.insert("1/2/sec/00000000000000000001-00000000000000000000", vec![1]);
        // The part at 5 (day 9): 3 is more than 8 days older, 4 is not;
        // another group's are not looked at.
        for (keep, n) in [(7 * DAY, 1), (7 * DAY, 0), (0, 0), (20 * DAY, 0)] {
            assert_eq!(prune_stored(&s, GroupId(1), (LogIndex(5), LogTime(9 * DAY)), keep, None).await, Ok(n));
        }
        let left: Vec<String> = s.keys();
        assert_eq!(left, vec![sec_key(4, DAY), sec_key(5, 9 * DAY), sec_key(6, 9 * DAY), "1/2/sec/00000000000000000001-00000000000000000000".to_string()]);
    }

    #[tokio::test]
    async fn stored_snapshots_go_below_the_base_that_restores_the_last_days() {
        let sides = |n: u64| (1..=n).map(|i| (Kind::Sec, i)).collect::<Vec<_>>();
        // The newest is of hour 6. Kept for 2 hours: a restore of hour 4 or
        // later may need 3 (hour 3, older), which is made from the base at 2.
        let s = stored(&CHAIN);
        assert_eq!(pruned(&s, 6, 2 * H, None).await, Ok(1), "only the delta below it");
        assert_eq!(left(&s), [vec![(Kind::Base, 2), (Kind::Base, 4), (Kind::Base, 5)], [2, 3, 4, 5, 6].map(|i| (Kind::Snap, i)).to_vec(), sides(6)].concat());
        // For 1 hour: from the base at 4.
        assert_eq!(pruned(&s, 6, H, None).await, Ok(3));
        assert_eq!(left(&s), [vec![(Kind::Base, 4), (Kind::Base, 5)], [4, 5, 6].map(|i| (Kind::Snap, i)).to_vec(), sides(6)].concat());
        // For no time: the newest set stays.
        assert_eq!(pruned(&s, 6, 0, None).await, Ok(2));
        assert_eq!(left(&s), [vec![(Kind::Base, 5), (Kind::Snap, 5), (Kind::Snap, 6)], sides(6)].concat());
        assert_eq!(pruned(&s, 6, 0, None).await, Ok(0));
    }

    /// The side parts name the log times of the snapshots, so they stay as
    /// long as these: with any `keep_ms`, 30 days leave no more than it asks.
    #[tokio::test]
    async fn snapshots_kept_for_longer_than_side_parts_go_too() {
        for keep_days in [7, 8, 10] {
            let s = MemStore::new(DcId(1));
            for day in 1..=30u64 {
                for kind in [Kind::Snap, Kind::Base] {
                    s.insert(&object_key(GroupId(1), kind, LogIndex(day)), vec![1]);
                }
                s.insert(&sec_key(day, day * DAY), vec![1]);
                prune_stored(&s, GroupId(1), (LogIndex(day), LogTime(day * DAY)), keep_days * DAY, None).await.unwrap();
            }
            let oldest = |kind| s.keys().iter().filter_map(|k| parse_object_key(&object_prefix(GroupId(1), kind), k)).min();
            // One older than the days kept, and what is newer.
            let first = LogIndex(30 - keep_days - 1);
            assert_eq!((oldest(Kind::Base), oldest(Kind::Snap)), (Some(first), Some(first)), "{keep_days} days");
            let sides = s.keys().iter().filter(|k| parse_side_key(&object_prefix(GroupId(1), Kind::Sec), k).is_some()).count() as u64;
            assert!(sides <= keep_days + 2, "{sides} side parts for {keep_days} days");
        }
    }

    /// An export goes with the snapshots from before its import, whoever
    /// leads and whatever a helper remembers: while a snapshot is kept that
    /// may be older, a member that starts there replays the import.
    #[tokio::test]
    async fn a_moves_exports_go_once_every_kept_snapshot_is_past_their_import() {
        let chain: Vec<(Kind, u64)> = (1..=60).map(|i| (Kind::Snap, i)).chain([(Kind::Base, 10), (Kind::Base, 40), (Kind::Base, 60)]).collect();
        let s = stored(&chain);
        let export = |group, epoch| crate::files::export_key(GroupId(group), plinth_core::MoveUnit::VShard(plinth_core::VShardId(3)), epoch);
        // Stored at hours 5, 14, 15 and 16; another group's at hour 1.
        for (key, hour) in [(export(1, 4), 5), (export(1, 6), 14), (export(1, 7), 15), (export(1, 8), 16), (export(2, 4), 1)] {
            s.insert(&key, vec![1]);
            s.stored_at(&key, Some(hour * H));
        }
        let exports = |s: &MemStore| s.keys().into_iter().filter(|k| k.starts_with("move/")).collect::<Vec<_>>();
        let all = exports(&s);
        // The base at 10 is kept: it may be from before each import.
        pruned(&s, 45, 6 * H, None).await.unwrap();
        assert!(left(&s).contains(&(Kind::Base, 10)));
        assert_eq!(exports(&s), all);
        // The one at 40 is the oldest: a day and more after hours 5 to 15.
        pruned(&s, 60, 18 * H, None).await.unwrap();
        assert!(!left(&s).contains(&(Kind::Base, 10)));
        assert_eq!(exports(&s), [export(1, 8), export(2, 4)]);
        // One without a known time stays.
        let s = stored(&chain);
        s.insert(&export(1, 4), vec![1]);
        s.stored_at(&export(1, 4), None);
        pruned(&s, 60, 0, None).await.unwrap();
        assert_eq!(exports(&s), [export(1, 4)]);
    }

    #[tokio::test]
    async fn no_stored_snapshot_goes_without_a_base_or_above_the_floor() {
        let s = stored(&[(Kind::Snap, 1), (Kind::Snap, 2), (Kind::Snap, 3), (Kind::Base, 3)]);
        assert_eq!(pruned(&s, 3, 0, None).await, Ok(0), "the base is newer than the last old one");
        // The leader still reads its file at 3: its base at 2 and all after.
        let s = stored(&CHAIN);
        assert_eq!(pruned(&s, 6, 0, Some(3)).await, Ok(1));
        assert_eq!(left(&s)[..4], [(Kind::Base, 2), (Kind::Base, 4), (Kind::Base, 5), (Kind::Snap, 2)]);
        assert_eq!(pruned(&s, 6, 0, Some(1)).await, Ok(0));
    }

    #[tokio::test]
    async fn stored_snapshots_go_newest_delta_first_and_bases_last() {
        let chain = [(Kind::Base, 1), (Kind::Snap, 1), (Kind::Snap, 2), (Kind::Snap, 3), (Kind::Snap, 4), (Kind::Base, 5), (Kind::Snap, 5), (Kind::Snap, 6)];
        // Whatever a store that fails part way still holds restores: each
        // delta has a base and every delta between.
        for works in 0..=5 {
            let s = stored(&chain);
            *lock(&s.deletes_left) = Some(works);
            assert_eq!(pruned(&s, 6, 0, None).await.is_ok(), works == 5);
            let kept = left(&s);
            assert_eq!(kept.iter().filter(|(kind, _)| *kind != Kind::Sec).count(), chain.len() - works as usize);
            for d in 1..=6 {
                if kept.contains(&(Kind::Snap, d)) {
                    let base = (1..=d).rev().find(|b| kept.contains(&(Kind::Base, *b)));
                    let base = base.unwrap_or_else(|| panic!("{works}: no base below {d}: {kept:?}"));
                    assert!((base + 1..=d).all(|i| kept.contains(&(Kind::Snap, i))), "{works}: a gap below {d}: {kept:?}");
                }
            }
        }
    }

    /// A server that was away has snapshots here that the stores deleted
    /// meanwhile: the sweep does not bring them back.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_sweep_stores_no_snapshot_below_a_stores_first_base() {
        let (_d, data) = data("sweep-old").await;
        let mut st = KvState::new(GroupId(1), DcId(1), &plinth_core::config::Tune::default());
        for (kind, i) in [(Kind::Snap, 2), (Kind::Base, 3), (Kind::Snap, 4), (Kind::Snap, 5)] {
            put(&data, &local_path(GroupId(1), kind, LogIndex(i)), &empty_snapshot(&mut st));
        }
        let stores = vec![Arc::new(MemStore::new(DcId(1))), Arc::new(MemStore::new(DcId(2)))];
        let key = |kind, i| object_key(GroupId(1), kind, LogIndex(i));
        stores[0].insert(&key(Kind::Base, 4), b"base".to_vec());
        stores[0].insert(&key(Kind::Base, 9), b"base".to_vec());
        let slots = [Semaphore::new(1), Semaphore::new(1)];
        let backoff = Backoff { min: Duration::from_millis(1), max: Duration::from_millis(1) };
        assert_eq!(upload_sweep::<plinth_kvtest::Kv, _>(&stores, &data, backoff, &slots).await, 2 + 4);
        assert_eq!(stores[0].keys(), [key(Kind::Base, 4), key(Kind::Base, 9), key(Kind::Snap, 4), key(Kind::Snap, 5)]);
        assert_eq!(stores[1].keys(), [key(Kind::Base, 3), key(Kind::Snap, 2), key(Kind::Snap, 4), key(Kind::Snap, 5)]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn sweep_rejects_damaged_snapshots_and_bases_before_upload() {
        let (_d, data) = data("sweep-damage").await;
        let store = MemStore::new(DcId(1));
        for kind in [Kind::Snap, Kind::Base] {
            let at = (GroupId(1), kind, LogIndex(9));
            put(&data, &local_path(at.0, kind, at.2), b"truncated");
            let result = sweep_one::<plinth_kvtest::Kv, _>(&store, 0, &data, at, &mut None, B, &[Semaphore::new(1)]).await;
            assert!(matches!(result, Swept::Failed));
            assert!(store.keys().is_empty());
        }
    }

    /// The only write of a group made its segment and its snapshot, both named
    /// by its entry: the sweep stores the newest segment too, as it is closed,
    /// and the snapshot only after it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_sweep_stores_the_newest_segment_before_the_snapshot_at_it() {
        let (_d, data) = data("sweep-newest").await;
        let mut st = KvState::new(GroupId(1), DcId(1), &plinth_core::config::Tune::default());
        let segment = local_path(GroupId(1), Kind::Warm, LogIndex(5));
        put(&data, &local_path(GroupId(1), Kind::Snap, LogIndex(5)), &empty_snapshot(&mut st));
        put(&data, &segment, b"cut short by a crash");
        let (stores, slots) = ([Arc::new(MemStore::new(DcId(1)))], [Semaphore::new(1)]);
        assert_eq!(upload_sweep::<plinth_kvtest::Kv, _>(&stores, &data, B, &slots).await, 0);
        put(&data, &segment, &sealed(b"records"));
        assert_eq!(upload_sweep::<plinth_kvtest::Kv, _>(&stores, &data, B, &slots).await, 2);
        assert_eq!(stores[0].keys(), [Kind::Snap, Kind::Warm].map(|kind| object_key(GroupId(1), kind, LogIndex(5))));
    }

    /// A closed newest warm segment (carrying a valid `MSWE` trailer on disk)
    /// must be uploaded by startup `upload_sweep` even when no snapshot at or
    /// above it exists on disk yet, while an unsealed open segment is still skipped.
    #[tokio::test(flavor = "multi_thread")]
    async fn startup_sweep_uploads_closed_newest_warm_without_snapshot() {
        let (_d, data) = data("sweep-closed-newest-warm").await;
        let closed = sealed(b"closed warm segment");
        put(&data, &local_path(GroupId(1), Kind::Warm, LogIndex(45)), &closed);
        put(&data, &local_path(GroupId(2), Kind::Warm, LogIndex(10)), b"still open without trailer");
        let backup = Arc::new(MemStore::new(DcId(2)));
        let slots = [Semaphore::new(2)];
        let uploaded = upload_sweep::<plinth_kvtest::Kv, _>(std::slice::from_ref(&backup), &data, B, &slots).await;
        assert_eq!(uploaded, 1, "closed newest Warm(45) must be uploaded; unsealed Warm(10) skipped");
        assert_eq!(backup.get(&object_key(GroupId(1), Kind::Warm, LogIndex(45))), Some(closed));
        assert!(backup.get(&object_key(GroupId(2), Kind::Warm, LogIndex(10))).is_none());
    }

    #[tokio::test]
    async fn a_listing_of_side_parts_ends_at_the_first_young_one() {
        let s = MemStore::new(DcId(1));
        for i in 1..=2500 {
            s.insert(&sec_key(i, i), vec![1]);
        }
        let old = |n: u64| move |i: LogIndex, _: LogTime| i.0 <= n;
        assert_eq!(old_sides(&s, GroupId(1), old(10)).await.unwrap().len(), 10);
        assert_eq!(*lock(&s.lists), 1);
        assert_eq!(old_sides(&s, GroupId(1), old(2100)).await.unwrap().len(), 2100);
        assert_eq!(*lock(&s.lists), 4);
        assert_eq!(old_sides(&s, GroupId(1), old(9999)).await.unwrap().len(), 2500);
    }

    #[tokio::test]
    async fn local_side_parts_go_with_their_snapshots() {
        let (_d, data) = data("prune-side").await;
        put(&data, "snap/1/00000000000000000002.base", b"b");
        put(&data, "snap/1/00000000000000000005.snap", b"d");
        for i in [1, 2, 5, 6] {
            put(&data, &local_path(GroupId(1), Kind::Sec, LogIndex(i)), b"p");
        }
        let removed = prune_snapshots(&data, GroupId(1), LogIndex(3), None).unwrap();
        let sec = |i| local_path(GroupId(1), Kind::Sec, LogIndex(i));
        assert_eq!(removed, vec![sec(1)]);
        // Part 2 belongs to the chain's start; it may not be stored yet, and
        // its snapshot's upload waits for it.
        assert_eq!(scan_sides(&Path::new(&data).join("snap/1")).unwrap(), vec![LogIndex(2), LogIndex(5), LogIndex(6)]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_keeper_keeps_only_the_newest_side_part() {
        let (_d, data) = data("keeper-side").await;
        let s = MemStore::new(DcId(1));
        s.insert(&sec_key(3, 30), b"p3".to_vec());
        s.insert(&sec_key(7, 70), b"p7".to_vec());
        let mut k = Keeper::new(HOUR);
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(1));
        let sec = |i| local_path(GroupId(1), Kind::Sec, LogIndex(i));
        assert_eq!(k.take_changed(), vec![sec(7)]);
        assert_eq!(std::fs::read(Path::new(&data).join(sec(7))).unwrap(), b"p7");
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(0));
        // An older one appearing later is not fetched; a newer one is.
        s.insert(&sec_key(5, 50), b"p5".to_vec());
        s.insert(&sec_key(9, 90), b"p9".to_vec());
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(1));
        assert_eq!(k.take_changed(), vec![sec(9)]);
    }

    /// Empty, it would say that nothing was queued at the snapshot, and this
    /// member would lead without those entries.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_keeper_does_not_keep_a_side_part_that_the_disk_has_no_room_for() {
        if !crate::files::without_room("jobs::tests::a_keeper_does_not_keep_a_side_part_that_the_disk_has_no_room_for") {
            return;
        }
        let (_d, data) = data("keeper-side-full").await;
        let s = MemStore::new(DcId(1));
        s.insert(&sec_key(7, 70), b"p7".to_vec());
        let mut k = Keeper::new(HOUR);
        let synced = k.sync(&s, &data, &keeper_status()).await;
        assert!(!Path::new(&data).join(local_path(GroupId(1), Kind::Sec, LogIndex(7))).exists(), "{synced:?}");
        assert!(matches!(&synced, Err(e) if e.contains("too large")), "{synced:?}");
        assert!(k.take_changed().is_empty());
        assert_eq!(tmp_files(&data), 0);
    }

    #[test]
    fn a_segment_at_or_below_a_snapshot_is_not_open() {
        let open = |snapshot| {
            let warm = [2, 6].map(|i| (GroupId(1), Kind::Warm, LogIndex(i)));
            let other = [(GroupId(1), Kind::Sec, LogIndex(9)), (GroupId(2), Kind::Snap, LogIndex(9))];
            open_segments(&[&warm[..], &other, &[snapshot]].concat())
        };
        let newest = BTreeMap::from([(GroupId(1), LogIndex(6))]);
        for kind in [Kind::Snap, Kind::Base] {
            assert_eq!(open((GroupId(1), kind, LogIndex(5))), newest);
            assert_eq!(open((GroupId(1), kind, LogIndex(6))), BTreeMap::new());
        }
    }

    #[test]
    fn newest_warm_is_per_group_and_ignores_snapshots() {
        let files = [
            (GroupId(1), Kind::Warm, LogIndex(3)),
            (GroupId(1), Kind::Warm, LogIndex(9)),
            (GroupId(1), Kind::Snap, LogIndex(20)),
            (GroupId(2), Kind::Warm, LogIndex(4)),
            (GroupId(3), Kind::Base, LogIndex(4)),
        ];
        assert_eq!(newest_warm(files.into_iter()), BTreeMap::from([(GroupId(1), LogIndex(9)), (GroupId(2), LogIndex(4))]));
    }

    #[tokio::test]
    async fn archive_needs_age_and_every_store() {
        let (_d, data) = data("archive").await;
        put(&data, "warm/1/00000000000000000003.seg", b"old");
        let a = Arc::new(MemStore::new(DcId(1)));
        let b = Arc::new(MemStore::new(DcId(2)));
        let key = object_key(GroupId(1), Kind::Warm, LogIndex(3));
        a.insert(&key, b"old".to_vec());
        // The newest segment may be open: kept even when both stores match.
        put(&data, "warm/1/00000000000000000009.seg", b"new");
        for s in [&a, &b] {
            s.insert(&object_key(GroupId(1), Kind::Warm, LogIndex(9)), b"new".to_vec());
        }
        let stores = vec![a, b.clone()];
        let none = BTreeMap::new();
        let nothing: Result<Vec<String>, String> = Ok(vec![]);
        assert_eq!(archive(&stores, &data, Duration::from_secs(3_600), &none).await, nothing, "too young");
        assert_eq!(archive(&stores, &data, Duration::ZERO, &none).await, nothing, "missing in the backup DC");
        b.insert(&key, b"different".to_vec());
        assert_eq!(archive(&stores, &data, Duration::ZERO, &none).await, nothing, "backup copy differs");
        b.insert(&key, b"old".to_vec());
        let keep = BTreeMap::from([(GroupId(1), WarmRule { floor: Floor::All, keep: BTreeSet::from([LogIndex(3)]) })]);
        assert_eq!(archive(&stores, &data, Duration::ZERO, &keep).await, nothing, "kept for the outbox");
        // Block files are not the archive's (GC removes them).
        put(&data, "runs/1/u5-1-2.run", b"run");
        assert_eq!(archive(&stores, &data, Duration::ZERO, &none).await, Ok(vec!["warm/1/00000000000000000003.seg".to_string()]));
        assert!(Path::new(&data).join("runs/1/u5-1-2.run").exists());
        assert!(!Path::new(&data).join("warm/1/00000000000000000003.seg").exists());
        assert!(Path::new(&data).join("warm/1/00000000000000000009.seg").exists(), "possibly open");
        assert!(stores[0].get(&key).is_some(), "never deleted from S3");
        // Covered by blocks: removed however young, unless at or past the
        // floor, kept, or the newest.
        let seg = |i: u64| local_path(GroupId(1), Kind::Warm, LogIndex(i));
        for i in [4, 6, 7] {
            put(&data, &seg(i), b"w");
            for s in &stores {
                s.insert(&object_key(GroupId(1), Kind::Warm, LogIndex(i)), b"w".to_vec());
            }
        }
        let rule = |floor, keep: &[u64]| BTreeMap::from([(GroupId(1), WarmRule { floor, keep: keep.iter().map(|i| LogIndex(*i)).collect() })]);
        assert_eq!(archive(&stores, &data, HOUR, &rule(Floor::Unknown, &[])).await, nothing, "no floor: the window only");
        assert_eq!(archive(&stores, &data, HOUR, &rule(Floor::Below(LogIndex(7)), &[6])).await, Ok(vec![seg(4)]));
        let mut all = archive(&stores, &data, HOUR, &rule(Floor::All, &[])).await.unwrap();
        all.sort();
        assert_eq!(all, vec![seg(6), seg(7)]);
        assert!(Path::new(&data).join(seg(9)).exists(), "the newest stays even when every segment is covered");
    }

    #[test]
    fn floors_cover_what_blocks_hold_and_round_trip() {
        let mut st = keeper_status().remove(0);
        assert_eq!((Floor::of_leader(&st), Floor::for_keepers(&st)), (Floor::All, Floor::All));
        let loading = GroupStatus { loading: true, ..st.clone() };
        assert_eq!((Floor::of_leader(&loading), Floor::for_keepers(&loading)), (Floor::Unknown, Floor::Unknown), "not known while loading");
        st.keep_warm = vec![LogIndex(9), LogIndex(4)];
        assert_eq!(Floor::of_leader(&st), Floor::All, "keep_warm is the leader's own rule");
        assert_eq!(Floor::for_keepers(&st), Floor::Below(LogIndex(4)), "keepers do not see keep_warm");
        st.warm_floor = Some(LogIndex(3));
        assert_eq!(Floor::for_keepers(&st), Floor::Below(LogIndex(3)));
        st.warm_floor = Some(LogIndex(7));
        assert_eq!((Floor::of_leader(&st), Floor::for_keepers(&st)), (Floor::Below(LogIndex(7)), Floor::Below(LogIndex(4))));
        let below = Floor::Below(LogIndex(7));
        assert!(below.covers(LogIndex(6)) && !below.covers(LogIndex(7)));
        assert!(Floor::All.covers(LogIndex(u64::MAX)) && !Floor::Unknown.covers(LogIndex(0)));
        for f in [Floor::All, below] {
            assert_eq!(f.encode().map(|b| Floor::decode(&b)), Some(f));
        }
        assert_eq!(Floor::Unknown.encode(), None, "never written");
        assert_eq!((Floor::decode(b"junk"), Floor::decode(&[0xff])), (Floor::Unknown, Floor::Unknown));
    }

    #[tokio::test]
    async fn next_segment_is_the_lower_of_the_local_folder_and_s3() {
        let (_d, data) = data("next-seg").await;
        let s = Arc::new(MemStore::new(DcId(1)));
        let stores = [s.clone()];
        let g = GroupId(1);
        let prefix = object_prefix(g, Kind::Warm);
        std::fs::create_dir_all(Path::new(&data).join("warm/1")).unwrap();
        for i in [5u64, 20] {
            std::fs::write(Path::new(&data).join(format!("warm/1/{i:020}.seg")), b"x").unwrap();
        }
        std::fs::write(Path::new(&data).join("warm/1/junk"), b"x").unwrap();
        for i in [10u64, 30] {
            s.insert(&object_key(g, Kind::Warm, LogIndex(i)), b"x".to_vec());
        }
        s.insert(&object_key(GroupId(2), Kind::Warm, LogIndex(7)), b"other group".to_vec());
        // (Files without a header: nothing tells what lies before them.)
        let next = |after: u64, below: Option<u64>| next_segment(&stores, &data, g, &prefix, (LogIndex(after), LogIndex(after), below.map(LogIndex)));
        assert_eq!(next(0, None).await, Ok(Some(LogIndex(5))), "the first, local");
        assert_eq!(next(5, None).await, Ok(Some(LogIndex(10))), "a segment only S3 has: another leader closed it");
        assert_eq!(next(10, None).await, Ok(Some(LogIndex(20))), "a segment only the disk has: not uploaded yet");
        assert_eq!(next(20, None).await, Ok(Some(LogIndex(30))));
        assert_eq!(next(30, None).await, Ok(None), "nothing after the newest");
        assert_eq!(next(10, Some(20)).await, Ok(None), "below is exclusive");
        assert_eq!(next(10, Some(21)).await, Ok(Some(LogIndex(20))));
        assert_eq!(next(0, Some(5)).await, Ok(None));
        let none = next_segment(&stores, &data, GroupId(3), &object_prefix(GroupId(3), Kind::Warm), (LogIndex(0), LogIndex(0), None)).await;
        assert_eq!(none, Ok(None), "no folder, no objects");
        *lock(&s.fail_lists) = 1;
        assert!(next(0, None).await.unwrap_err().contains("injected"), "the local folder alone may skip segments");
    }

    /// A segment on the disk whose header says that the reader has read
    /// all before it is named without S3: a store that fails or hangs holds
    /// up no reader of what is on the disk. If a record lies between, only
    /// S3 can tell where.
    #[tokio::test]
    async fn next_segment_names_a_local_one_that_follows_the_readers_record_without_s3() {
        use plinth_core::feed::{FeedMark, FeedPos};
        let (_d, data) = data("next-seg-local").await;
        let s = Arc::new(MemStore::new(DcId(1)));
        let stores = [s.clone()];
        let g = GroupId(1);
        let prefix = object_prefix(g, Kind::Warm);
        std::fs::create_dir_all(Path::new(&data).join("warm/1")).unwrap();
        // The segment at `seg`, after one whose last record is at `last`.
        let write = |seg: u64, last: u64| {
            let before = FeedPos { group: g, seg: LogIndex(1), offset: 90, last: FeedMark { index: LogIndex(last), term: 1 } };
            let w = plinth_state::warm::SegmentWriter::after(g, LogIndex(seg), LogTime(1), before);
            let open = w.open_seg();
            let mut bytes = w.finish(open).bytes;
            bytes.extend_from_slice(&[7; 2 * SEG_HEAD_BYTES]);
            std::fs::write(Path::new(&data).join(segment_path(g, LogIndex(seg))), bytes).unwrap();
        };
        write(20, 15);
        write(40, 35);
        s.insert(&object_key(g, Kind::Warm, LogIndex(30)), b"x".to_vec());
        *lock(&s.fail_lists) = u32::MAX;
        let next = |after: u64, read: u64| next_segment(&stores, &data, g, &prefix, (LogIndex(after), LogIndex(read), None));
        assert_eq!(next(10, 15).await, Ok(Some(LogIndex(20))));
        assert_eq!(next(10, 17).await, Ok(Some(LogIndex(20))));
        assert!(next(10, 14).await.is_err(), "a record at 15 lies before it");
        assert!(next(20, 25).await.is_err(), "a record at 35 lies before the next one");
        assert!(next(40, 45).await.is_err(), "nothing local after it");
        *lock(&s.fail_lists) = 0;
        assert_eq!(next(20, 25).await, Ok(Some(LogIndex(30))), "where S3 has it");
        assert_eq!(*lock(&s.lists), 1);
    }

    /// S3 that takes the listing and never answers is an error soon, not
    /// after the store client's minutes.
    #[tokio::test(start_paused = true)]
    async fn next_segment_gives_up_a_listing_that_hangs() {
        struct Hangs;
        impl ObjectStore for Hangs {
            fn dc(&self) -> DcId {
                DcId(1)
            }
            async fn put_file(&self, _: &str, _: &Path, _: u64, _: u32, _: bool) -> Result<(), StoreError> {
                unreachable!("only listed")
            }
            async fn head(&self, _: &str) -> Result<Option<ObjectMeta>, StoreError> {
                unreachable!("only listed")
            }
            async fn get_to_file(&self, _: &str, _: &Path) -> Result<Option<Downloaded>, StoreError> {
                unreachable!("only listed")
            }
            async fn list(&self, _: &str, _: Option<&str>, _: usize) -> Result<Vec<String>, StoreError> {
                std::future::pending().await
            }
            async fn delete(&self, _: &str) -> Result<(), StoreError> {
                unreachable!("only listed")
            }
        }
        let (_d, data) = data("next-seg-hangs").await;
        let stores = [Arc::new(Hangs)];
        let ask = next_segment(&stores, &data, GroupId(1), "warm/", (LogIndex(0), LogIndex(0), None));
        let got = tokio::time::timeout(Duration::from_secs(60), ask).await.expect("no answer in a minute");
        assert!(got.unwrap_err().contains("no answer"));
    }

    /// A local folder that cannot be listed is an error, not "no local
    /// segment": S3 alone may lack segments not uploaded yet.
    #[tokio::test]
    async fn next_segment_fails_if_the_local_folder_cannot_be_listed() {
        let (_d, data) = data("next-seg-unlisted").await;
        let s = Arc::new(MemStore::new(DcId(1)));
        let g = GroupId(4);
        let prefix = object_prefix(g, Kind::Warm);
        s.insert(&object_key(g, Kind::Warm, LogIndex(30)), b"x".to_vec());
        // A plain file where the folder goes: listing it fails (ENOTDIR),
        // whoever runs the test (root reads any folder).
        std::fs::create_dir_all(Path::new(&data).join("warm")).unwrap();
        std::fs::write(Path::new(&data).join("warm/4"), b"not a folder").unwrap();
        let got = next_segment(&[s], &data, g, &prefix, (LogIndex(0), LogIndex(0), None)).await;
        assert!(got.as_ref().is_err_and(|e| e.contains("warm/4")), "{got:?}");
    }

    /// A failing or timing-out `home_s3` must make `next_segment` return `Err`
    /// even when `backup_s3` answers `Ok(vec![])` or `Ok(vec![later])`, so feed
    /// readers never permanently skip warm segments not yet in `backup_s3`.
    #[tokio::test(start_paused = true)]
    async fn next_segment_errors_when_home_store_fails_despite_backup_answer() {
        let (_d, data) = data("next-seg-home-fail").await;
        let home = Arc::new(MemStore::new(DcId(1)));
        let backup = Arc::new(MemStore::new(DcId(2)));
        let stores = [home.clone(), backup.clone()];
        let g = GroupId(1);
        let prefix = object_prefix(g, Kind::Warm);
        home.insert(&object_key(g, Kind::Warm, LogIndex(100)), b"seg100".to_vec());
        home.insert(&object_key(g, Kind::Warm, LogIndex(120)), b"seg120".to_vec());

        // Case 1: home_s3 fails while backup_s3 is empty -> must Err, never Ok(None).
        *lock(&home.fail_lists) = u32::MAX;
        let got = next_segment(&stores, &data, g, &prefix, (LogIndex(80), LogIndex(80), None)).await;
        assert!(got.is_err(), "home_s3 failure with empty backup_s3 must error, got {got:?}");

        // Case 2: home_s3 fails while backup_s3 only holds later Warm(120) -> must Err, never Ok(Some(120)).
        backup.insert(&object_key(g, Kind::Warm, LogIndex(120)), b"seg120".to_vec());
        let got = next_segment(&stores, &data, g, &prefix, (LogIndex(80), LogIndex(80), None)).await;
        assert!(got.is_err(), "home_s3 failure with lagging backup_s3 must error, got {got:?}");

        // Case 3: local disk also holds later Warm(120) without a header following read=80 -> still Err.
        put(&data, &local_path(g, Kind::Warm, LogIndex(120)), b"later without header");
        let got = next_segment(&stores, &data, g, &prefix, (LogIndex(80), LogIndex(80), None)).await;
        assert!(got.is_err(), "home_s3 failure with non-following local Warm(120) must error, got {got:?}");

        // Case 4: home_s3 times out past NEXT_SEGMENT_WAIT while backup_s3 answers immediately -> must Err.
        *lock(&home.fail_lists) = 0;
        *lock(&home.hangs) = true;
        let got = tokio::time::timeout(
            Duration::from_secs(60),
            next_segment(&stores, &data, g, &prefix, (LogIndex(80), LogIndex(80), None)),
        )
        .await
        .expect("must time out in NEXT_SEGMENT_WAIT");
        assert!(got.is_err(), "home_s3 timeout with answering backup_s3 must error, got {got:?}");

        // Case 5: home_s3 recovers -> returns Warm(100).
        *lock(&home.hangs) = false;
        let got = next_segment(&stores, &data, g, &prefix, (LogIndex(80), LogIndex(80), None)).await;
        assert_eq!(got, Ok(Some(LogIndex(100))));
    }

    #[tokio::test]
    async fn warm_rules_come_from_the_leader_status_or_its_floor_object() {
        let (_d, data) = data("rules").await;
        let s = MemStore::new(DcId(1));
        let status = |g, role| GroupStatus { group: GroupId(g), role, ..keeper_status().remove(0) };
        let leader = GroupStatus { warm_floor: Some(LogIndex(30)), keep_warm: vec![LogIndex(20)], ..status(1, Role::Leader) };
        put_small(&s, &data, &floor_key(GroupId(2)), b"all", PutRule::Replace).await.unwrap();
        let rules = warm_rules(&s, &data, &[leader, status(2, Role::Keeper), status(3, Role::Learner)]).await;
        assert_eq!(rules[&GroupId(1)], WarmRule { floor: Floor::Below(LogIndex(30)), keep: BTreeSet::from([LogIndex(20)]) });
        assert_eq!(rules[&GroupId(2)], WarmRule { floor: Floor::All, keep: BTreeSet::new() });
        assert_eq!(rules[&GroupId(3)], WarmRule::default(), "no floor object: the window only");
        // A floor that cannot be read is not known.
        *lock(&s.fail_gets) = 1;
        assert!(read_floor(&s, &data, GroupId(2)).await.unwrap_err().contains("injected"));
        *lock(&s.corrupt_next) = true;
        put_small(&s, &data, &floor_key(GroupId(4)), b"5", PutRule::Replace).await.unwrap();
        assert!(read_floor(&s, &data, GroupId(4)).await.unwrap_err().contains("CRC"));
        assert_eq!(warm_rules(&s, &data, &[status(4, Role::Keeper)]).await[&GroupId(4)], WarmRule::default());
        assert_eq!(tmp_files(&data), 0);
    }

    /// A snapshot file of an empty group state (`since` 0: it holds every
    /// key), as the engine writes them.
    fn empty_snapshot(s: &mut KvState) -> Vec<u8> {
        s.snapshot_begin().unwrap();
        let mut out = Vec::new();
        while let Some(chunk) = s.snapshot_next(1 << 20) {
            out.extend_from_slice(&chunk);
        }
        out
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn snapshots_below_the_newest_trimmed_base_or_whole_file_are_pruned() {
        let (_d, data) = data("prune").await;
        let mut st = KvState::new(GroupId(1), DcId(1), &plinth_core::config::Tune::default());
        let whole = empty_snapshot(&mut st);
        let snap = |i| local_path(GroupId(1), Kind::Snap, LogIndex(i));
        let base = |i| local_path(GroupId(1), Kind::Base, LogIndex(i));
        // Not snapshot files: deltas that are not whole.
        put(&data, &base(2), b"b2");
        put(&data, &snap(3), b"d3");
        put(&data, &snap(5), &whole);
        put(&data, &snap(6), b"d6");
        put(&data, &snap(8), &whole);
        put(&data, &snap(9), b"d9");
        let here = |rel: &str| Path::new(&data).join(rel).exists();
        // Nothing trimmed, or a group with no files: nothing goes.
        assert_eq!(prune_snapshots(&data, GroupId(1), LogIndex(1), None), Ok(vec![]));
        assert_eq!(prune_snapshots(&data, GroupId(1), LogIndex(0), None), Ok(vec![]));
        assert_eq!(prune_snapshots(&data, GroupId(7), LogIndex(20), None), Ok(vec![]));
        // Trimmed past 5: the whole file there starts the chain; deltas
        // newest first, then bases.
        assert_eq!(prune_snapshots(&data, GroupId(1), LogIndex(6), None), Ok(vec![snap(3), base(2)]));
        // Trimmed past 9: the newest whole file at or below (8) starts it.
        assert_eq!(prune_snapshots(&data, GroupId(1), LogIndex(20), None), Ok(vec![snap(6), snap(5)]));
        assert!(here(&snap(8)) && here(&snap(9)));
        assert_eq!(prune_snapshots(&data, GroupId(1), LogIndex(20), None), Ok(vec![]));
        // A base not yet trimmed past starts nothing; once it is, it does.
        put(&data, &base(12), b"b12");
        put(&data, &snap(13), b"d13");
        assert_eq!(prune_snapshots(&data, GroupId(1), LogIndex(12), None), Ok(vec![]));
        assert_eq!(prune_snapshots(&data, GroupId(1), LogIndex(14), None), Ok(vec![snap(9), snap(8)]));
        assert!(here(&base(12)) && here(&snap(13)));
    }

    /// The drain scan reads the newest base and the deltas after it, never
    /// an older file (kvtest units refer to no block file: no key).
    #[tokio::test(flavor = "multi_thread")]
    async fn drain_keys_reads_the_newest_base_and_the_deltas_after_it() {
        let (_d, data) = data("drainkeys").await;
        let g = GroupId(1);
        let f = [FileId { group: g, gen: LogIndex(7), crc: 1, len: 100 }];
        let mut st = KvState::new(g, DcId(1), &plinth_core::config::Tune::default());
        let whole = empty_snapshot(&mut st);
        let scan = || drain_keys::<plinth_kvtest::Kv>(&data, g, (&f, None, 10));
        put(&data, &local_path(g, Kind::Snap, LogIndex(3)), b"older: never read");
        assert_eq!(drain_keys::<plinth_kvtest::Kv>(&data, GroupId(2), (&f, None, 10)), Ok(vec![]), "no file: no key");
        assert!(scan().is_err(), "no base: the chain starts at the first delta");
        put(&data, &local_path(g, Kind::Base, LogIndex(9)), &whole);
        assert_eq!(scan(), Ok(vec![]), "the base alone");
        put(&data, &local_path(g, Kind::Snap, LogIndex(12)), b"cut");
        assert!(scan().is_err(), "a delta after the base is read");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn no_snapshot_file_a_ram_cache_still_reads_is_pruned_or_cleaned_up() {
        let (_d, data) = data("prunefloor").await;
        let mut st = KvState::new(GroupId(1), DcId(1), &plinth_core::config::Tune::default());
        let whole = empty_snapshot(&mut st);
        let snap = |i| local_path(GroupId(1), Kind::Snap, LogIndex(i));
        let base = |i| local_path(GroupId(1), Kind::Base, LogIndex(i));
        put(&data, &snap(3), b"d3");
        put(&data, &snap(4), b"d4");
        put(&data, &snap(5), &whole);
        // The leader's cache still reads 4: only 3 goes.
        assert_eq!(prune_snapshots(&data, GroupId(1), LogIndex(6), Some(LogIndex(4))), Ok(vec![snap(3)]));
        // A base merged at 9: its cleanup keeps what the cache reads (5 and up)...
        put(&data, &base(9), b"b9");
        assert_eq!(cleanup_superseded(&data, GroupId(1), LogIndex(9), Some(LogIndex(5))), Ok(vec![snap(4)]));
        // ...until the leader adopts the base.
        assert_eq!(cleanup_superseded(&data, GroupId(1), LogIndex(9), Some(LogIndex(9))), Ok(vec![snap(5)]));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn snapshots_of_every_group_not_loading_are_pruned() {
        let (_d, data) = data("gcprune").await;
        let mut st = KvState::new(GroupId(1), DcId(1), &plinth_core::config::Tune::default());
        let whole = empty_snapshot(&mut st);
        let old = local_path(GroupId(1), Kind::Snap, LogIndex(3));
        put(&data, &old, b"d3");
        put(&data, &local_path(GroupId(1), Kind::Snap, LogIndex(5)), &whole);
        let status = |loading| GroupStatus { first_index: LogIndex(9), loading, ..keeper_status().remove(0) };
        let nothing = (vec![], vec![]);
        assert_eq!(prune_pass(&data, &[status(true)]), nothing, "a loading engine reads its chain");
        assert!(Path::new(&data).join(&old).exists());
        assert_eq!(prune_pass(&data, &[status(false)]), (vec![old], vec!["prune: removed 1 snapshot files".into()]));
        assert_eq!(prune_pass(&data, &[status(false)]), nothing);
    }

    /// The stores are away: no snapshot is verified, so the leader's log is
    /// not trimmed and its snapshots are whole ones. Only the newest stays,
    /// with what a RAM cache still reads.
    #[tokio::test(flavor = "multi_thread")]
    async fn older_files_go_below_the_leaders_newest_whole_snapshot() {
        let (_d, data) = data("prunewhole").await;
        let mut st = KvState::new(GroupId(1), DcId(1), &plinth_core::config::Tune::default());
        let whole = empty_snapshot(&mut st);
        let path = |kind, i| local_path(GroupId(1), kind, LogIndex(i));
        put(&data, &path(Kind::Base, 2), b"b2");
        for i in [5, 6, 7] {
            put(&data, &path(Kind::Sec, i), b"part");
            put(&data, &path(Kind::Snap, i), &whole);
        }
        // Snapshot 7 may still be one the engine did not finish with.
        let status = |snap_floor| GroupStatus { role: Role::Leader, first_index: LogIndex(1), snap_whole: Some(LogIndex(6)), snap_floor, ..keeper_status().remove(0) };
        let (removed, _) = prune_pass(&data, &[status(Some(LogIndex(5)))]);
        assert_eq!(removed, vec![path(Kind::Sec, 5), path(Kind::Base, 2)], "a RAM cache reads 5");
        assert_eq!(prune_pass(&data, &[status(None)]).0, vec![path(Kind::Snap, 5)]);
        let left = scan_snaps(&Path::new(&data).join("snap/1")).unwrap();
        assert_eq!(left, (vec![], vec![LogIndex(6), LogIndex(7)]));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn keepers_never_fetch_snapshots_below_a_local_whole_file() {
        let (_d, data) = data("keeperwhole").await;
        let s = MemStore::new(DcId(1));
        let mut st = KvState::new(GroupId(1), DcId(1), &plinth_core::config::Tune::default());
        put(&data, &local_path(GroupId(1), Kind::Snap, LogIndex(5)), &empty_snapshot(&mut st));
        let key = |kind, i| object_key(GroupId(1), kind, LogIndex(i));
        s.insert(&key(Kind::Snap, 3), b"s3".to_vec());
        s.insert(&key(Kind::Base, 4), b"b4".to_vec());
        s.insert(&key(Kind::Snap, 6), b"s6".to_vec());
        let mut k = Keeper::new(HOUR);
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(1));
        assert_eq!(k.take_changed(), vec![local_path(GroupId(1), Kind::Snap, LogIndex(6))]);
        assert!(!Path::new(&data).join(local_path(GroupId(1), Kind::Base, LogIndex(4))).exists());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn snapshot_fetches_return_a_base_never_a_lone_delta() {
        let (_d, data) = data("fetchbase").await;
        let s = Arc::new(MemStore::new(DcId(1)));
        let stores = vec![s.clone()];
        let mut st = KvState::new(GroupId(1), DcId(1), &plinth_core::config::Tune::default());
        st.apply(LogIndex(1), 1, LogTime(1), &[], &mut plinth_state::Effects::default());
        let _ = empty_snapshot(&mut st);
        st.apply(LogIndex(3), 1, LogTime(3), &[], &mut plinth_state::Effects::default());
        let delta3 = empty_snapshot(&mut st);
        st.apply(LogIndex(4), 1, LogTime(4), &[], &mut plinth_state::Effects::default());
        st.snapshot_whole();
        let base4 = empty_snapshot(&mut st);
        st.apply(LogIndex(5), 1, LogTime(5), &[], &mut plinth_state::Effects::default());
        let delta5 = empty_snapshot(&mut st);
        let key = |kind, i| object_key(GroupId(1), kind, LogIndex(i));
        // Delta 3 is not a whole state: any chain starting with it is refused.
        s.insert(&key(Kind::Snap, 3), delta3);
        s.insert(&key(Kind::Base, 4), base4.clone());
        s.insert(&key(Kind::Snap, 5), delta5.clone());
        s.insert(&key(Kind::Base, 7), b"exact base".to_vec());
        let read = |rel: &str| std::fs::read(Path::new(&data).join(rel)).unwrap();
        let fetch_at = |request, needed| fetch_base(&stores, &data, request, GroupId(1), LogIndex(needed));
        // A base stored at the first snapshot index at or after `needed` is
        // handed over as it is; the name tells the index.
        assert_eq!(fetch_at(1, 7).await, Ok(("fetch/1".into(), LogIndex(7))));
        assert_eq!(read("fetch/1"), b"exact base");
        assert_eq!(fetch_at(2, 6).await, Ok(("fetch/2".into(), LogIndex(7))), "the log may start below a snapshot index");
        assert_eq!(fetch_at(3, 4).await, Ok(("fetch/3".into(), LogIndex(4))));
        assert_eq!(read("fetch/3"), base4);
        // Else the newest base below, merged with the deltas up to that
        // index (delta 3 is before base 4: not read).
        assert_eq!(fetch_at(4, 5).await, Ok(("fetch/4".into(), LogIndex(5))));
        let mut want = Vec::new();
        plinth_state::snapfile::merge(&mut &base4[..], &mut [&mut &delta5[..] as &mut dyn std::io::Read], &mut want).unwrap();
        assert_eq!(read("fetch/4"), want);
        // A chain that is not whole is refused, never served: what came
        // before delta 3 is deleted, and the next base covers it.
        assert_eq!(fetch_at(5, 2).await, Ok(("fetch/5".into(), LogIndex(4))));
        assert_eq!(read("fetch/5"), base4);
        let mut st2 = KvState::new(GroupId(2), DcId(1), &plinth_core::config::Tune::default());
        st2.apply(LogIndex(1), 1, LogTime(1), &[], &mut plinth_state::Effects::default());
        let _ = empty_snapshot(&mut st2);
        st2.apply(LogIndex(3), 1, LogTime(3), &[], &mut plinth_state::Effects::default());
        s.insert(&object_key(GroupId(2), Kind::Snap, LogIndex(3)), empty_snapshot(&mut st2));
        assert!(matches!(fetch_base(&stores, &data, 8, GroupId(2), LogIndex(2)).await, Err(FetchFailed::Missing(why)) if why.contains("merge")));
        // Nothing at or after `needed` yet: the engine asks again.
        assert!(matches!(fetch_at(6, 8).await, Err(FetchFailed::Missing(why)) if why.starts_with("not yet")));
        assert!(!Path::new(&data).join("fetch/8").exists() && !Path::new(&data).join("fetch/6").exists());
        // Through `fetch`, as the core asks.
        let j = FetchJob { request: 7, keys: vec![], expect: None, base: Some((GroupId(1), LogIndex(5))), side: None };
        assert_eq!(fetch(&stores, &data, &j).await, Ok(("fetch/7".into(), Some(LogIndex(5)))));
        assert_eq!(tmp_files(&data), 0);
    }

    /// A damaged base, or a chain with a damaged file: the next whole base
    /// serves; with none the answer names the object.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_snapshot_fetch_goes_past_a_damaged_one() {
        let (_d, data) = data("pastdamage").await;
        let s = Arc::new(MemStore::new(DcId(1)));
        let stores = vec![s.clone()];
        let mut st = KvState::new(GroupId(1), DcId(1), &plinth_core::config::Tune::default());
        let whole = empty_snapshot(&mut st);
        let key = |kind, i| object_key(GroupId(1), kind, LogIndex(i));
        for (kind, i) in [(Kind::Base, 4), (Kind::Snap, 5), (Kind::Base, 6), (Kind::Base, 8)] {
            s.insert(&key(kind, i), whole.clone());
        }
        s.damage(&key(Kind::Snap, 5));
        s.damage(&key(Kind::Base, 6));
        let fetch_at = |request, needed| fetch_base(&stores, &data, request, GroupId(1), LogIndex(needed));
        assert_eq!(fetch_at(1, 5).await, Ok(("fetch/1".into(), LogIndex(8))));
        assert_eq!(fetch_at(2, 6).await, Ok(("fetch/2".into(), LogIndex(8))));
        s.damage(&key(Kind::Base, 8));
        for (needed, first) in [(5, key(Kind::Snap, 5)), (6, key(Kind::Base, 6)), (7, key(Kind::Base, 8))] {
            let e = fetch_at(3, needed).await.unwrap_err();
            assert!(matches!(&e, FetchFailed::Damaged { key, .. } if *key == first), "{e}");
        }
        // The store does not answer: nothing newer is taken for that.
        s.insert(&key(Kind::Base, 8), whole.clone());
        *lock(&s.fail_gets) = 1;
        assert!(matches!(fetch_at(4, 5).await, Err(FetchFailed::Failed(_))));
        *lock(&s.fail_gets) = 1;
        assert!(matches!(fetch_at(4, 6).await, Err(FetchFailed::Failed(_))));
        assert_eq!(tmp_files(&data), 0);
    }

    /// A fetch reads the chain back to its newest file that holds every key:
    /// a whole delta, or a base. A damaged base is passed: the base before
    /// it and the deltas after that one hold the same.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_snapshot_fetch_reads_back_to_the_newest_whole_file() {
        let (_d, data) = data("newestwhole").await;
        let s = Arc::new(MemStore::new(DcId(1)));
        let stores = vec![s.clone()];
        let mut st = KvState::new(GroupId(1), DcId(1), &plinth_core::config::Tune::default());
        let mut chain = Vec::new();
        for at in 2..=6 {
            st.apply(LogIndex(at), 1, LogTime(at), &[], &mut plinth_state::Effects::default());
            if at == 6 {
                st.snapshot_whole();
            }
            chain.push(empty_snapshot(&mut st));
        }
        let merged = |files: std::ops::RangeInclusive<usize>| {
            let mut files = chain[files].iter().map(Vec::as_slice).collect::<Vec<_>>();
            let (first, deltas) = files.split_first_mut().unwrap();
            let (mut deltas, mut out): (Vec<_>, _) = (deltas.iter_mut().map(|d| d as &mut dyn std::io::Read).collect(), Vec::new());
            plinth_state::snapfile::merge(first, &mut deltas, &mut out).unwrap();
            out
        };
        let key = |kind, i| object_key(GroupId(1), kind, LogIndex(i));
        // Base 2, deltas 3 to 5 with a base at 4, a whole snapshot at 6.
        s.insert(&key(Kind::Base, 2), chain[0].clone());
        s.insert(&key(Kind::Base, 4), merged(0..=2));
        (3..=6).for_each(|i| s.insert(&key(Kind::Snap, i), chain[i as usize - 2].clone()));
        let fetch_at = |needed| fetch_base(&stores, &data, 1, GroupId(1), LogIndex(needed));
        let read = || std::fs::read(Path::new(&data).join("fetch/1")).unwrap();
        assert_eq!(fetch_at(5).await, Ok(("fetch/1".into(), LogIndex(5))));
        assert_eq!(read(), merged(0..=3), "base 4 and delta 5");
        s.damage(&key(Kind::Base, 4));
        assert_eq!(fetch_at(5).await, Ok(("fetch/1".into(), LogIndex(5))));
        assert_eq!(read(), merged(0..=3), "base 2 and deltas 3 to 5");
        s.damage(&key(Kind::Snap, 4));
        let e = fetch_at(5).await.unwrap_err();
        assert!(matches!(&e, FetchFailed::Damaged { key: k, .. } if *k == key(Kind::Base, 4)), "{e}");
        s.insert(&key(Kind::Snap, 4), chain[2].clone());
        // Nothing before it holds every key: the base is what is missing.
        s.delete(&key(Kind::Base, 2)).await.unwrap();
        s.delete(&key(Kind::Snap, 3)).await.unwrap();
        let e = fetch_at(5).await.unwrap_err();
        assert!(matches!(&e, FetchFailed::Damaged { key: k, .. } if *k == key(Kind::Base, 4)), "{e}");
        assert_eq!(fetch_at(6).await, Ok(("fetch/1".into(), LogIndex(6))), "the whole snapshot needs none of them");
        assert_eq!(read(), merged(4..=4));
        assert_eq!(tmp_files(&data), 0);
    }

    #[test]
    fn merge_starts_with_the_groups_first_delta() {
        let dir = std::env::temp_dir().join(format!("plinth-helper-mergefirst-{}", std::process::id()));
        let snap = dir.join("snap/1");
        std::fs::create_dir_all(&snap).unwrap();
        std::fs::create_dir_all(dir.join(crate::files::TMP_DIR)).unwrap();
        let mut st = KvState::new(GroupId(1), DcId(1), &plinth_core::config::Tune::default());
        for i in 1..=3u64 {
            std::fs::write(snap.join(file_name(Kind::Snap, LogIndex(i))), empty_snapshot(&mut st)).unwrap();
        }
        let data = dir.to_str().unwrap();
        assert_eq!(merge_group(data, GroupId(1), NEWEST, 2, 0, false), Ok(Some(LogIndex(3))));
        assert!(plinth_state::snapfile::verify(&mut std::fs::File::open(snap.join(file_name(Kind::Base, LogIndex(3)))).unwrap()).is_ok());
        assert!(!snap.join(sidecar_name(LogIndex(3))).exists(), "no RAM cache: no sidecar");
        assert!(merge_snapshots(&[], &dir.join("x")).is_err(), "no input");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// After a long outage the leader writes snapshot 6 whole while 5 is
    /// still on its way, and holds 6's upload until its side part is
    /// stored. 5 is verified first: the base its merge writes goes to the
    /// stores at once, so it must not hold 6.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_merge_takes_no_snapshot_past_the_verified_one() {
        let (_d, data) = data("mergeupto").await;
        let mut st = KvState::new(GroupId(1), DcId(1), &plinth_core::config::Tune::default());
        put(&data, &local_path(GroupId(1), Kind::Base, LogIndex(4)), &empty_snapshot(&mut st));
        put(&data, &local_path(GroupId(1), Kind::Snap, LogIndex(5)), &empty_snapshot(&mut st));
        st.snapshot_whole();
        put(&data, &local_path(GroupId(1), Kind::Snap, LogIndex(6)), &empty_snapshot(&mut st));
        assert_eq!(merge_group(&data, GroupId(1), LogIndex(4), 1, 0, false), Ok(None), "nothing verified after the base");
        assert_eq!(merge_group(&data, GroupId(1), LogIndex(5), 1, 0, false), Ok(Some(LogIndex(5))));
        assert_eq!(merge_group(&data, GroupId(1), LogIndex(6), 1, 0, false), Ok(Some(LogIndex(6))), "once it is verified");
    }

    #[test]
    fn a_merge_for_a_ram_cache_writes_the_bases_sidecar_and_cleanup_removes_it() {
        let dir = std::env::temp_dir().join(format!("plinth-helper-pidx-{}", std::process::id()));
        let snap = dir.join("snap/1");
        std::fs::create_dir_all(&snap).unwrap();
        std::fs::create_dir_all(dir.join(crate::files::TMP_DIR)).unwrap();
        let mut st = KvState::new(GroupId(1), DcId(1), &plinth_core::config::Tune::default());
        for i in 1..=3u64 {
            std::fs::write(snap.join(file_name(Kind::Snap, LogIndex(i))), empty_snapshot(&mut st)).unwrap();
        }
        let data = dir.to_str().unwrap();
        assert_eq!(merge_group(data, GroupId(1), NEWEST, 2, 0, true), Ok(Some(LogIndex(3))));
        let base = std::fs::read(snap.join(file_name(Kind::Base, LogIndex(3)))).unwrap();
        let sidecar = std::fs::read(snap.join(sidecar_name(LogIndex(3)))).expect("the sidecar is written");
        assert_eq!(plinth_state::cache::decode_sidecar(&sidecar).unwrap(), plinth_state::cache::index_file(&mut base.as_slice()).unwrap());
        assert_eq!(tmp_files(data), 0);
        // A newer base replaces it: the old base goes with its sidecar.
        std::fs::write(snap.join(file_name(Kind::Base, LogIndex(9))), &base).unwrap();
        let removed = cleanup_superseded(data, GroupId(1), LogIndex(9), None).unwrap();
        assert!(removed.contains(&local_path(GroupId(1), Kind::Base, LogIndex(3))));
        assert!(!snap.join(sidecar_name(LogIndex(3))).exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A full disk stops it part way: what it wrote does not stay.
    #[tokio::test]
    async fn a_sidecar_that_cannot_be_written_leaves_no_file() {
        let (_d, data) = data("pidxfail").await;
        let mut st = KvState::new(GroupId(1), DcId(1), &plinth_core::config::Tune::default());
        put(&data, &local_path(GroupId(1), Kind::Base, LogIndex(3)), &empty_snapshot(&mut st));
        let dir = Path::new(&data).join("snap/1");
        // Its name is taken.
        std::fs::create_dir(dir.join(sidecar_name(LogIndex(3)))).unwrap();
        assert!(write_sidecar(&data, &dir, LogIndex(3)).is_err());
        assert_eq!(tmp_files(&data), 0);
    }

    /// Crash point `MergePidx` (the sim's helper merges no local bases):
    /// the helper dies after the merged base is in place and before its
    /// sidecar is (none, or only its temporary file). The leader then
    /// never adopts that base, so its floor keeps the older files; the
    /// restart drops the temporary file, and the next merge writes a newer
    /// base with its sidecar, after which the older files may go.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_crash_between_a_merged_base_and_its_sidecar_heals_at_the_next_merge() {
        let (_d, data) = data("pidxcrash").await;
        let snap = Path::new(&data).join("snap/1");
        let mut st = KvState::new(GroupId(1), DcId(1), &plinth_core::config::Tune::default());
        for i in 1..=3u64 {
            put(&data, &local_path(GroupId(1), Kind::Snap, LogIndex(i)), &empty_snapshot(&mut st));
        }
        assert_eq!(merge_group(&data, GroupId(1), NEWEST, 2, 0, true), Ok(Some(LogIndex(3))));
        // The crash: the sidecar never made it; its temporary file did.
        std::fs::remove_file(snap.join(sidecar_name(LogIndex(3)))).unwrap();
        std::fs::write(tmp_path(&data, "pidx"), b"half a sidecar").unwrap();
        crate::files::reset_tmp(&data).await.unwrap();
        assert_eq!(tmp_files(&data), 0, "the restart drops the temporary file");
        // The leader did not adopt it: its floor is still the first file.
        let floor = Some(LogIndex(1));
        assert_eq!(cleanup_superseded(&data, GroupId(1), LogIndex(3), floor), Ok(vec![]), "the floor keeps every file");
        assert_eq!(prune_snapshots(&data, GroupId(1), LogIndex(4), floor), Ok(vec![]));
        // The next merge writes a newer base with its sidecar.
        for i in 4..=5u64 {
            put(&data, &local_path(GroupId(1), Kind::Snap, LogIndex(i)), &empty_snapshot(&mut st));
        }
        assert_eq!(merge_group(&data, GroupId(1), NEWEST, 2, 0, true), Ok(Some(LogIndex(5))));
        let base = std::fs::read(snap.join(file_name(Kind::Base, LogIndex(5)))).unwrap();
        let sidecar = std::fs::read(snap.join(sidecar_name(LogIndex(5)))).expect("the sidecar is written");
        assert_eq!(plinth_state::cache::decode_sidecar(&sidecar).unwrap(), plinth_state::cache::index_file(&mut base.as_slice()).unwrap());
        // Adopted (the floor is the new base): the older files go.
        let removed = cleanup_superseded(&data, GroupId(1), LogIndex(5), Some(LogIndex(5))).unwrap();
        for (kind, i) in [(Kind::Base, 3), (Kind::Snap, 1), (Kind::Snap, 4)] {
            assert!(removed.contains(&local_path(GroupId(1), kind, LogIndex(i))), "{kind:?} {i}: {removed:?}");
        }
        assert!(snap.join(sidecar_name(LogIndex(5))).exists());
    }

    #[tokio::test]
    async fn local_removes_repeat_and_small_objects_are_written_over() {
        let (_d, data) = data("remove").await;
        put(&data, "runs/1/a", b"x");
        assert_eq!(remove_local(&data, "runs/1/a").await, Ok(true));
        assert_eq!(remove_local(&data, "runs/1/a").await, Ok(false), "already gone: fine");
        std::fs::create_dir_all(Path::new(&data).join("runs/1/dir")).unwrap();
        assert!(remove_local(&data, "runs/1/dir").await.unwrap_err().contains("remove"));
        assert!(remove_local(&data, "../x").await.is_err());
        let s = MemStore::new(DcId(1));
        *lock(&s.fail_puts) = 1;
        assert!(put_small(&s, &data, "n", b"", PutRule::Replace).await.unwrap_err().contains("injected"));
        assert_eq!(get_small(&s, &data, "n").await, Ok(None));
        for bytes in [&b"one"[..], b"other"] {
            put_small(&s, &data, "n", bytes, PutRule::Replace).await.unwrap();
            assert_eq!(get_small(&s, &data, "n").await, Ok(Some(bytes.to_vec())), "written over");
        }
        s.damage("n");
        assert!(matches!(get_small(&s, &data, "n").await, Err(FetchFailed::Damaged { .. })));
        assert_eq!(tmp_files(&data), 0);
    }

    /// The list of a leader whose state refers to `files`, taken at `below`.
    fn kept(below: u64, files: &[&FileId]) -> KeptBlocks {
        KeptBlocks { below: LogIndex(below), files: files.iter().map(|id| **id).collect() }
    }

    /// Group 1's leader status with these dead block files.
    fn leader_with_dead(dead: &[&FileId]) -> GroupStatus {
        let st = keeper_status().remove(0);
        GroupStatus { role: Role::Leader, dead_blocks: Some(dead.iter().map(|id| id.key()).collect()), ..st }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_collector_removes_dead_blocks_and_tells_keepers() {
        let (_d, data) = data("collect").await;
        let a = Arc::new(MemStore::new(DcId(1)));
        let b = Arc::new(MemStore::new(DcId(2)));
        let stores = vec![a.clone(), b.clone()];
        let local = |k: &str| Path::new(&data).join(k);
        let id = |g, gen, bytes: &[u8]| FileId::of(GroupId(g), LogIndex(gen), bytes);
        let (d1, d2, live, foreign) = (id(1, 5, b"d1"), id(1, 6, b"d2"), id(1, 7, b"live"), id(2, 5, b"f"));
        for f in [&d1, &live, &foreign] {
            put(&data, &f.key(), b"x");
        }
        a.insert(&d1.key(), b"d1".to_vec());
        b.insert(&d1.key(), b"d1".to_vec());
        let mut st = leader_with_dead(&[&d1, &d2, &foreign]);
        st.dead_blocks.as_mut().unwrap().push("runs/1/../x.blk".into());
        st.warm_floor = Some(LogIndex(30));
        st.keep_warm = vec![LogIndex(20)];
        let mut c = Collector::default();
        assert_eq!(c.pass(&stores, &data, &[st.clone()]).await, Ok(1), "d2 was never here");
        assert_eq!(c.take_changed(), vec![d1.key()]);
        assert!(!local(&d1.key()).exists() && local(&live.key()).exists());
        assert!(local(&foreign.key()).exists(), "another group's file is not ours to delete");
        let list = format!("{}\n{}\n", d1.key(), d2.key()).into_bytes();
        for s in [&a, &b] {
            assert_eq!(s.get(&dead_list_key(GroupId(1))), Some(list.clone()));
            assert_eq!(s.get(&floor_key(GroupId(1))), Some(b"20".to_vec()), "lowered to keep_warm for keepers");
        }
        // Nothing new: nothing written (a put would fail). Statuses between
        // two dead lists carry none (`None`): what went stays noted, the
        // keepers' list is not rewritten.
        *lock(&a.fail_puts) = 1;
        assert_eq!(c.pass(&stores, &data, &[st.clone()]).await, Ok(0));
        let between = GroupStatus { dead_blocks: None, ..st.clone() };
        for _ in 0..3 {
            assert_eq!(c.pass(&stores, &data, std::slice::from_ref(&between)).await, Ok(0));
        }
        assert_eq!(c.groups[&GroupId(1)].removed.len(), 2);
        assert_eq!(a.get(&dead_list_key(GroupId(1))), Some(list.clone()));
        assert_eq!(c.pass(&stores, &data, &[st.clone()]).await, Ok(0));
        assert_eq!(*lock(&a.fail_puts), 1, "no put");
        // A restart forgets what was done: the removals repeat (nothing is
        // there), the objects are found as they are.
        let mut c = Collector::default();
        assert_eq!(c.pass(&stores, &data, &[st.clone()]).await, Ok(0));
        assert!(c.take_changed().is_empty());
        assert_eq!(*lock(&a.fail_puts), 1, "nothing was written");
        // The state forgets d1 (an hour after it died): the list shrinks once
        // every store has one of the files to keep. A put that fails ends the
        // group's pass at that store, and the next pass retries.
        st.dead_blocks = Some(vec![d2.key()]);
        st.warm_floor = None;
        st.keep_warm = vec![];
        lock(&c.kept).insert(GroupId(1), kept(9, &[&live]));
        assert!(c.pass(&stores, &data, &[st.clone()]).await.unwrap_err().contains("injected"));
        let floors = || [&a, &b].map(|s| s.get(&floor_key(GroupId(1))).unwrap());
        assert_eq!(floors(), [&b"20"[..], b"all"]);
        assert_eq!(c.pass(&stores, &data, &[st.clone()]).await, Ok(0));
        assert_eq!(floors(), [b"all"; 2]);
        let shrunk = Some(format!("{}\n", d2.key()).into_bytes());
        assert_eq!(a.get(&dead_list_key(GroupId(1))), Some(list));
        assert_eq!(c.pass(&stores, &data, &[st.clone()]).await, Ok(0));
        assert_eq!([&a, &b].map(|s| s.get(&dead_list_key(GroupId(1)))), [shrunk.clone(), shrunk]);
        assert!(a.get(&d1.key()).is_some(), "nothing is deleted from S3");
        // Not the leader any more: the group is forgotten.
        st.role = Role::Keeper;
        assert_eq!(c.pass(&stores, &data, &[st]).await, Ok(0));
        assert!(c.groups.is_empty());
        assert_eq!(tmp_files(&data), 0);
    }

    /// Another DC's store that hangs holds back the files it may lack, and
    /// nothing that the home store is to have. The pass ends all the same.
    #[tokio::test(start_paused = true)]
    async fn a_gc_pass_does_not_wait_for_another_dcs_store() {
        let (_d, data) = data("gchangs").await;
        let stores = [1, 2].map(|dc| Arc::new(MemStore::new(DcId(dc))));
        let dead = |group| FileId::of(GroupId(group), LogIndex(5), b"dead");
        let segment = |group| (local_path(GroupId(group), Kind::Warm, LogIndex(3)), object_key(GroupId(group), Kind::Warm, LogIndex(3)));
        let mut statuses = Vec::new();
        for group in [1, 2] {
            put(&data, &dead(group).key(), b"dead");
            put(&data, &segment(group).0, b"w");
            put(&data, &local_path(GroupId(group), Kind::Warm, LogIndex(9)), b"open");
            for s in &stores {
                s.insert(&dead(group).key(), b"dead".to_vec());
                s.insert(&segment(group).1, b"w".to_vec());
            }
            statuses.push(GroupStatus { group: GroupId(group), warm_floor: Some(LogIndex(8)), ..leader_with_dead(&[&dead(group)]) });
        }
        *lock(&stores[1].hangs) = true;
        let mut c = Collector::default();
        let pass = gc_pass(&mut c, &stores, &data, HOUR, &statuses);
        let (removed, lines) = tokio::time::timeout(Duration::from_secs(60), pass).await.expect("a minute is enough");
        assert_eq!(removed, [""; 0]);
        assert!(lines.contains(&"gc: the store of DC 2 does not answer: files that it may lack stay here".into()), "{lines:?}");
        for group in [1, 2] {
            assert_eq!(stores[0].get(&floor_key(GroupId(group))), Some(b"8".to_vec()));
            assert_eq!(stores[0].get(&dead_list_key(GroupId(group))), Some(vec![]));
        }
        *lock(&stores[1].hangs) = false;
        let (removed, lines) = gc_pass(&mut c, &stores, &data, HOUR, &statuses).await;
        let all: BTreeSet<String> = [1, 2].into_iter().flat_map(|group| [dead(group).key(), segment(group).0]).collect();
        assert_eq!((removed.into_iter().collect::<BTreeSet<_>>(), lines.len()), (all, 2));
        assert_eq!(stores[1].get(&floor_key(GroupId(2))), Some(b"8".to_vec()));
    }

    /// The whole chain on a helper with no keeper groups: engine statuses
    /// through the core (a dead list, then a status without one) into a GC
    /// pass, which removes the dead block file and the covered segment,
    /// and writes the floor, and logs what it did.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_leader_status_drives_gc_on_a_helper_without_keepers() {
        use crate::core::{Action, Core, CoreEvent};
        use plinth_core::control::FromEngine;
        let (_d, data) = data("gcchain").await;
        let s = Arc::new(MemStore::new(DcId(1)));
        let stores = vec![s.clone()];
        let local = |k: &str| Path::new(&data).join(k);
        let (dead, live) = (FileId::of(GroupId(1), LogIndex(5), b"dead"), FileId::of(GroupId(1), LogIndex(6), b"live"));
        put(&data, &dead.key(), b"dead");
        put(&data, &live.key(), b"live");
        let seg = |i: u64| local_path(GroupId(1), Kind::Warm, LogIndex(i));
        for i in [3, 8, 9] {
            put(&data, &seg(i), b"w");
            s.insert(&object_key(GroupId(1), Kind::Warm, LogIndex(i)), b"w".to_vec());
        }
        let mut core = Core::new(vec![DcId(1)], 10);
        core.handle(CoreEvent::EngineUp);
        let mut status = |dead_blocks| {
            let st = GroupStatus { role: Role::Leader, warm_floor: Some(LogIndex(8)), dead_blocks, ..keeper_status().remove(0) };
            match core.handle(CoreEvent::Engine(FromEngine::Status(vec![st]))).as_slice() {
                [Action::Statuses(list)] => list.clone(),
                other => panic!("{other:?}"),
            }
        };
        status(Some(vec![dead.key()]));
        // The GC pass reads a status between two lists.
        let list = status(None);
        let mut collector = Collector::default();
        let (removed, lines) = gc_pass(&mut collector, &stores, &data, HOUR, &list).await;
        assert_eq!(removed, vec![dead.key(), seg(3)]);
        assert!(!local(&dead.key()).exists() && !local(&seg(3)).exists());
        assert!(local(&live.key()).exists() && local(&seg(8)).exists() && local(&seg(9)).exists());
        assert_eq!(s.get(&dead_list_key(GroupId(1))), Some(format!("{}\n", dead.key()).into_bytes()));
        assert_eq!(s.get(&floor_key(GroupId(1))), Some(b"8".to_vec()));
        assert_eq!(lines, vec!["gc: group 1 dead names 1, removed 1 blocks, 1 segments, floor 8".to_string()]);
        // The next pass has nothing to do and says so.
        let (removed, lines) = gc_pass(&mut collector, &stores, &data, HOUR, &list).await;
        assert!(removed.is_empty());
        assert_eq!(lines, vec!["gc: group 1 dead names 1, removed 0 blocks, 0 segments, floor 8".to_string()]);
        assert_eq!(tmp_files(&data), 0);
    }

    #[test]
    fn gc_lines_count_per_led_group_and_sum_the_rest() {
        let led = GroupStatus { role: Role::Leader, ..keeper_status().remove(0) };
        let loading = GroupStatus { group: GroupId(3), loading: true, ..led.clone() };
        let removed = [
            FileId::of(GroupId(1), LogIndex(5), b"a").key(),
            local_path(GroupId(1), Kind::Warm, LogIndex(2)),
            local_path(GroupId(1), Kind::Warm, LogIndex(3)),
            FileId::of(GroupId(2), LogIndex(5), b"b").key(),
            local_path(GroupId(2), Kind::Warm, LogIndex(2)),
        ];
        assert_eq!(
            gc_lines(&[led, loading, keeper_status().remove(0)], &removed),
            vec![
                "gc: group 1 dead names none, removed 1 blocks, 2 segments, floor all".to_string(),
                "gc: group 3 dead names none, removed 0 blocks, 0 segments, floor unknown".into(),
                "gc: removed 2 copies of groups not led here".into(),
            ]
        );
        assert_eq!(gc_lines(&keeper_status(), &[]), vec!["gc: no group led here (1 statuses)".to_string()]);
    }

    /// S3 lost dead block files that a key which moved to another group
    /// still needs. The leader and a member store their copy again before it
    /// goes, and keep it while they cannot; a damaged copy is neither stored
    /// nor removed, and holds the others back in nothing.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_dead_block_goes_only_once_s3_holds_it() {
        let id = |gen, bytes: &[u8]| FileId::of(GroupId(1), LogIndex(gen), bytes);
        let (lost, hurt, other) = (id(5, b"lost"), id(6, b"hurt"), id(7, b"other"));
        for leader in [true, false] {
            let (_d, data) = data(if leader { "deadlost" } else { "deadlostkeeper" }).await;
            let local = |f: &FileId| Path::new(&data).join(f.key()).exists();
            for (f, bytes) in [(&lost, &b"lost"[..]), (&hurt, b"hurT"), (&other, b"other")] {
                put(&data, &f.key(), bytes);
            }
            let s = Arc::new(MemStore::new(DcId(1)));
            let list: String = [&lost, &hurt, &other].iter().map(|f| f.key() + "\n").collect();
            s.insert(&dead_list_key(GroupId(1)), list.into_bytes());
            let mut k = Keeper::new(HOUR);
            let mut c = Collector::default().with_keeper(&k);
            // S3 takes nothing at first: all stay.
            *lock(&s.fail_puts) = 2;
            for gone in [false, true] {
                if leader {
                    c.pass(std::slice::from_ref(&s), &data, &[leader_with_dead(&[&lost, &hurt, &other])]).await.unwrap();
                } else {
                    member_pass(&mut k, &mut c, std::slice::from_ref(&s), &data).await.unwrap();
                }
                assert_eq!((local(&lost), local(&hurt), local(&other)), (!gone, true, !gone), "leader {leader}");
            }
            assert_eq!((s.get(&lost.key()), s.get(&hurt.key()), s.get(&other.key())), (Some(b"lost".to_vec()), None, Some(b"other".to_vec())));
            if leader {
                assert_eq!(c.groups[&GroupId(1)].removed, [lost.key(), other.key()].into_iter().collect());
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn keepers_drop_dead_copies_and_never_fetch_dead_or_covered_files() {
        let (_d, data) = data("keeperdead").await;
        let s = Arc::new(MemStore::new(DcId(1)));
        let local = |k: &str| Path::new(&data).join(k);
        let id = |gen, bytes: &[u8]| FileId::of(GroupId(1), LogIndex(gen), bytes);
        let (old, dead, live) = (id(5, b"old"), id(6, b"dead"), id(7, b"live"));
        // `old` was mirrored before it died; `dead` died before it was.
        put(&data, &old.key(), b"old");
        for (f, bytes) in [(&old, &b"old"[..]), (&dead, b"dead"), (&live, b"live")] {
            s.insert(&f.key(), bytes.to_vec());
        }
        s.insert(&kept_blocks_key(GroupId(1)), kept(8, &[&live]).encode());
        s.insert(&dead_list_key(GroupId(1)), format!("{}\n{}\n", old.key(), dead.key()).into_bytes());
        // Segment 3 is covered by blocks: not fetched; segment 8 (the floor's) is.
        let (w3, w8) = (local_path(GroupId(1), Kind::Warm, LogIndex(3)), local_path(GroupId(1), Kind::Warm, LogIndex(8)));
        s.insert(&object_key(GroupId(1), Kind::Warm, LogIndex(3)), sealed(b"w3"));
        s.insert(&object_key(GroupId(1), Kind::Warm, LogIndex(8)), sealed(b"w8"));
        s.insert(&floor_key(GroupId(1)), b"8".to_vec());
        let mut k = Keeper::new(HOUR);
        let mut c = Collector::default().with_keeper(&k);
        assert_eq!(member_pass(&mut k, &mut c, std::slice::from_ref(&s), &data).await, Ok(2));
        assert_eq!((k.take_changed(), c.take_changed()), (vec![w8.clone(), live.key()], vec![old.key()]));
        assert!(!local(&old.key()).exists() && !local(&dead.key()).exists() && local(&live.key()).exists());
        assert!(!local(&w3).exists() && local(&w8).exists());
        // An unchanged list is not read again: a copy that came back (a key
        // that moved to another group needs it) goes when the list next changes.
        put(&data, &old.key(), b"old");
        assert_eq!(member_pass(&mut k, &mut c, std::slice::from_ref(&s), &data).await, Ok(0));
        assert!(local(&old.key()).exists());
        s.insert(&dead_list_key(GroupId(1)), format!("{}\n", old.key()).into_bytes());
        assert_eq!(member_pass(&mut k, &mut c, std::slice::from_ref(&s), &data).await, Ok(0));
        assert_eq!(c.take_changed(), vec![old.key()]);
        assert!(!local(&old.key()).exists());
        // An unchanged floor is not read again (no GET to fail).
        *lock(&s.fail_gets) = 1;
        assert_eq!(k.sync(&*s, &data, &keeper_status()).await, Ok(0));
        assert_eq!(std::mem::take(&mut *lock(&s.fail_gets)), 1);
        // `all` never stops a download: it may be stale, and the cursor
        // would pass the segment for good.
        let w9 = local_path(GroupId(1), Kind::Warm, LogIndex(9));
        s.insert(&floor_key(GroupId(1)), b"all".to_vec());
        s.insert(&object_key(GroupId(1), Kind::Warm, LogIndex(9)), sealed(b"w9"));
        assert_eq!(k.sync(&*s, &data, &keeper_status()).await, Ok(1));
        assert_eq!(k.take_changed(), vec![w9]);
        // A restarted keeper forgets the list it applied: it reads it again
        // (nothing left to remove) and still fetches no dead file.
        let mut k = Keeper::new(HOUR);
        assert_eq!(k.sync(&*s, &data, &keeper_status()).await, Ok(0));
        assert!(k.take_changed().is_empty());
        let mut k = Keeper::new(HOUR);
        std::fs::remove_file(local(&live.key())).unwrap();
        assert_eq!(k.sync(&*s, &data, &keeper_status()).await, Ok(1), "a back-fill skips dead files");
        assert_eq!(k.take_changed(), vec![live.key()]);
        assert!(!local(&old.key()).exists() && !local(&dead.key()).exists());
        // The block listing ends before the GC objects.
        let blocks = list_until(&*s, "runs/1/", None, Some("runs/1/:")).await.unwrap();
        assert_eq!(blocks, vec![old.key(), dead.key(), live.key()]);
        assert_eq!(tmp_files(&data), 0);
    }

    /// A member that was away while files died finds the dead list without
    /// them: it drops what its leader's list does not keep.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_keeper_drops_files_that_died_while_it_was_away() {
        let (_d, data) = data("keeperaway").await;
        let s = Arc::new(MemStore::new(DcId(1)));
        let held = |id: &FileId| Path::new(&data).join(id.key()).exists();
        let files: Vec<FileId> = (1..=6).map(|gen| FileId::of(GroupId(1), LogIndex(gen), b"block")).collect();
        let [dead @ .., live, young] = files.as_slice() else { panic!() };
        for id in &files {
            put(&data, &id.key(), b"block");
            s.insert(&id.key(), b"block".to_vec());
        }
        s.insert(&dead_list_key(GroupId(1)), Vec::new());
        s.insert(&kept_blocks_key(GroupId(1)), kept(young.gen.0, &[live]).encode());
        // One is damaged here and S3 lost it: kept, and the others still go.
        put(&data, &dead[1].key(), b"bl?ck");
        s.delete(&dead[1].key()).await.unwrap();
        let mut k = Keeper::new(HOUR);
        let mut c = Collector::default().with_keeper(&k);
        assert_eq!(member_pass(&mut k, &mut c, std::slice::from_ref(&s), &data).await, Ok(0));
        let left: Vec<&FileId> = files.iter().filter(|id| held(id)).collect();
        assert_eq!(left, vec![&dead[1], live, young], "the last one may be newer than the list");
        assert_eq!(c.take_changed().len(), dead.len() - 1);
        // One that dies while S3 cannot be reached goes with the next look,
        // which a damaged list only puts off.
        let soon = |k: &mut Keeper| k.looks.get_mut(&GroupId(1)).unwrap().due = Instant::now();
        s.insert(&kept_blocks_key(GroupId(1)), kept(young.gen.0 + 1, &[young]).encode());
        assert_eq!(member_pass(&mut k, &mut c, std::slice::from_ref(&s), &data).await, Ok(0));
        assert!(held(live), "looked at once an hour");
        s.damage(&kept_blocks_key(GroupId(1)));
        soon(&mut k);
        assert_eq!(member_pass(&mut k, &mut c, std::slice::from_ref(&s), &data).await, Ok(0));
        assert!(held(live) && held(young));
        s.insert(&kept_blocks_key(GroupId(1)), kept(young.gen.0 + 1, &[young]).encode());
        soon(&mut k);
        assert_eq!(member_pass(&mut k, &mut c, std::slice::from_ref(&s), &data).await, Ok(0));
        assert!(!held(live) && held(young));
    }

    /// One pass of each of a member's loops: how many files it fetched. What
    /// its group does not keep goes with the second.
    async fn member_pass(k: &mut Keeper, c: &mut Collector, stores: &[Arc<MemStore>], data: &str) -> Result<usize, String> {
        let fetched = k.sync(stores[0].as_ref(), data, &keeper_status()).await;
        c.pass(stores, data, &keeper_status()).await.and(fetched)
    }

    /// A store that lacks a file nobody keeps gets it from the member before
    /// its copy goes: it may be the last but the home store's.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_member_keeps_a_dead_file_until_every_store_has_it() {
        let (_d, data) = data("keepereverywhere").await;
        let stores = [1, 2].map(|dc| Arc::new(MemStore::new(DcId(dc))));
        let [dead] = stored_blocks(&stores[0], [5]);
        put(&data, &dead.key(), b"block");
        stores[0].insert(&kept_blocks_key(GroupId(1)), kept(9, &[]).encode());
        *lock(&stores[1].fail_puts) = 1;
        let mut k = Keeper::new(HOUR);
        let mut c = Collector::default().with_keeper(&k);
        assert_eq!(member_pass(&mut k, &mut c, &stores, &data).await, Ok(0));
        assert_eq!((local_gens(&data), stores[1].get(&dead.key())), (vec![5], None));
        k.looks.get_mut(&GroupId(1)).unwrap().due = Instant::now();
        assert_eq!(member_pass(&mut k, &mut c, &stores, &data).await, Ok(0));
        assert_eq!((local_gens(&data), stores[1].get(&dead.key())), (vec![], Some(b"block".to_vec())));
        assert_eq!(c.take_changed(), [dead.key()]);
    }

    /// The leader never had a file that died: it asks no store for it, and
    /// lists it as dead. A member with a copy keeps it until every store has
    /// one, whatever the leader knew, also when the list does not change.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_dead_file_the_leader_never_had_stays_until_every_store_has_it() {
        let (_l, leader) = data("neverhadleader").await;
        let (_d, member) = data("neverhadmember").await;
        let stores = [1, 2].map(|dc| Arc::new(MemStore::new(DcId(dc))));
        let [dead] = stored_blocks(&stores[0], [5]);
        put(&member, &dead.key(), b"block");
        assert_eq!(Collector::default().pass(&stores, &leader, &[leader_with_dead(&[&dead])]).await, Ok(0));
        *lock(&stores[1].fail_puts) = 1;
        let mut k = Keeper::new(HOUR);
        let mut c = Collector::default().with_keeper(&k);
        assert_eq!(member_pass(&mut k, &mut c, &stores, &member).await, Ok(0));
        assert_eq!((local_gens(&member), stores[1].get(&dead.key())), (vec![5], None));
        assert_eq!(member_pass(&mut k, &mut c, &stores, &member).await, Ok(0));
        assert_eq!((local_gens(&member), stores[1].get(&dead.key())), (vec![], Some(b"block".to_vec())));
        assert_eq!(c.take_changed(), [dead.key()]);
    }

    /// The gens of the block files of group 1 in `data`, sorted.
    fn local_gens(data: &str) -> Vec<u64> {
        let mut gens: Vec<u64> = local_blocks(data, GroupId(1)).unwrap().iter().map(|id| id.gen.0).collect();
        gens.sort_unstable();
        gens
    }

    /// Block files of group 1 with these gens in `s`.
    fn stored_blocks<const N: usize>(s: &MemStore, gens: [u64; N]) -> [FileId; N] {
        gens.map(|gen| {
            let id = FileId::of(GroupId(1), LogIndex(gen), b"block");
            s.insert(&id.key(), b"block".to_vec());
            id
        })
    }

    /// S3 fails in the middle of a new member's first pass: the next one goes
    /// on with the files that are kept, and fetches none that died.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_keeper_whose_pass_was_cut_short_fetches_no_dead_file() {
        let (_d, data) = data("keepercut").await;
        let s = MemStore::new(DcId(1));
        let files = stored_blocks(&s, [1, 2, 3, 4, 5, 6, 7, 8]);
        s.insert(&kept_blocks_key(GroupId(1)), kept(7, &[&files[0], &files[2], &files[5]]).encode());
        *lock(&s.fail_get_of) = Some(files[2].key());
        let mut k = Keeper::new(HOUR);
        assert!(k.sync(&s, &data, &keeper_status()).await.unwrap_err().contains("injected"));
        assert_eq!(local_gens(&data), [1]);
        let second = k.sync(&s, &data, &keeper_status()).await;
        assert_eq!((second, local_gens(&data)), (Ok(4), vec![1, 3, 6, 7, 8]));
    }

    /// Every member, the leader too, fetches what the list names and it has
    /// not, whatever the listing went past: a file that came to S3 late, one
    /// that was damaged there, one in use again. Not one that died since the
    /// list was written. One that S3 lost is asked from the members.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_member_fetches_the_kept_files_it_has_not() {
        for role in [Role::Learner, Role::Leader] {
            let (_d, data) = data(&format!("keptfetch{role:?}")).await;
            let s = MemStore::new(DcId(1));
            let g = GroupId(1);
            let statuses = [GroupStatus { role, ..keeper_status().remove(0) }];
            let look = |files: &[&FileId]| s.insert(&kept_blocks_key(g), kept(30, files).encode());
            let [hurt, there] = stored_blocks(&s, [10, 20]);
            s.damage(&hurt.key());
            look(&[&hurt, &there]);
            let mut k = Keeper::new(HOUR);
            assert_eq!(k.sync(&s, &data, &statuses).await, Ok(1));
            assert_eq!(k.take_gaps(), BTreeSet::from([Gap { group: g, damaged: Some(hurt.key()) }]));
            let [late, dead, mended] = stored_blocks(&s, [5, 6, 10]);
            let lost = FileId::of(g, LogIndex(7), b"lost");
            s.insert(&dead_list_key(g), format!("{}\n", dead.key()).into_bytes());
            look(&[&late, &dead, &lost, &mended, &there]);
            assert_eq!(k.sync(&s, &data, &statuses).await, Ok(0), "looked at once an hour");
            k.looks.get_mut(&g).unwrap().due = Instant::now();
            assert_eq!(k.sync(&s, &data, &statuses).await, Ok(2));
            assert_eq!(local_gens(&data), [5, 10, 20]);
            assert_eq!(k.take_gaps(), BTreeSet::from([Gap::lost(g)]));
            assert_eq!(k.sync(&s, &data, &statuses).await, Ok(0));
            assert_eq!(k.take_gaps(), BTreeSet::new(), "asked once a look");
        }
    }

    /// A dead file stays on the dead list until every store has a list of the
    /// files to keep without it, however long ago the state forgot it: no
    /// member fetches it again. Nor does it after a start of the leader's
    /// helper. One in use again is fetched with the next list.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_dead_file_stays_listed_until_no_store_says_to_keep_it() {
        for starts_anew in [false, true] {
            let (_l, leader) = data(&format!("listeddead{starts_anew}")).await;
            let (_d, member) = data(&format!("listeddeadmember{starts_anew}")).await;
            let (s, lists, g) = (Arc::new(MemStore::new(DcId(1))), KeptLists::default(), GroupId(1));
            let [dead, live] = stored_blocks(&s, [5, 6]);
            let (mut c, mut k) = (Collector::new(lists.clone()), Keeper::new(HOUR));
            let mut mc = Collector::default().with_keeper(&k);
            // A pass of the leader's helper, then a look of the member.
            let mut pass = async |c: &mut Collector, died: &[&FileId], list: Option<KeptBlocks>| {
                lock(&lists).extend(list.map(|list| (g, list)));
                let passed = c.pass(std::slice::from_ref(&s), &leader, &[leader_with_dead(died)]).await;
                if let Some(look) = k.looks.get_mut(&g) {
                    look.due = Instant::now();
                }
                (passed.is_ok(), member_pass(&mut k, &mut mc, std::slice::from_ref(&s), &member).await, local_gens(&member))
            };
            let both = || Some(kept(7, &[&dead, &live]));
            assert_eq!(pass(&mut c, &[], both()).await, (true, Ok(2), vec![5, 6]));
            assert_eq!(pass(&mut c, &[&dead], None).await, (true, Ok(0), vec![6]));
            if starts_anew {
                c = Collector::new(lists.clone());
            }
            // The state forgets it, and the next list fails to be written.
            assert_eq!(pass(&mut c, &[], None).await, (true, Ok(0), vec![6]));
            *lock(&s.fail_puts) = 1;
            assert_eq!(pass(&mut c, &[], Some(kept(7, &[&live]))).await, (false, Ok(0), vec![6]));
            for _ in 0..2 {
                assert_eq!(pass(&mut c, &[], None).await, (true, Ok(0), vec![6]));
            }
            assert_eq!(s.get(&kept_blocks_key(g)), Some(kept(7, &[&live]).encode()), "written by the next pass");
            assert_eq!(s.get(&dead_list_key(g)), Some(vec![]));
            assert_eq!(pass(&mut c, &[&dead], None).await, (true, Ok(0), vec![6]));
            assert_eq!(pass(&mut c, &[], both()).await, (true, Ok(1), vec![5, 6]));
        }
    }

    /// A list that cannot be read says nothing: a member that never read one
    /// waits for the next, as it cannot tell the dead files from the others.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_new_member_waits_for_a_list_it_can_read() {
        let (_d, data) = data("keptdamaged").await;
        let s = MemStore::new(DcId(1));
        let files = stored_blocks(&s, [1, 2]);
        let list = kept(3, &[&files[1]]).encode();
        s.insert(&kept_blocks_key(GroupId(1)), list.clone());
        s.damage(&kept_blocks_key(GroupId(1)));
        let mut k = Keeper::new(HOUR);
        assert!(k.sync(&s, &data, &keeper_status()).await.unwrap_err().contains("damaged"));
        s.insert(&kept_blocks_key(GroupId(1)), list);
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(1));
        assert_eq!(local_gens(&data), [2]);
    }

    /// The file of a job that never applied leaves the members that mirrored
    /// it too. A later job may write a file of the same name: it is kept.
    #[tokio::test(flavor = "multi_thread")]
    async fn keepers_drop_the_file_of_a_job_that_never_applied() {
        let (_l, leader) = data("keeperorphanleader").await;
        let (_d, data) = data("keeperorphan").await;
        let s = Arc::new(MemStore::new(DcId(1)));
        let stores = [s.clone()];
        let id = FileId::of(GroupId(1), LogIndex(5), b"block");
        let held = || Path::new(&data).join(id.key()).exists();
        // A member that starts: a pass of each of its loops.
        let member = async || {
            let mut k = Keeper::new(HOUR);
            let mut c = Collector::default().with_keeper(&k);
            member_pass(&mut k, &mut c, &stores, &data).await
        };
        store_block(&stores, &leader, &id, b"block", B, &SLOTS).await.unwrap();
        assert_eq!(member().await, Ok(1));
        assert_eq!(remove_local(&leader, &id.key()).await, Ok(true));
        s.insert(&kept_blocks_key(GroupId(1)), kept(6, &[]).encode());
        assert_eq!(member().await, Ok(0));
        assert!(!held());
        store_block(&stores, &leader, &id, b"block", B, &SLOTS).await.unwrap();
        s.insert(&kept_blocks_key(GroupId(1)), kept(6, &[&id]).encode());
        assert_eq!(member().await, Ok(1));
        assert!(held());
    }

    /// What the members read of a group stays readable, also if it takes no
    /// writes: a store that lost or damaged it gets it again with the next
    /// list of files to keep.
    #[tokio::test(flavor = "multi_thread")]
    async fn what_keepers_read_is_written_again_with_every_list() {
        let (_d, data) = data("rewritten").await;
        let (stores, lists) = ([Arc::new(MemStore::new(DcId(1)))], KeptLists::default());
        let s = &stores[0];
        let [dead, live] = stored_blocks(s, [5, 6]);
        let statuses = [GroupStatus { warm_floor: Some(LogIndex(20)), ..leader_with_dead(&[&dead]) }];
        let mut c = Collector::new(lists.clone());
        let mut pass = async |list: Option<KeptBlocks>| {
            lock(&lists).extend(list.map(|list| (GroupId(1), list)));
            assert_eq!(c.pass(&stores, &data, &statuses).await, Ok(0));
        };
        let keys = [kept_blocks_key, dead_list_key, floor_key].map(|key| key(GroupId(1)));
        let list = || Some(kept(9, &[&live]));
        pass(list()).await;
        let written = keys.clone().map(|key| s.get(&key).unwrap());
        for hurt in [MemStore::damage, MemStore::remove] {
            keys.iter().for_each(|key| hurt(s, key));
            pass(None).await;
            pass(list()).await;
            for (key, bytes) in keys.iter().zip(&written) {
                assert_eq!(get_small(&**s, &data, key).await, Ok(Some(bytes.clone())), "{key}");
            }
        }
    }

    /// S3 is away for longer than the state lists a dead file. Afterwards it
    /// is on no list, and its leader and the members still drop it: the
    /// engine tells which files they keep. So does the file of a job that
    /// ended while its outcome was not known, but not that of a later one.
    #[tokio::test(flavor = "multi_thread")]
    async fn files_that_died_while_s3_was_away_go_once_it_is_back() {
        use crate::core::{Action, Core, CoreEvent};
        use plinth_core::control::FromEngine;
        let (_l, leader) = data("awayleader").await;
        let (_d, data) = data("awaykeeper").await;
        let g = GroupId(1);
        let id = |gen, bytes: &[u8]| FileId::of(g, LogIndex(gen), bytes);
        let (dead, live, lost, young) = (id(3, b"dead"), id(4, b"live"), id(5, b"lost"), id(9, b"young"));
        let s = Arc::new(MemStore::new(DcId(1)));
        for (f, bytes) in [(&dead, &b"dead"[..]), (&live, b"live"), (&lost, b"lost"), (&young, b"young")] {
            put(&leader, &f.key(), bytes);
            put(&data, &f.key(), bytes);
            s.insert(&f.key(), bytes.to_vec());
        }
        let left = |dir: &str| {
            let mut gens: Vec<u64> = local_blocks(dir, g).unwrap().iter().map(|id| id.gen.0).collect();
            gens.sort_unstable();
            gens
        };
        let stores = [s.clone()];
        let lists = KeptLists::default();
        let (mut core, mut c, mut k) = (Core::new(vec![DcId(1)], 10), Collector::new(lists.clone()), Keeper::new(HOUR));
        core.handle(CoreEvent::EngineUp);
        // S3 is away while the state lists the dead file.
        s.delete(&dead.key()).await.unwrap();
        *lock(&s.fail_puts) = 1;
        assert_eq!(c.pass(&stores, &leader, &[leader_with_dead(&[&dead])]).await, Ok(0));
        // It is back; the state has forgotten the file.
        let mut tell = |after: Option<&FileId>, files: &[&FileId], more| {
            let files = files.iter().map(|id| **id).collect();
            for a in core.handle(CoreEvent::Engine(FromEngine::KeptBlocks { group: g, below: young.gen, after: after.copied(), files, more })) {
                let Action::KeptBlocks(group, kept) = a else { panic!("{a:?}") };
                lock(&lists).insert(group, kept);
            }
        };
        let forgotten = || [leader_with_dead(&[])];
        tell(None, &[&live], true);
        assert_eq!(c.pass(&stores, &leader, &forgotten()).await, Ok(0), "its second part follows");
        tell(Some(&live), &[], false);
        assert_eq!(c.pass(&stores, &leader, &forgotten()).await, Ok(2));
        let mut changed = c.take_changed();
        changed.sort();
        assert_eq!(changed, [dead.key(), lost.key()]);
        assert_eq!(left(&leader), [4, 9]);
        assert_eq!(s.get(&dead.key()), Some(b"dead".to_vec()), "stored again before it went");
        let mut member = Collector::default().with_keeper(&k);
        assert_eq!(member_pass(&mut k, &mut member, &stores, &data).await, Ok(0));
        assert_eq!(left(&data), [4, 9]);
        assert_eq!((tmp_files(&leader), tmp_files(&data)), (0, 0));
    }

    #[test]
    fn a_list_of_kept_blocks_reads_back_and_nothing_else_does() {
        let id = |g, gen| FileId::of(GroupId(g), LogIndex(gen), b"block");
        for list in [kept(0, &[]), kept(9, &[&id(1, 2), &id(1, 7)])] {
            assert_eq!(KeptBlocks::decode(GroupId(1), &list.encode()), Some(list));
        }
        for bad in ["", "x\n", "9\nruns/1/x.blk\n"] {
            assert_eq!(KeptBlocks::decode(GroupId(1), bad.as_bytes()), None, "{bad:?}");
        }
        for bad in [kept(9, &[&id(2, 2)]), kept(9, &[&id(1, 7), &id(1, 2)])] {
            assert_eq!(KeptBlocks::decode(GroupId(1), &bad.encode()), None, "{bad:?}");
        }
        assert_eq!(KeptBlocks::decode(GroupId(1), &[0xff]), None);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn keeper_replaces_a_partial_segment_and_keeps_closed_ones() {
        let (_d, data) = data("keeper-partial-warm").await;
        let full = sealed(b"slices 10..19");
        put(&data, "warm/1/00000000000000000010.seg", &full[..6]);
        put(&data, "warm/1/00000000000000000020.seg", &sealed(b"local 20"));
        let s = MemStore::new(DcId(1));
        s.insert(&object_key(GroupId(1), Kind::Warm, LogIndex(10)), full.clone());
        // A closed local copy is never replaced (by anything).
        s.insert(&object_key(GroupId(1), Kind::Warm, LogIndex(20)), sealed(b"other 20"));
        // An S3 object without a trailer is never kept.
        s.insert(&object_key(GroupId(1), Kind::Warm, LogIndex(30)), b"no trailer".to_vec());
        let mut k = Keeper::new(HOUR);
        assert_eq!(k.sync(&s, &data, &keeper_status()).await, Ok(1));
        // Only the replaced file is told; the kept and the refused ones are not.
        assert_eq!(k.take_changed(), vec!["warm/1/00000000000000000010.seg".to_string()]);
        let read = |i: u64| std::fs::read(Path::new(&data).join(format!("warm/1/{i:020}.seg"))).ok();
        assert_eq!(read(10), Some(full));
        assert_eq!(read(20), Some(sealed(b"local 20")));
        assert_eq!(read(30), None);
    }

    #[test]
    fn backoff_grows_and_caps() {
        let b = Backoff { min: Duration::from_millis(10), max: Duration::from_millis(100) };
        assert_eq!(b.delay(0), Duration::from_millis(10));
        assert_eq!(b.delay(2), Duration::from_millis(40));
        assert_eq!(b.delay(40), Duration::from_millis(100));
    }

    /// A local directory that cannot be listed must fail the keeper pass rather
    /// than count as empty and trigger S3 downloads for every file.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_keeper_whose_directory_cannot_be_listed_downloads_nothing() {
        let g = GroupId(1);
        let keeper = keeper_status().remove(0);
        // Kept list present: unreadable `runs/<group>` in `split_blocks` / `Keeper::look`.
        let (_d1, data1) = data("keeper-unread-kept").await;
        let s1 = MemStore::new(DcId(1));
        let [blk1] = stored_blocks(&s1, [5]);
        s1.insert(&kept_blocks_key(g), kept(9, &[&blk1]).encode());
        put(&data1, "runs/1", b"not a directory");
        *lock(&s1.fail_get_of) = Some(blk1.key());
        let mut k1 = Keeper::new(HOUR);
        let e1 = k1.sync_history(&s1, &data1, &keeper).await.unwrap_err();
        assert!(e1.contains("runs/1"), "kept look: {e1}");
        assert_eq!(*lock(&s1.fail_get_of), Some(blk1.key()), "kept look must not download block");

        // No kept list yet: unreadable `runs/<group>` in `newest_block` / `Keeper::mirror_blocks`.
        let (_d2, data2) = data("keeper-unread-blocks").await;
        let s2 = MemStore::new(DcId(1));
        let [blk2] = stored_blocks(&s2, [5]);
        put(&data2, "runs/1", b"not a directory");
        *lock(&s2.fail_get_of) = Some(blk2.key());
        let mut k2 = Keeper::new(HOUR);
        let e2 = k2.sync_history(&s2, &data2, &keeper).await.unwrap_err();
        assert!(e2.contains("runs/1"), "mirror blocks: {e2}");
        assert_eq!(*lock(&s2.fail_get_of), Some(blk2.key()), "mirror blocks must not download block");

        // Unreadable `warm/<group>` in `warm_start` / `Keeper::sync_history`.
        let (_d3, data3) = data("keeper-unread-warm").await;
        let s3 = MemStore::new(DcId(1));
        let seg = object_key(g, Kind::Warm, LogIndex(1));
        s3.insert(&seg, sealed(b"w1"));
        put(&data3, "warm/1", b"not a directory");
        *lock(&s3.fail_get_of) = Some(seg.clone());
        let mut k3 = Keeper::new(HOUR);
        let e3 = k3.sync_history(&s3, &data3, &keeper).await.unwrap_err();
        assert!(e3.contains("warm/1"), "warm start: {e3}");
        assert_eq!(*lock(&s3.fail_get_of), Some(seg), "warm start must not download segment");
    }

    /// A keeper that led or applied its own segments drops its old warm cursor
    /// so stepping back down does not re-download archived warm history.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_keeper_that_led_or_applied_does_not_redownload_archived_warm_segments() {
        let g = GroupId(1);
        let seg = |i: u64| sealed(format!("w{i}").as_bytes());
        let cases = [
            ("leader", GroupStatus { role: Role::Leader, ..keeper_status().remove(0) }),
            ("applies", GroupStatus { applies: true, ..keeper_status().remove(0) }),
        ];
        for (name, own) in cases {
            let (_d, data) = data(&format!("stepdown-{name}")).await;
            let s = MemStore::new(DcId(1));
            for i in 1..=5 {
                s.insert(&object_key(g, Kind::Warm, LogIndex(i)), seg(i));
            }
            s.insert(&floor_key(g), b"all".to_vec());
            let keeper = keeper_status().remove(0);
            let mut k = Keeper::new(HOUR);
            assert_eq!(k.sync_history(&s, &data, &keeper).await, Ok(5), "{name}");
            for i in 6..=20 {
                s.insert(&object_key(g, Kind::Warm, LogIndex(i)), seg(i));
            }
            for i in 1..=5 {
                std::fs::remove_file(Path::new(&data).join(local_path(g, Kind::Warm, LogIndex(i)))).unwrap();
            }
            put(&data, &local_path(g, Kind::Warm, LogIndex(20)), &seg(20));
            assert_eq!(k.sync_history(&s, &data, &own).await, Ok(0), "{name}");
            assert_eq!(k.sync_history(&s, &data, &keeper).await, Ok(0), "{name}: archived segments re-downloaded");
            assert_eq!(local_warm(&data, g), BTreeSet::from([LogIndex(20)]), "{name}");
            s.insert(&object_key(g, Kind::Warm, LogIndex(21)), seg(21));
            assert_eq!(k.sync_history(&s, &data, &keeper).await, Ok(1), "{name}: new segment still mirrored");
            assert_eq!(local_warm(&data, g), BTreeSet::from([LogIndex(20), LogIndex(21)]), "{name}");
        }
    }

    /// Neither a snapshot nor a base goes to a store that lacks its side part:
    /// not when the local part is damaged, and not when it vanished before its
    /// sweep. A store that already holds the part still gets both.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_sweep_never_uploads_a_snapshot_or_base_without_its_side_part() {
        let (_d, data) = data("sweep-side-guard").await;
        let g = GroupId(1);
        let now = LogTime(unix_ms().unwrap());
        let snap = snapshot_at(8, now);
        put(&data, &local_path(g, Kind::Snap, LogIndex(8)), &snap);
        put(&data, &local_path(g, Kind::Base, LogIndex(8)), &snap);
        // Damaged local side part: neither snap nor base goes to store 0.
        put(&data, &local_path(g, Kind::Sec, LogIndex(8)), b"damaged side part");
        let stores = [Arc::new(MemStore::new(DcId(1))), Arc::new(MemStore::new(DcId(2)))];
        let stored_sec = crate::files::side_key(g, LogIndex(8), now);
        stores[1].insert(&stored_sec, b"good part".to_vec());
        let files = [Kind::Sec, Kind::Snap, Kind::Base].map(|k| (g, k, LogIndex(8)));
        sweep_files::<plinth_kvtest::Kv, _>(&stores, &data, &files, &BTreeMap::new(), B, &SLOTS).await;
        assert_eq!(stores[0].keys(), Vec::<String>::new(), "damaged part: neither snap nor base goes without it");
        // Side part listed in `files` vanished before `sweep_one` read it.
        std::fs::remove_file(Path::new(&data).join(local_path(g, Kind::Sec, LogIndex(8)))).unwrap();
        let empty = [Arc::new(MemStore::new(DcId(1)))];
        sweep_files::<plinth_kvtest::Kv, _>(&empty, &data, &files, &BTreeMap::new(), B, &SLOTS).await;
        assert_eq!(empty[0].keys(), Vec::<String>::new(), "gone part: neither snap nor base goes without it");
        // Store 1 already had the part, so both snap and base went there.
        let mut got = stores[1].keys();
        got.sort();
        let mut want = vec![object_key(g, Kind::Base, LogIndex(8)), stored_sec, object_key(g, Kind::Snap, LogIndex(8))];
        want.sort();
        assert_eq!(got, want);
    }

    /// A keeper starting without a warm cursor (or whose floor jumped ahead)
    /// anchors its S3 warm listing at `Floor::Below(f)` instead of listing from
    /// index 0, and `fetch_missing` checks `have(index)` before `metadata`.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_keeper_anchors_warm_listing_at_floor_and_skips_stat_when_have() {
        let (_d1, dir1) = data("warm-floor-anchor").await;
        let s = MemStore::new(DcId(1));
        let g = GroupId(1);
        let seg = |i: u64| sealed(format!("w{i}").as_bytes());
        // More than two S3 list pages (`LIST_PAGE = 1000`) below the floor.
        for i in 1..=2_500u64 {
            s.insert(&object_key(g, Kind::Warm, LogIndex(i)), seg(i));
        }
        s.insert(&floor_key(g), b"2500".to_vec());
        let keeper = keeper_status().remove(0);
        let mut k = Keeper::new(HOUR);
        assert_eq!(k.sync_history(&s, &dir1, &keeper).await, Ok(1));
        assert_eq!(local_warm(&dir1, g), BTreeSet::from([LogIndex(2_500)]));
        // 1 warm list call (anchored at 2499) + 1 block list call = 2 total,
        // not 3 warm list pages + 1 block list = 4.
        assert_eq!(*lock(&s.lists), 2, "warm listing must start at Floor::Below(2500)");

        // Subsequent segment past the cursor still mirrors in 1 warm list call.
        s.insert(&object_key(g, Kind::Warm, LogIndex(2_501)), seg(2_501));
        *lock(&s.lists) = 0;
        assert_eq!(k.sync_history(&s, &dir1, &keeper).await, Ok(1));
        assert_eq!(local_warm(&dir1, g), BTreeSet::from([LogIndex(2_500), LogIndex(2_501)]));
        assert_eq!(*lock(&s.lists), 2);

        // Floor jumping far ahead of an existing cursor also skips intervening pages.
        for i in 2_502..=5_000u64 {
            s.insert(&object_key(g, Kind::Warm, LogIndex(i)), seg(i));
        }
        s.insert(&floor_key(g), b"5000".to_vec());
        *lock(&s.lists) = 0;
        assert_eq!(k.sync_history(&s, &dir1, &keeper).await, Ok(1));
        assert_eq!(local_warm(&dir1, g), BTreeSet::from([LogIndex(2_500), LogIndex(2_501), LogIndex(5_000)]));
        assert_eq!(*lock(&s.lists), 2, "existing cursor must jump to newer Floor::Below(5000)");

        // `fetch_missing` must not `stat` keys already covered by `have(index)`:
        // placing a regular file at `warm/1` makes `metadata("warm/1/...")` fail
        // with ENOTDIR if called.
        let (_d2, dir2) = data("fetch-missing-have-first").await;
        let s2 = MemStore::new(DcId(1));
        for i in 1..=2u64 {
            s2.insert(&object_key(g, Kind::Warm, LogIndex(i)), seg(i));
        }
        put(&dir2, "warm/1", b"not a directory");
        let mut k2 = Keeper::new(HOUR);
        assert_eq!(k2.fetch_missing(&s2, &dir2, (g, Kind::Warm), String::new(), |i| i < LogIndex(3)).await, Ok(0));
    }

    /// When `bases` is empty and a non-whole delta (`since != 0`) precedes a
    /// whole delta (`since == 0`) — e.g. after `prune_snapshots` deleted
    /// `10.base` while `snap_floor = Some(20)` kept `20.snap`, or a keeper
    /// skipped a damaged base — both `drain_keys` and `merge_group` must start
    /// from `chain_start` (`30.snap`) instead of `deltas[0]` (`20.snap`).
    #[tokio::test(flavor = "multi_thread")]
    async fn drain_keys_and_merge_group_start_from_chain_start_when_non_whole_delta_precedes_whole_delta() {
        let (_d, data1) = data("chainstart").await;
        let g = GroupId(1);
        let mut st = KvState::new(g, DcId(1), &plinth_core::config::Tune::default());
        st.apply(LogIndex(10), 1, LogTime(10), &[], &mut plinth_state::Effects::default());
        let base10 = empty_snapshot(&mut st);
        st.apply(LogIndex(20), 1, LogTime(20), &[], &mut plinth_state::Effects::default());
        let delta20 = empty_snapshot(&mut st);
        st.apply(LogIndex(30), 1, LogTime(30), &[], &mut plinth_state::Effects::default());
        st.snapshot_whole();
        let whole30 = empty_snapshot(&mut st);
        st.apply(LogIndex(40), 1, LogTime(40), &[], &mut plinth_state::Effects::default());
        let delta40 = empty_snapshot(&mut st);

        // Path A: `prune_snapshots` with `snap_floor = Some(20)` removes
        // `10.base` and leaves `20.snap (since=10)` before `30.snap (since=0)`.
        put(&data1, &local_path(g, Kind::Base, LogIndex(10)), &base10);
        put(&data1, &local_path(g, Kind::Snap, LogIndex(20)), &delta20);
        put(&data1, &local_path(g, Kind::Snap, LogIndex(30)), &whole30);
        assert_eq!(prune_snapshots(&data1, g, LogIndex(31), Some(LogIndex(20))), Ok(vec![local_path(g, Kind::Base, LogIndex(10))]));

        let f = [FileId { group: g, gen: LogIndex(7), crc: 1, len: 100 }];
        assert_eq!(drain_keys::<plinth_kvtest::Kv>(&data1, g, (&f, None, 10)), Ok(vec![]));

        // With a following delta `40.snap`, both `drain_keys` and `merge_group`
        // start from `30.snap` and produce a valid merged `40.base`.
        put(&data1, &local_path(g, Kind::Snap, LogIndex(40)), &delta40);
        assert_eq!(drain_keys::<plinth_kvtest::Kv>(&data1, g, (&f, None, 10)), Ok(vec![]));
        assert_eq!(merge_group(&data1, g, LogIndex(40), 2, 0, false), Ok(Some(LogIndex(40))));
        let base40 = Path::new(&data1).join(local_path(g, Kind::Base, LogIndex(40)));
        assert!(plinth_state::snapfile::verify(&mut std::fs::File::open(&base40).unwrap()).is_ok());

        // Single whole delta `30.snap` preceded by non-whole `20.snap` (no
        // following delta yet) also merges cleanly when `merge_after = 1`.
        let (_d2, data2) = data("chainstart-single").await;
        put(&data2, &local_path(g, Kind::Snap, LogIndex(20)), &delta20);
        put(&data2, &local_path(g, Kind::Snap, LogIndex(30)), &whole30);
        assert_eq!(merge_group(&data2, g, LogIndex(30), 1, 0, false), Ok(Some(LogIndex(30))));
        let base30 = Path::new(&data2).join(local_path(g, Kind::Base, LogIndex(30)));
        assert!(plinth_state::snapfile::verify(&mut std::fs::File::open(&base30).unwrap()).is_ok());
    }

    /// `merge_chain` must only return `FetchFailed::Missing` for an empty or
    /// incomplete chain (missing whole start or gap). Local OS I/O errors
    /// (such as `EISDIR`/`ENOSPC`/`EMFILE`) and non-gap snapshot corruption
    /// must return `FetchFailed::Failed` so `store_base` retries instead of
    /// silently rolling back to an older snapshot.
    #[tokio::test(flavor = "multi_thread")]
    async fn merge_chain_does_not_classify_io_errors_or_corruption_as_missing() {
        let (_d, data) = data("mergechain-err").await;
        let s = Arc::new(MemStore::new(DcId(1)));
        let g = GroupId(1);
        let mut st = KvState::new(g, DcId(1), &plinth_core::config::Tune::default());
        st.apply(LogIndex(4), 1, LogTime(4), &[], &mut plinth_state::Effects::default());
        let snap4 = empty_snapshot(&mut st);
        st.apply(LogIndex(5), 1, LogTime(5), &[], &mut plinth_state::Effects::default());
        let snap5 = empty_snapshot(&mut st);
        st.apply(LogIndex(6), 1, LogTime(6), &[], &mut plinth_state::Effects::default());
        let mut corrupt6 = empty_snapshot(&mut st);
        let mid = corrupt6.len() / 2;
        corrupt6[mid] ^= 0x10;

        s.insert(&object_key(g, Kind::Snap, LogIndex(4)), snap4);
        s.insert(&object_key(g, Kind::Snap, LogIndex(5)), snap5);
        s.insert(&object_key(g, Kind::Snap, LogIndex(6)), corrupt6);

        // Local OS I/O error: `out` is a directory, so `File::create` fails with `EISDIR`.
        let out_dir = Path::new(&data).join("out-is-dir");
        std::fs::create_dir_all(&out_dir).unwrap();
        let io_err = merge_chain(s.as_ref(), &data, g, LogIndex(5), &out_dir).await.unwrap_err();
        assert!(matches!(io_err, FetchFailed::Failed(_)), "OS I/O error must not be FetchFailed::Missing: {io_err:?}");

        // Non-gap corruption (valid S3 object CRC, corrupt snapshot record).
        let out_file = Path::new(&data).join("out.snap");
        let corrupt_err = merge_chain(s.as_ref(), &data, g, LogIndex(6), &out_file).await.unwrap_err();
        assert!(matches!(corrupt_err, FetchFailed::Failed(_)), "non-gap corruption must not be FetchFailed::Missing: {corrupt_err:?}");
    }

    /// When a newer whole snapshot (`since == 0`) follows an older base or
    /// older whole snapshot with a gapped delta in between (e.g. a keeper
    /// skipped a damaged delta before the node became leader and wrote a new
    /// whole snapshot), `merge_group` must start from `chain_start_file`
    /// instead of failing on the superseded gap.
    #[tokio::test(flavor = "multi_thread")]
    async fn merge_group_starts_from_newest_whole_snapshot_after_gapped_older_chain() {
        let g = GroupId(1);
        let mut st = KvState::new(g, DcId(1), &plinth_core::config::Tune::default());
        st.apply(LogIndex(10), 1, LogTime(10), &[], &mut plinth_state::Effects::default());
        let whole10 = empty_snapshot(&mut st);
        st.apply(LogIndex(15), 1, LogTime(15), &[], &mut plinth_state::Effects::default());
        let _skipped15 = empty_snapshot(&mut st);
        st.apply(LogIndex(17), 1, LogTime(17), &[], &mut plinth_state::Effects::default());
        let delta17 = empty_snapshot(&mut st);
        st.apply(LogIndex(20), 1, LogTime(20), &[], &mut plinth_state::Effects::default());
        st.snapshot_whole();
        let whole20 = empty_snapshot(&mut st);
        st.apply(LogIndex(25), 1, LogTime(25), &[], &mut plinth_state::Effects::default());
        let delta25 = empty_snapshot(&mut st);

        // Case A: older `10.base` + gapped `17.snap` + newer whole `20.snap` + `25.snap`.
        let (_d1, data1) = data("merge-gap-base").await;
        put(&data1, &local_path(g, Kind::Base, LogIndex(10)), &whole10);
        put(&data1, &local_path(g, Kind::Snap, LogIndex(17)), &delta17);
        put(&data1, &local_path(g, Kind::Snap, LogIndex(20)), &whole20);
        put(&data1, &local_path(g, Kind::Snap, LogIndex(25)), &delta25);
        assert_eq!(merge_group(&data1, g, LogIndex(25), 2, 0, false), Ok(Some(LogIndex(25))));
        let base25 = Path::new(&data1).join(local_path(g, Kind::Base, LogIndex(25)));
        assert!(plinth_state::snapfile::verify(&mut std::fs::File::open(&base25).unwrap()).is_ok());

        // Case B: no `.base` yet; older whole `10.snap` + gapped `17.snap` + newer whole `20.snap` + `25.snap`.
        let (_d2, data2) = data("merge-gap-snap").await;
        put(&data2, &local_path(g, Kind::Snap, LogIndex(10)), &whole10);
        put(&data2, &local_path(g, Kind::Snap, LogIndex(17)), &delta17);
        put(&data2, &local_path(g, Kind::Snap, LogIndex(20)), &whole20);
        put(&data2, &local_path(g, Kind::Snap, LogIndex(25)), &delta25);
        assert_eq!(merge_group(&data2, g, LogIndex(25), 2, 0, false), Ok(Some(LogIndex(25))));
        let base25b = Path::new(&data2).join(local_path(g, Kind::Base, LogIndex(25)));
        assert!(plinth_state::snapfile::verify(&mut std::fs::File::open(&base25b).unwrap()).is_ok());
    }
}
