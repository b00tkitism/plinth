//! Files that heal by themselves (docs/DESIGN.md, "Damaged files"):
//! - [`heal`]: check a local file whole, and put S3's copy in its place if
//!   it is damaged;
//! - [`store_again`]: send the stores the files of a group that they lost
//!   and this helper still holds;
//! - [`Comparison`]: find out that a store lost some, once an hour;
//! - [`replace_damaged`]: replace an object that a store damaged;
//! - [`store_history`]: the same before an engine that left a group removes
//!   its files.

use crate::files::{closed_segment, file_crc, local_path, object_key, object_prefix, parse_object_key, parse_side_key, parse_snap_name, parse_warm_name, resolve, tmp_path, Kind};
use crate::jobs::{self, Backoff, FetchFailed, PutRule};
use crate::store::ObjectStore;
use plinth_core::cold::FileId;
use plinth_core::engine::EngineFiles;
use plinth_core::{GroupId, LogIndex, LogTime};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Semaphore;

/// A file of a group that the stores do not give: its members are asked to
/// store it again (`Action::AskMembers`).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Gap {
    /// The group.
    pub group: GroupId,
    /// The S3 key of an object that is damaged there; `None`: it is lost,
    /// and a listing tells what else is.
    pub damaged: Option<String>,
}

impl Gap {
    /// Files of `group` are lost.
    pub fn lost(group: GroupId) -> Self {
        Self { group, damaged: None }
    }

    /// What `why`, a failed fetch of a file of `group`, says of the stores;
    /// `None` if they may have it whole.
    pub fn of(group: GroupId, why: &FetchFailed) -> Option<Self> {
        match why {
            FetchFailed::Missing(_) => Some(Self::lost(group)),
            FetchFailed::Damaged { key, .. } => Some(Self { group, damaged: Some(key.clone()) }),
            FetchFailed::NotChecked(_) | FetchFailed::Failed(_) => None,
        }
    }
}

/// The disk could not read the bytes (`errno`).
const EIO: i32 = 5;

/// A file the engine reads again after it wrote it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum LocalFile {
    /// `runs/<group>/<gen>-<crc>-<len>.blk`.
    Block(FileId),
    /// A warm segment, a snapshot, its side part or a base.
    Object(GroupId, Kind, LogIndex),
}

impl LocalFile {
    /// The file `rel` names under the data directory, if it is one.
    fn parse(rel: &str) -> Option<Self> {
        if let Some(id) = FileId::parse(rel) {
            return Some(Self::Block(id));
        }
        let mut parts = rel.split('/');
        let (Some(top), Some(group), Some(name), None) = (parts.next(), parts.next(), parts.next(), parts.next()) else { return None };
        let group = GroupId(group.parse().ok()?);
        let (kind, index) = match top {
            "warm" => (Kind::Warm, parse_warm_name(name)?),
            "snap" => parse_snap_name(name)?,
            _ => return None,
        };
        (local_path(group, kind, index) == rel).then_some(Self::Object(group, kind, index))
    }

    /// The file of `group` stored under `key`.
    fn stored_as(group: GroupId, key: &str) -> Option<Self> {
        if let Some(id) = FileId::parse(key) {
            return Some(Self::Block(id));
        }
        let index = |kind| match kind {
            Kind::Sec => parse_side_key(&object_prefix(group, kind), key).map(|(index, _)| index),
            _ => parse_object_key(&object_prefix(group, kind), key),
        };
        [Kind::Warm, Kind::Snap, Kind::Base, Kind::Sec].into_iter().find_map(|kind| Some(Self::Object(group, kind, index(kind)?)))
    }

    /// Its path under the data directory.
    fn path(self) -> String {
        match self {
            Self::Block(id) => id.key(),
            Self::Object(group, kind, index) => local_path(group, kind, index),
        }
    }

    fn key(self) -> String {
        match self {
            Self::Block(id) => id.key(),
            Self::Object(group, kind, index) => object_key(group, kind, index),
        }
    }

    /// The S3 prefix of the files of its kind and group, and the index that
    /// follows it in its key: they sort by that.
    fn place(self) -> (String, LogIndex) {
        match self {
            Self::Block(id) => (format!("runs/{}/", id.group.0), id.gen),
            Self::Object(group, kind, index) => (object_prefix(group, kind), index),
        }
    }

    /// Whether the file at `path` is what its name says and passes its own
    /// check, read whole.
    async fn is_whole<F: EngineFiles>(self, path: &Path) -> std::io::Result<bool> {
        match self {
            Self::Block(id) => Ok(file_crc(path).await? == (id.len, id.crc)),
            Self::Object(_, Kind::Warm, _) => Ok(closed_segment(path).await?.is_some()),
            Self::Object(_, kind, _) => {
                let path = path.to_path_buf();
                let checked = tokio::task::spawn_blocking(move || {
                    let mut file = std::io::BufReader::new(std::fs::File::open(path)?);
                    match kind {
                        Kind::Sec => F::verify_side(&mut file).map(|_| ()),
                        _ => plinth_state::snapfile::verify(&mut file).map(|_| ()),
                    }
                });
                match checked.await? {
                    Ok(()) => Ok(true),
                    Err(e) if e.kind() == std::io::ErrorKind::InvalidData => Ok(false),
                    Err(e) => Err(e),
                }
            }
        }
    }
}

/// Whether the snapshot file `rel` is whole.
pub(crate) async fn snapshot_is_whole<F: EngineFiles>(data_dir: &str, rel: &str) -> bool {
    let (Some(file), Ok(path)) = (LocalFile::parse(rel), resolve(data_dir, rel)) else { return false };
    file.is_whole::<F>(&path).await.unwrap_or(false)
}

/// The group of the file `rel` that [`heal`] takes.
pub fn group_of(rel: &str) -> Option<GroupId> {
    LocalFile::parse(rel).map(|f| match f {
        LocalFile::Block(id) => id.group,
        LocalFile::Object(group, ..) => group,
    })
}

/// Whether `e` tells nothing of the file read: this process or the machine had
/// no descriptor or no memory left.
fn not_of_the_file(e: &std::io::Error) -> bool {
    const ENOMEM: i32 = 12;
    const ENFILE: i32 = 23;
    const EMFILE: i32 = 24;
    matches!(e.raw_os_error(), Some(ENOMEM | ENFILE | EMFILE))
}

/// A read of the local file `rel` found damage, or its upload did: check it
/// whole and, if it is damaged, put the first intact copy of `stores` in its
/// place. True if it was replaced; false if it is whole or gone (the engine
/// fetches a missing file by itself). An error if no copy was found.
pub async fn heal<F: EngineFiles, S: ObjectStore>(stores: &[Arc<S>], data_dir: &str, rel: &str) -> Result<bool, FetchFailed> {
    let file = LocalFile::parse(rel).ok_or_else(|| format!("{rel} is no file to heal"))?;
    let path = resolve(data_dir, rel)?;
    match file.is_whole::<F>(&path).await {
        Ok(true) => return Ok(false),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) if not_of_the_file(&e) => return Err(FetchFailed::NotChecked(format!("{rel} not checked: {e}"))),
        Ok(false) => eprintln!("plinth-helper: ALARM: {rel} is damaged"),
        Err(e) => eprintln!("plinth-helper: ALARM: {rel} is damaged: {e}"),
    }
    let mut last = FetchFailed::Missing("in no store".to_string());
    for store in stores {
        let key = file.key();
        let got = match file {
            LocalFile::Block(id) => jobs::download_verified(store.as_ref(), data_dir, &key, rel, Some((id.len, id.crc))).await,
            LocalFile::Object(_, Kind::Warm, _) => jobs::download_segment(store.as_ref(), data_dir, &key, rel).await,
            LocalFile::Object(group, Kind::Sec, index) => match jobs::stored_side(store.as_ref(), group, index).await {
                Ok(Some(key)) => jobs::download_verified(store.as_ref(), data_dir, &key, rel, None).await,
                Ok(None) => Ok(false),
                Err(e) => Err(e.into()),
            },
            LocalFile::Object(group, Kind::Base, index) => jobs::base_at(store.as_ref(), data_dir, group, index, rel).await,
            LocalFile::Object(..) => jobs::download_verified(store.as_ref(), data_dir, &key, rel, None).await,
        };
        match got {
            Ok(true) if file.is_whole::<F>(&path).await.is_ok_and(|whole| whole) => {
                eprintln!("plinth-helper: {rel} replaced by its copy in S3");
                return Ok(true);
            }
            Ok(true) => last = last.or(FetchFailed::Failed("damaged before it was stored".to_string())),
            Ok(false) => {}
            Err(e) => last = last.or(e),
        }
    }
    Err(last)
}

/// Check every local snapshot file of `group` ([`heal`]): a job that read
/// them failed. Returns those replaced.
pub async fn heal_snapshots<F: EngineFiles, S: ObjectStore>(stores: &[Arc<S>], data_dir: &str, group: GroupId) -> Vec<String> {
    let mut replaced = Vec::new();
    let files = jobs::group_files(data_dir, group).inspect_err(|e| eprintln!("plinth-helper: not checked: {e}"));
    for (_, kind, index) in files.unwrap_or_default() {
        if matches!(kind, Kind::Snap | Kind::Base) {
            heal_into::<F, S>(stores, data_dir, local_path(group, kind, index), &mut replaced).await;
        }
    }
    replaced
}

/// [`heal`] `rel` and add it to `replaced` if it was; a failure is logged
/// (the job that needs the file runs again), and what the stores lack
/// returned.
pub(crate) async fn heal_into<F: EngineFiles, S: ObjectStore>(stores: &[Arc<S>], data_dir: &str, rel: String, replaced: &mut Vec<String>) -> Option<Gap> {
    match heal::<F, S>(stores, data_dir, &rel).await {
        Ok(true) => replaced.push(rel),
        Ok(false) => {}
        Err(FetchFailed::NotChecked(e)) => eprintln!("plinth-helper: {e}"),
        Err(e) => {
            eprintln!("plinth-helper: {rel} not replaced: {e}");
            return group_of(&rel).map(|group| Gap::of(group, &e).unwrap_or(Gap::lost(group)));
        }
    }
    None
}

/// The files of `group` here: those with an S3 key of their own, and its block
/// files.
fn files_here(data_dir: &str, group: GroupId) -> Result<Vec<LocalFile>, String> {
    let (objects, blocks) = tokio::task::block_in_place(|| (jobs::group_files(data_dir, group), jobs::local_blocks(data_dir, group)));
    let objects = objects?.into_iter().map(|(group, kind, index)| LocalFile::Object(group, kind, index));
    Ok(objects.chain(blocks?.into_iter().map(LocalFile::Block)).collect())
}

/// Those of `files`, of `group`, that `store` lacks, by one listing of each kind.
async fn lacking<S: ObjectStore>(store: &S, group: GroupId, files: Vec<LocalFile>) -> Result<Vec<LocalFile>, String> {
    let mut by_prefix: BTreeMap<String, Vec<(LogIndex, LocalFile)>> = BTreeMap::new();
    for file in files {
        let (prefix, index) = file.place();
        by_prefix.entry(prefix).or_default().push((index, file));
    }
    let mut lacking = Vec::new();
    for (prefix, mut files) in by_prefix {
        files.sort_unstable();
        not_listed(store, group, &prefix, files, &mut lacking).await?;
    }
    Ok(lacking)
}

/// Add to `lacking` those of `files`, sorted and all under `prefix`, that
/// `store` lacks. S3 keeps segments and block files for good, so the listing
/// skips what lies before the next file here: a file costs a page at most,
/// however many the group had over the years.
async fn not_listed<S: ObjectStore>(store: &S, group: GroupId, prefix: &str, mut files: Vec<(LogIndex, LocalFile)>, lacking: &mut Vec<LocalFile>) -> Result<(), String> {
    let mut read: Option<String> = None;
    while let Some((next, _)) = files.first() {
        let before = next.0.checked_sub(1).map(|i| format!("{prefix}{i:020}"));
        let after = read.max(before);
        let page = store.list(prefix, after.as_deref(), jobs::LIST_PAGE).await.map_err(|e| format!("list {prefix}: {e}"))?;
        let held: BTreeSet<LocalFile> = page.iter().filter_map(|key| LocalFile::stored_as(group, key)).collect();
        files.retain(|(_, file)| !held.contains(file));
        // A full page ends somewhere: more files of its last index may follow.
        let end = held.last().filter(|_| page.len() == jobs::LIST_PAGE).map(|file| file.place().1);
        let passed = files.partition_point(|(index, _)| end.is_none_or(|end| *index < end));
        lacking.extend(files.drain(..passed).map(|(_, file)| file));
        read = page.into_iter().next_back();
    }
    Ok(())
}

/// The segment of `group` here that the engine may still write.
fn open_segment(data_dir: &str, group: GroupId) -> Result<Option<LogIndex>, String> {
    let files = tokio::task::block_in_place(|| jobs::group_files(data_dir, group))?;
    Ok(jobs::open_segments(&files).remove(&group))
}

/// Give each immutable local history file one hour in a 30-day cycle.
/// Wall time, rather than uptime, keeps a restart from starting over.
const SCRUB_HOURS: u64 = 30 * 24;

fn due(file: LocalFile, hour: u64, open: Option<LogIndex>) -> bool {
    if matches!(file, LocalFile::Object(_, Kind::Warm, i) if Some(i) == open) {
        return false;
    }
    u64::from(crc32c::crc32c(file.path().as_bytes())) % SCRUB_HOURS == hour % SCRUB_HOURS
}

/// Check immutable history without asking the engine to read it. Leave all
/// repairs to the normal path, which rechecks before replacing a file and
/// invalidates open handles afterwards.
pub(crate) async fn scrub<F: EngineFiles>(
    dir: &str,
    group: GroupId,
    hour: u64,
    slots: &Semaphore,
    events: &tokio::sync::mpsc::Sender<crate::core::CoreEvent>,
) -> Result<(), String> {
    let files = files_here(dir, group)?;
    let open = open_segment(dir, group)?;
    for file in files.into_iter().filter(|f| due(*f, hour, open)) {
        // Yield to uploads. Never occupy a slot or the engine thread.
        while slots.available_permits() == 0 {
            if events.is_closed() {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        let rel = file.path();
        let path = resolve(dir, &rel)?;
        let size = match tokio::fs::metadata(&path).await {
            Ok(m) => m.len(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(format!("{rel}: {e}")),
        };
        match file.is_whole::<F>(&path).await {
            Ok(true) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) if not_of_the_file(&e) => eprintln!("plinth-helper: {rel} not checked: {e}"),
            _ => {
                let check = plinth_core::control::FromEngine::Damaged { path: rel };
                events.send(crate::core::CoreEvent::Engine(check)).await.map_err(|_| "helper stopped".to_string())?;
            }
        }
        // One file at a time, paced to 4 MiB/s on average.
        tokio::time::sleep(Duration::from_millis((size / 4194).max(10))).await;
    }
    Ok(())
}

/// A store lost files of `group` that it had confirmed, or never got them:
/// send every store what it lacks of what is here. Only whole files go.
/// Returns how many uploads were made.
pub async fn store_again<F: EngineFiles, S: ObjectStore>(
    stores: &[Arc<S>],
    data_dir: &str,
    group: GroupId,
    backoff: Backoff,
    slots: &[Semaphore],
) -> Result<usize, String> {
    let (mut objects, mut n) = (BTreeSet::new(), 0);
    for (store, slots) in stores.iter().zip(slots) {
        for file in lacking(store.as_ref(), group, files_here(data_dir, group)?).await? {
            // Dead ones too: a key that moved to another group may need them.
            let id = match file {
                LocalFile::Block(id) => id,
                LocalFile::Object(group, kind, index) => {
                    objects.insert((group, kind, index));
                    continue;
                }
            };
            let key = id.key();
            match jobs::upload_file(store.as_ref(), data_dir, &key, &key, Some((id.len, id.crc)), PutRule::CreateOnly, backoff, slots.into()).await {
                Ok(_) => n += 1,
                Err(e) => eprintln!("plinth-helper: {key} not stored again: {e}"),
            }
        }
    }
    let objects: Vec<_> = objects.into_iter().collect();
    let open = open_segment(data_dir, group)?.map(|index| (group, index));
    Ok(n + jobs::sweep_files::<F, S>(stores, data_dir, &objects, &open.into_iter().collect(), backoff, slots).await)
}

/// A store is to hold a file this long after it was written: the engine asks
/// for its upload, and that is repeated until it is there.
const STORED_WITHIN: Duration = Duration::from_secs(3600);

/// The hourly comparison of what is here with what one store holds. A store
/// confirms a file once, and the log is trimmed by that. If it loses the file
/// later, nothing else asks for it before a restore does.
#[derive(Default)]
pub struct Comparison {
    /// What the last one of each group found.
    last: BTreeMap<GroupId, Compared>,
}

/// What a comparison found: of the files written before `until`, the store
/// held all but `lacked`.
struct Compared {
    until: SystemTime,
    lacked: BTreeSet<LocalFile>,
}

impl Comparison {
    /// Compare the files here of `groups`, all that this engine has, with
    /// `store`, and send it what it lacks. Returns how many it had lost.
    pub async fn pass<F: EngineFiles, S: ObjectStore>(
        &mut self,
        store: &Arc<S>,
        data_dir: &str,
        groups: &BTreeSet<GroupId>,
        now: SystemTime,
        backoff: Backoff,
        slots: &Semaphore,
    ) -> usize {
        self.last.retain(|group, _| groups.contains(group));
        let (dc, mut lost) = (store.dc().0, 0);
        for &group in groups {
            match self.compare(store.as_ref(), data_dir, group, now).await {
                Ok(None) => continue,
                Ok(Some(n)) => lost += n,
                Err(e) => {
                    eprintln!("plinth-helper: files of group {} not compared with the store of DC {dc}: {e}", group.0);
                    continue;
                }
            }
            match store_again::<F, S>(std::slice::from_ref(store), data_dir, group, backoff, std::slice::from_ref(slots)).await {
                Ok(n) => eprintln!("plinth-helper: {n} files of group {} that the store of DC {dc} lacked are there now", group.0),
                Err(e) => eprintln!("plinth-helper: storing files of group {} again: {e}", group.0),
            }
        }
        lost
    }

    /// If `store` lacks files of `group` that it is to hold at `now`: how many
    /// of them the last comparison found there.
    async fn compare<S: ObjectStore>(&mut self, store: &S, data_dir: &str, group: GroupId, now: SystemTime) -> Result<Option<usize>, String> {
        let until = now.checked_sub(STORED_WITHIN).unwrap_or(UNIX_EPOCH);
        let files = overdue(store, data_dir, group, until, now).await?;
        let last = self.last.insert(group, Compared { until, lacked: files.keys().copied().collect() });
        if files.is_empty() {
            return Ok(None);
        }
        let lost = last.map_or(0, |last| files.iter().filter(|(file, written)| **written < last.until && !last.lacked.contains(file)).count());
        if lost > 0 {
            eprintln!(
                "plinth-helper: ALARM: the store of DC {} lost {lost} files of group {} that it had. They are sent again from here; older ones may be gone too",
                store.dc().0, group.0
            );
        }
        Ok(Some(lost))
    }
}

/// The files of `group` here that `store` lacks at `now` although they were
/// written before `until`, and when they were. Not those that it is to lack:
/// what `jobs::prune_stored` deleted there, and a segment still written.
async fn overdue<S: ObjectStore>(store: &S, data_dir: &str, group: GroupId, until: SystemTime, now: SystemTime) -> Result<BTreeMap<LocalFile, SystemTime>, String> {
    let files = lacking(store, group, files_here(data_dir, group)?).await?;
    if files.is_empty() {
        return Ok(BTreeMap::new());
    }
    let first_base = jobs::first_at(store, group, Kind::Base, LogIndex(0)).await?;
    let open = open_segment(data_dir, group)?;
    let now = LogTime(now.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64));
    let wanted = |file: &LocalFile| match *file {
        LocalFile::Block(_) => true,
        LocalFile::Object(_, Kind::Warm, index) => Some(index) != open,
        LocalFile::Object(_, kind, index) => first_base.is_none_or(|b| index >= b) && (kind != Kind::Sec || !jobs::local_side_is_over(data_dir, group, index, now)),
    };
    let written = |file: LocalFile| {
        let time = std::fs::metadata(Path::new(data_dir).join(file.path())).and_then(|m| m.modified()).ok()?;
        (time < until).then_some((file, time))
    };
    Ok(tokio::task::block_in_place(|| files.into_iter().filter(wanted).filter_map(written).collect()))
}

/// A download found the object `key` of `group` damaged: replace it in every
/// store where it is, if the file here is whole and the one its uploader sent.
/// It is read back first, as only that download may have failed. Returns how
/// many stores got it.
pub async fn replace_damaged<F: EngineFiles, S: ObjectStore>(stores: &[Arc<S>], data_dir: &str, group: GroupId, key: &str, slots: &[Semaphore]) -> Result<usize, String> {
    let file = LocalFile::stored_as(group, key).ok_or_else(|| format!("{key} is no file of group {}", group.0))?;
    let path = resolve(data_dir, &file.path())?;
    if !file.is_whole::<F>(&path).await.unwrap_or(false) {
        return Ok(0);
    }
    let (len, crc) = file_crc(&path).await.map_err(|e| format!("{}: {e}", file.path()))?;
    let mut n = 0;
    for (store, slots) in stores.iter().zip(slots) {
        let _slot = slots.acquire().await.map_err(|_| "upload slots closed".to_string())?;
        let tmp = tmp_path(data_dir, key);
        let stored = store.get_to_file(key, &tmp).await;
        let _ = tokio::fs::remove_file(&tmp).await;
        let stored = stored.map_err(|e| format!("{key}: {e}"))?;
        if stored.is_some_and(|d| !d.intact() && d.meta_crc == Some(crc)) {
            store.put_file(key, &path, len, crc, false).await.map_err(|e| format!("{key}: {e}"))?;
            n += 1;
        }
    }
    Ok(n)
}

/// This engine left `group` and is to remove its files: send every store
/// what it lacks of the whole segments and block files here, which may be
/// the last copies. Returns how many uploads were made; an error if a store
/// may still lack one.
pub async fn store_history<F: EngineFiles, S: ObjectStore>(
    stores: &[Arc<S>],
    data_dir: &str,
    group: GroupId,
    backoff: Backoff,
    slots: &[Semaphore],
) -> Result<usize, String> {
    let mut files = files_here(data_dir, group)?;
    files.retain(|file| matches!(file, LocalFile::Block(_) | LocalFile::Object(_, Kind::Warm, _)));
    let mut n = 0;
    for (store, slots) in stores.iter().zip(slots) {
        for file in lacking(store.as_ref(), group, files.clone()).await? {
            let (key, rel) = (file.key(), file.path());
            let path = resolve(data_dir, &rel)?;
            let sum = match file.is_whole::<F>(&path).await {
                Ok(true) => file_crc(&path).await.map_err(|e| format!("{rel}: {e}"))?,
                Err(e) if e.raw_os_error() != Some(EIO) => return Err(format!("{rel}: {e}")),
                // Damaged, or the segment that was still open: no copy of
                // what a store held.
                _ => {
                    eprintln!("plinth-helper: {rel} is not whole and not in S3: not kept");
                    continue;
                }
            };
            jobs::upload_file(store.as_ref(), data_dir, &rel, &key, Some(sum), PutRule::CreateOnly, backoff, slots.into()).await?;
            n += 1;
        }
    }
    Ok(n)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::files::{reset_tmp, sealed};
    use crate::jobs::{merge_group, reindex, Reindex, Unread};
    use crate::store::MemStore;
    use plinth_core::cmd::{RunFile, RunRef};
    use plinth_core::DcId;
    use plinth_core::Key;
    use std::time::Duration;

    type Files = plinth_kvtest::Kv;
    const G: GroupId = GroupId(1);
    const B: Backoff = Backoff { min: Duration::from_millis(1), max: Duration::from_millis(5) };
    static SLOTS: [Semaphore; 2] = [Semaphore::const_new(4), Semaphore::const_new(4)];

    struct Dir(String);
    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    impl Dir {
        async fn new(name: &str) -> Self {
            let d = std::env::temp_dir().join(format!("plinth-heal-{name}-{}", std::process::id())).to_string_lossy().to_string();
            let _ = std::fs::remove_dir_all(&d);
            reset_tmp(&d).await.unwrap();
            Self(d)
        }
        fn put(&self, rel: &str, bytes: &[u8]) {
            let p = Path::new(&self.0).join(rel);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(p, bytes).unwrap();
        }
        fn get(&self, rel: &str) -> Vec<u8> {
            std::fs::read(Path::new(&self.0).join(rel)).unwrap()
        }
    }

    fn stores() -> Vec<Arc<MemStore>> {
        vec![Arc::new(MemStore::new(DcId(1))), Arc::new(MemStore::new(DcId(2)))]
    }

    /// `n` snapshots of the test engine: the first whole, then deltas.
    fn snapshots(n: usize) -> Vec<Vec<u8>> {
        let mut st = plinth_state::State::<Files>::new(G, DcId(1), &plinth_core::config::Tune::default());
        (1..=n as u64)
            .map(|i| {
                st.apply(LogIndex(i), 1, LogTime(i), &[], &mut plinth_state::Effects::default());
                st.snapshot_begin().unwrap();
                std::iter::from_fn(|| st.snapshot_next(1 << 20)).flatten().collect()
            })
            .collect()
    }

    fn flipped(bytes: &[u8]) -> Vec<u8> {
        let mut bad = bytes.to_vec();
        let at = bad.len() / 2;
        bad[at] ^= 0x10;
        bad
    }

    /// A group that takes no writes any more: a whole snapshot at 4, a delta
    /// at 8, their side parts, the segments before them, both closed, and a
    /// block file. Its files here, and their S3 keys.
    fn idle_group(d: &Dir) -> Vec<String> {
        let mut st = plinth_kvtest::State::new(G, DcId(1), &plinth_core::config::Tune::default());
        let block = FileId::of(G, LogIndex(3), b"block");
        d.put(&block.key(), b"block");
        let mut keys = vec![block.key()];
        for i in [4, 8] {
            let (index, time) = (LogIndex(i), LogTime(crate::store::unix_ms().unwrap()));
            st.apply(index, 1, time, &[], &mut plinth_state::Effects::default());
            st.snapshot_begin().unwrap();
            let snapshot: Vec<u8> = std::iter::from_fn(|| st.snapshot_next(1 << 20)).flatten().collect();
            st.side_begin();
            let side: Vec<u8> = std::iter::from_fn(|| st.side_next(1 << 20)).flatten().collect();
            for (kind, at, bytes) in [(Kind::Warm, LogIndex(i - 2), sealed(b"records")), (Kind::Sec, index, side), (Kind::Snap, index, snapshot)] {
                d.put(&local_path(G, kind, at), &bytes);
            }
            keys.extend([object_key(G, Kind::Warm, LogIndex(i - 2)), object_key(G, Kind::Snap, index), crate::files::side_key(G, index, time)]);
        }
        keys.sort();
        keys
    }

    const HOUR: Duration = Duration::from_secs(3600);

    /// The comparisons of the files of `G` with a store, `hour` hours on.
    struct Hourly<'a>(&'a Dir, Arc<MemStore>, Comparison);

    impl Hourly<'_> {
        async fn pass(&mut self, hour: u32) -> usize {
            self.2.pass::<Files, _>(&self.1, &self.0 .0, &[G].into(), SystemTime::now() + hour * HOUR, B, &SLOTS[0]).await
        }

        /// The store loses the objects that `gone` names.
        fn lose(&self, gone: impl Fn(&str) -> bool) {
            for key in self.1.keys().iter().filter(|key| gone(key)) {
                self.1.remove(key);
            }
        }
    }

    /// A store loses what it held while the helper runs on, and the group
    /// takes no more writes: within an hour it holds everything again, and
    /// the loss is told.
    #[tokio::test(flavor = "multi_thread")]
    async fn monthly_check_reports_a_damaged_block_but_skips_the_open_segment() {
        let d = Dir::new("monthly").await;
        let id = FileId::of(G, LogIndex(3), b"correct");
        d.put(&id.key(), b"damaged");
        let file = LocalFile::Block(id);
        let hours: Vec<_> = (0..SCRUB_HOURS).filter(|h| due(file, *h, None)).collect();
        assert_eq!(hours.len(), 1);
        let h = hours[0];
        let warm = LocalFile::Object(G, Kind::Warm, LogIndex(4));
        assert!(!(0..SCRUB_HOURS).any(|i| due(warm, i, Some(LogIndex(4)))));
        let (tx, mut rx) = tokio::sync::mpsc::channel(2);
        let slots = Semaphore::new(1);
        scrub::<Files>(&d.0, G, h + 1, &slots, &tx).await.unwrap();
        assert!(rx.try_recv().is_err());
        scrub::<Files>(&d.0, G, h, &slots, &tx).await.unwrap();
        assert!(matches!(rx.try_recv(), Ok(crate::core::CoreEvent::Engine(plinth_core::control::FromEngine::Damaged { path })) if path == id.key()));
        d.put(&id.key(), b"correct");
        scrub::<Files>(&d.0, G, h + SCRUB_HOURS, &slots, &tx).await.unwrap();
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_store_that_lost_files_of_an_idle_group_gets_them_within_an_hour() {
        let d = Dir::new("wiped").await;
        let keys = idle_group(&d);
        let mut hourly = Hourly(&d, Arc::new(MemStore::new(DcId(1))), Comparison::default());
        assert_eq!(hourly.pass(0).await, 0);
        assert_eq!(hourly.1.keys(), [""; 0], "just written: their uploads may still run");
        assert_eq!(hourly.pass(2).await, 0, "they never got there, so none is lost");
        assert_eq!(hourly.1.keys(), keys);
        assert_eq!(hourly.pass(3).await, 0);
        hourly.lose(|_| true);
        assert_eq!(hourly.pass(4).await, keys.len());
        assert_eq!(hourly.1.keys(), keys);
        assert_eq!(hourly.pass(5).await, 0);
        // A file that is damaged here cannot be sent.
        let block = keys.last().unwrap();
        d.put(block, b"hurt!");
        hourly.lose(|key| key == block);
        assert_eq!(hourly.pass(6).await, 1);
        assert_eq!(hourly.pass(7).await, 0, "told once");
        assert_eq!(hourly.1.keys(), keys[..keys.len() - 1]);
        d.put(block, b"block");
        assert_eq!(hourly.pass(8).await, 0);
        assert_eq!(hourly.1.keys(), keys);
    }

    /// What a store is to lack is not sent there: the segment that the engine
    /// writes, snapshots below the store's first base, whatever is of a side
    /// part whose time is over.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_comparison_leaves_what_a_store_is_to_lack() {
        let d = Dir::new("tolack").await;
        let keys = idle_group(&d);
        let mut hourly = Hourly(&d, Arc::new(MemStore::new(DcId(1))), Comparison::default());
        hourly.pass(2).await;
        hourly.lose(|key| key.contains("/sec/"));
        assert_eq!(hourly.pass(24 * 9).await, 0, "the parts are over");
        assert!(!hourly.1.keys().iter().any(|key| key.contains("/sec/")));
        d.put(&local_path(G, Kind::Warm, LogIndex(9)), &sealed(b"the engine may go on here"));
        let base = object_key(G, Kind::Base, LogIndex(8));
        hourly.1.insert(&base, b"base".to_vec());
        hourly.lose(|key| key == object_key(G, Kind::Snap, LogIndex(4)));
        let before = hourly.1.keys();
        assert_eq!(hourly.pass(24 * 9 + 1).await, 0);
        assert_eq!(hourly.1.keys(), before);
        hourly.lose(|key| key == base);
        assert_eq!(hourly.pass(24 * 9 + 2).await, 1, "no base makes it old any more");
        assert!(keys.iter().filter(|key| !key.contains("/sec/")).all(|key| hourly.1.keys().contains(key)));
    }

    /// S3 fails for one group: the others are compared, and it is next time.
    /// A group that left is no longer known.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_comparison_goes_on_past_a_group_that_s3_fails_for() {
        let d = Dir::new("comparefail").await;
        let store = Arc::new(MemStore::new(DcId(1)));
        let blocks = [1, 2].map(|g| FileId::of(GroupId(g), LogIndex(3), b"block"));
        blocks.iter().for_each(|id| d.put(&id.key(), b"block"));
        let (mut comparison, now) = (Comparison::default(), SystemTime::now());
        let [first, second] = blocks.map(|id| id.group);
        let mut pass = async |groups: &[GroupId], hour: u32| {
            let lost = comparison.pass::<Files, _>(&store, &d.0, &groups.iter().copied().collect(), now + hour * HOUR, B, &SLOTS[0]).await;
            (lost, store.keys())
        };
        *crate::store::lock(&store.fail_lists) = 1;
        assert_eq!(pass(&[first, second], 2).await, (0, vec![blocks[1].key()]));
        assert_eq!(pass(&[first, second], 3).await, (0, blocks.map(|id| id.key()).to_vec()));
        assert_eq!(pass(&[first, second], 4).await.0, 0);
        assert_eq!(pass(&[first], 5).await.0, 0);
        blocks.iter().for_each(|id| store.remove(&id.key()));
        assert_eq!(pass(&[first, second], 6).await.0, 1);
    }

    /// S3 keeps every block file for good: the listing skips the many that
    /// are not here, and still finds each that S3 lacks.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_comparison_lists_only_around_the_files_here() {
        let d = Dir::new("skips").await;
        let store = MemStore::new(DcId(1));
        let block = |gen| FileId::of(G, LogIndex(gen), b"block");
        (1..=5000).filter(|gen| ![1000, 4000].contains(gen)).for_each(|gen| store.insert(&block(gen).key(), b"block".to_vec()));
        for here in [vec![1, 4000, 4500], vec![1, 999, 1000, 1001], vec![5001], vec![5000]] {
            here.iter().for_each(|gen| d.put(&block(*gen).key(), b"block"));
            let lost: Vec<LocalFile> = here.iter().filter(|gen| [1000, 4000, 5001].contains(*gen)).map(|gen| LocalFile::Block(block(*gen))).collect();
            let lists = *crate::store::lock(&store.lists);
            assert_eq!(lacking(&store, G, files_here(&d.0, G).unwrap()).await.unwrap(), lost, "{here:?}");
            assert!(*crate::store::lock(&store.lists) - lists <= 2, "{here:?}");
            here.iter().for_each(|gen| std::fs::remove_file(Path::new(&d.0).join(block(*gen).key())).unwrap());
        }
    }

    /// A side part of the test engine and its index.
    fn side_part() -> (LogIndex, Vec<u8>) {
        let mut st = plinth_state::State::<Files>::new(G, DcId(1), &plinth_core::config::Tune::default());
        let (index, _) = st.side_begin();
        (index, std::iter::from_fn(|| st.side_next(1 << 20)).flatten().collect())
    }

    /// One whole file of each kind but a side part: its local path, S3 key and bytes.
    fn one_of_each() -> Vec<(String, String, Vec<u8>)> {
        let block = FileId::of(G, LogIndex(5), b"a block file");
        let object = |kind, index, bytes| (local_path(G, kind, LogIndex(index)), object_key(G, kind, LogIndex(index)), bytes);
        let whole = snapshots(1).remove(0);
        vec![
            (block.key(), block.key(), b"a block file".to_vec()),
            object(Kind::Warm, 3, sealed(b"records")),
            object(Kind::Snap, 4, whole.clone()),
            object(Kind::Base, 4, whole),
        ]
    }

    #[test]
    fn only_files_the_engine_reads_again_are_healed() {
        for (path, ..) in one_of_each() {
            assert_eq!(group_of(&path), Some(G), "{path}");
        }
        for path in ["log/1/00000000000000000001.log", "fetch/7", "warm/1/../../x.seg", "warm/1/3.seg", "runs/1/x.blk", ""] {
            assert_eq!(group_of(path), None, "{path}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_damaged_file_is_replaced_by_the_stores_copy() {
        let d = Dir::new("replace").await;
        for (path, key, bytes) in one_of_each() {
            let stores = stores();
            // Whole, or gone: nothing to do, whatever S3 holds.
            stores[1].insert(&key, bytes.clone());
            assert_eq!(heal::<Files, _>(&stores, &d.0, &path).await, Ok(false), "{path}: not here");
            d.put(&path, &bytes);
            assert_eq!(heal::<Files, _>(&stores, &d.0, &path).await, Ok(false), "{path}: whole");
            // Damaged, and cut short: the first intact copy takes its place.
            stores[0].insert(&key, flipped(&bytes));
            for bad in [flipped(&bytes), bytes[..bytes.len() / 2].to_vec()] {
                d.put(&path, &bad);
                assert_eq!(heal::<Files, _>(&stores, &d.0, &path).await, Ok(true), "{path}");
                assert_eq!(d.get(&path), bytes, "{path}");
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_damaged_file_without_a_copy_stays_and_says_so() {
        let d = Dir::new("nocopy").await;
        for (path, _, bytes) in one_of_each() {
            d.put(&path, &flipped(&bytes));
            assert!(heal::<Files, _>(&stores(), &d.0, &path).await.is_err(), "{path}");
            assert_eq!(d.get(&path), flipped(&bytes), "{path}: kept");
        }
    }

    /// A base merged for a fetch is not stored: it is merged again, from a
    /// chain that ends where it did.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_damaged_base_is_merged_again_from_the_chain() {
        let d = Dir::new("remerge").await;
        let stores = stores();
        let files = snapshots(3);
        for (i, bytes) in (1..).zip(&files).filter(|(i, _)| *i != 2) {
            stores[1].insert(&object_key(G, Kind::Snap, LogIndex(i)), bytes.clone());
        }
        let base = |i| local_path(G, Kind::Base, LogIndex(i));
        for i in [1, 2] {
            d.put(&base(i), b"damaged");
        }
        assert_eq!(heal::<Files, _>(&stores, &d.0, &base(1)).await, Ok(true));
        assert!(snapshot_is_whole::<Files>(&d.0, &base(1)).await);
        assert!(heal::<Files, _>(&stores, &d.0, &base(2)).await.is_err(), "no snapshot ends there");
        assert_eq!(d.get(&base(2)), b"damaged");
    }

    /// A side part is read again by its upload only, which found it in no
    /// store: it is whole, or there is no copy.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_damaged_side_part_has_no_copy() {
        let d = Dir::new("side").await;
        let (index, part) = side_part();
        let rel = local_path(G, Kind::Sec, index);
        assert_eq!(group_of(&rel), Some(G));
        d.put(&rel, &part);
        assert_eq!(heal::<Files, _>(&stores(), &d.0, &rel).await, Ok(false));
        d.put(&rel, &flipped(&part));
        assert!(heal::<Files, _>(&stores(), &d.0, &rel).await.is_err());
    }

    /// A damaged local side part is replaced from whichever store holds an
    /// intact copy (e.g. `home_s3` already verified it before `backup_s3`'s
    /// upload failed on local disk corruption), and a copy damaged in the
    /// store reports `FetchFailed::Damaged` naming its S3 key.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_damaged_side_part_is_replaced_by_the_stores_copy() {
        let d = Dir::new("side-heal").await;
        let (index, part) = side_part();
        let rel = local_path(G, Kind::Sec, index);
        let key = crate::files::side_key(G, index, LogTime(9));

        // Intact in store 0 (`home_s3`), absent in store 1 (`backup_s3`):
        // local corruption (bitflip and truncation) heals from store 0.
        let stores = stores();
        stores[0].insert(&key, part.clone());
        for bad in [flipped(&part), part[..part.len() / 2].to_vec()] {
            d.put(&rel, &bad);
            assert_eq!(heal::<Files, _>(&stores, &d.0, &rel).await, Ok(true));
            assert_eq!(d.get(&rel), part);
        }

        // Damaged in store 0, intact in store 1: heals from store 1.
        stores[0].damage(&key);
        stores[1].insert(&key, part.clone());
        d.put(&rel, &flipped(&part));
        assert_eq!(heal::<Files, _>(&stores, &d.0, &rel).await, Ok(true));
        assert_eq!(d.get(&rel), part);

        // Damaged in store 0, absent in store 1: returns `Damaged` naming `key`.
        stores[1].remove(&key);
        d.put(&rel, &flipped(&part));
        let failed = heal::<Files, _>(&stores, &d.0, &rel).await.unwrap_err();
        assert_eq!(Gap::of(G, &failed), Some(Gap { group: G, damaged: Some(key) }), "{failed}");
    }

    /// A store lost everything of a group: it gets back what is whole here,
    /// and nothing else.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_store_that_lost_files_gets_them_again() {
        let d = Dir::new("again").await;
        let files = one_of_each();
        for (path, _, bytes) in &files {
            d.put(path, bytes);
        }
        // Not to go: the segment still open, damaged files and another
        // group's files. A dead block goes (another group's key may need it).
        let (dead, hurt) = (FileId::of(G, LogIndex(6), b"dead"), FileId::of(G, LogIndex(7), b"hurt"));
        d.put(&dead.key(), b"dead");
        d.put(&hurt.key(), b"hurT");
        d.put(&local_path(G, Kind::Warm, LogIndex(5)), &flipped(&sealed(b"more records")));
        d.put(&local_path(G, Kind::Warm, LogIndex(9)), b"open");
        d.put(&local_path(G, Kind::Snap, LogIndex(8)), &flipped(&files[2].2));
        d.put(&local_path(GroupId(2), Kind::Snap, LogIndex(4)), &files[2].2);
        let stores = stores();
        // The second store still has the block.
        stores[1].insert(&files[0].1, files[0].2.clone());
        assert_eq!(store_again::<Files, _>(&stores, &d.0, G, B, &SLOTS).await, Ok(9));
        for s in &stores {
            let mut want: Vec<String> = files.iter().map(|(_, key, _)| key.clone()).chain([dead.key()]).collect();
            want.sort();
            let mut got = s.keys();
            got.sort();
            assert_eq!(got, want);
            assert!(files.iter().all(|(_, key, bytes)| s.get(key).as_ref() == Some(bytes)));
        }
        assert_eq!(store_again::<Files, _>(&stores, &d.0, G, B, &SLOTS).await, Ok(0), "nothing is missing now");
    }

    /// A store damaged an object: the member that has the file whole puts it
    /// in its place, and whoever needs it gets it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_damaged_object_is_replaced_by_a_members_file() {
        let (here, other) = (Dir::new("mend").await, Dir::new("mendother").await);
        let mut files = one_of_each();
        let (index, part) = side_part();
        files.push((local_path(G, Kind::Sec, index), crate::files::side_key(G, index, LogTime(9)), part));
        for (path, key, bytes) in files {
            let stores = vec![stores().remove(0)];
            stores[0].insert(&key, bytes.clone());
            stores[0].damage(&key);
            let job = |request| crate::core::FetchJob { request, keys: vec![key.clone()], expect: None, base: None, side: None };
            let failed = jobs::fetch(&stores, &other.0, &job(1)).await.unwrap_err();
            assert_eq!(Gap::of(G, &failed), Some(Gap { group: G, damaged: Some(key.clone()) }), "{failed}");
            assert_eq!(replace_damaged::<Files, _>(&stores, &here.0, G, &key, &SLOTS).await, Ok(0), "{path}: not here");
            here.put(&path, &flipped(&bytes));
            assert_eq!(replace_damaged::<Files, _>(&stores, &here.0, G, &key, &SLOTS).await, Ok(0), "{path}: damaged here");
            here.put(&path, &bytes);
            assert_eq!(replace_damaged::<Files, _>(&stores, &here.0, G, &key, &SLOTS).await, Ok(1), "{path}");
            assert_eq!(replace_damaged::<Files, _>(&stores, &here.0, G, &key, &SLOTS).await, Ok(0), "{path}: whole now");
            assert_eq!(stores[0].get(&key), Some(bytes.clone()));
            assert_eq!(jobs::fetch(&stores, &other.0, &job(2)).await, Ok(("fetch/2".into(), None)));
            assert_eq!(other.get("fetch/2"), bytes);
        }
    }

    /// What a member holds under the same name is no copy of the object if it
    /// is not what the uploader sent, and a store that fails is an error.
    #[tokio::test(flavor = "multi_thread")]
    async fn only_the_same_file_replaces_a_damaged_object() {
        let d = Dir::new("mendsame").await;
        let stores = vec![stores().remove(0)];
        let (path, key, _) = one_of_each().remove(1);
        stores[0].insert(&key, sealed(b"other records"));
        stores[0].damage(&key);
        let was = stores[0].get(&key);
        d.put(&path, &sealed(b"records"));
        assert_eq!(replace_damaged::<Files, _>(&stores, &d.0, G, &key, &SLOTS).await, Ok(0));
        assert_eq!(stores[0].get(&key), was);
        assert_eq!(replace_damaged::<Files, _>(&stores, &d.0, G, "dc1/1/warm/x", &SLOTS).await.unwrap_err(), "dc1/1/warm/x is no file of group 1");
        d.put(&path, &sealed(b"other records"));
        *crate::store::lock(&stores[0].fail_puts) = 1;
        assert!(replace_damaged::<Files, _>(&stores, &d.0, G, &key, &SLOTS).await.unwrap_err().contains("injected put"));
        *crate::store::lock(&stores[0].fail_gets) = 1;
        assert!(replace_damaged::<Files, _>(&stores, &d.0, G, &key, &SLOTS).await.unwrap_err().contains("injected get"));
        assert_eq!(replace_damaged::<Files, _>(&stores, &d.0, G, &key, &SLOTS).await, Ok(1));
    }

    /// Damaged here and in the store: the failure names the object, so that
    /// a member that has the file whole mends it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_file_damaged_here_and_in_the_store_names_the_object() {
        let d = Dir::new("both").await;
        for (path, key, bytes) in one_of_each() {
            let stores = stores();
            stores[0].insert(&key, bytes.clone());
            stores[0].damage(&key);
            d.put(&path, &flipped(&bytes));
            let failed = heal::<Files, _>(&stores, &d.0, &path).await.unwrap_err();
            let gap = Gap { group: G, damaged: Some(key) };
            assert_eq!(Gap::of(G, &failed).as_ref(), Some(&gap), "{failed}");
            assert_eq!(heal_into::<Files, _>(&stores, &d.0, path, &mut Vec::new()).await, Some(gap));
        }
    }

    /// The stores lost a snapshot and its side part, and only the snapshot
    /// is here: without the part it does not go, or a restore would find it
    /// and no part. With the part in the store it does.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_snapshot_whose_side_part_is_lost_is_not_stored_again() {
        let d = Dir::new("lostside").await;
        let mut st = plinth_kvtest::State::new(G, DcId(1), &plinth_core::config::Tune::default());
        let now = LogTime(crate::store::unix_ms().unwrap());
        st.apply(LogIndex(8), 1, now, &[], &mut plinth_state::Effects::default());
        st.snapshot_begin().unwrap();
        d.put(&local_path(G, Kind::Snap, LogIndex(8)), &std::iter::from_fn(|| st.snapshot_next(1 << 20)).flatten().collect::<Vec<u8>>());
        let stores = stores();
        let part = crate::files::side_key(G, LogIndex(8), now);
        stores[1].insert(&part, b"part".to_vec());
        assert_eq!(store_again::<Files, _>(&stores, &d.0, G, B, &SLOTS).await, Ok(1));
        assert_eq!(stores[0].keys(), Vec::<String>::new());
        let mut got = stores[1].keys();
        got.sort();
        assert_eq!(got, [part, object_key(G, Kind::Snap, LogIndex(8))]);
    }

    /// The engine left a group: what a store lost of its history and is
    /// whole here goes there first. A store that fails keeps the files.
    #[tokio::test(flavor = "multi_thread")]
    async fn history_is_in_every_store_before_an_engine_removes_it() {
        let d = Dir::new("history").await;
        let block = FileId::of(G, LogIndex(6), b"block");
        let segment = |index: u64| (local_path(G, Kind::Warm, LogIndex(index)), object_key(G, Kind::Warm, LogIndex(index)));
        d.put(&block.key(), b"block");
        d.put(&segment(3).0, &sealed(b"records"));
        d.put(&segment(5).0, &flipped(&sealed(b"damaged")));
        d.put(&segment(9).0, b"open");
        d.put(&local_path(G, Kind::Snap, LogIndex(8)), b"no history");
        let stores = stores();
        stores[1].insert(&block.key(), b"block".to_vec());
        assert_eq!(store_history::<Files, _>(&stores, &d.0, G, B, &SLOTS).await, Ok(3));
        for s in &stores {
            let mut got = s.keys();
            got.sort();
            assert_eq!(got, [segment(3).1, block.key()]);
        }
        assert_eq!(store_history::<Files, _>(&stores, &d.0, G, B, &SLOTS).await, Ok(0));
        assert_eq!(store_history::<Files, _>(&stores, &d.0, GroupId(2), B, &SLOTS).await, Ok(0), "no file here");
    }

    /// The process had no file descriptor left, or the disk failed: a
    /// directory that could not be listed counted as empty, so everything was
    /// said to be stored, and the engine removed the last copies.
    #[tokio::test(flavor = "multi_thread")]
    async fn files_that_cannot_be_listed_are_not_said_to_be_stored() {
        for unread in ["snap", "warm", "runs"] {
            let d = Dir::new(&format!("unread-{unread}")).await;
            d.put(&format!("{unread}/1"), b"not a directory");
            let e = store_history::<Files, _>(&stores(), &d.0, G, B, &SLOTS).await.unwrap_err();
            assert!(e.contains(&format!("{unread}/1")), "{e}");
            assert!(store_again::<Files, _>(&stores(), &d.0, G, B, &SLOTS).await.is_err());
        }
    }

    /// A process without a free descriptor took every file it could not open
    /// for damaged, and fetched it again.
    #[test]
    fn an_error_of_the_process_is_no_damage() {
        for (code, of_the_process) in [(24, true), (23, true), (12, true), (EIO, false), (13, false)] {
            assert_eq!(not_of_the_file(&std::io::Error::from_raw_os_error(code)), of_the_process, "{code}");
        }
    }

    /// The stores keep every segment and block file for good: to list them all
    /// takes minutes and gigabytes for a group that is a year old.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_group_that_leaves_is_listed_only_around_the_files_here() {
        let d = Dir::new("leaves").await;
        let store = MemStore::new(DcId(1));
        let block = |gen| FileId::of(G, LogIndex(gen), b"block").key();
        let segment = |index: u64| (local_path(G, Kind::Warm, LogIndex(index)), object_key(G, Kind::Warm, LogIndex(index)));
        let lost = [block(19_990), segment(19_991).1];
        for key in (1..=20_000).flat_map(|n| [block(n), segment(n).1]).filter(|key| !lost.contains(key)) {
            store.insert(&key, b"block".to_vec());
        }
        [19_990, 20_000].iter().for_each(|gen| d.put(&block(*gen), b"block"));
        [19_991, 20_000].iter().for_each(|index| d.put(&segment(*index).0, &sealed(b"records")));
        let stores = [Arc::new(store)];
        assert_eq!(store_history::<Files, _>(&stores, &d.0, G, B, &SLOTS).await, Ok(2));
        assert!(lost.iter().all(|key| stores[0].keys().contains(key)));
        let lists = *crate::store::lock(&stores[0].lists);
        assert!(lists <= 4, "{lists} pages");
    }

    /// The start-up sweep reads a file's CRC from the file itself: a damaged
    /// snapshot would be stored for good, as nothing there is overwritten.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_damaged_snapshot_is_never_swept() {
        let d = Dir::new("sweep").await;
        let whole = snapshots(1).remove(0);
        d.put(&local_path(G, Kind::Snap, LogIndex(4)), &flipped(&whole));
        d.put(&local_path(G, Kind::Base, LogIndex(5)), &flipped(&whole));
        d.put(&local_path(G, Kind::Snap, LogIndex(6)), &whole);
        let stores = vec![Arc::new(MemStore::new(DcId(1)))];
        assert_eq!(jobs::upload_sweep::<Files, _>(&stores, &d.0, B, &SLOTS).await, 1);
        assert_eq!(stores[0].keys(), vec![object_key(G, Kind::Snap, LogIndex(6))]);
    }

    /// A merge that meets a damaged delta fails until the file is healed.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_merge_goes_on_once_its_snapshots_are_healed() {
        let d = Dir::new("merge").await;
        let stores = stores();
        let files = snapshots(3);
        for (i, bytes) in (1..).zip(&files) {
            d.put(&local_path(G, Kind::Snap, LogIndex(i)), if i == 2 { flipped(bytes) } else { bytes.clone() }.as_slice());
            stores[0].insert(&object_key(G, Kind::Snap, LogIndex(i)), bytes.clone());
        }
        let merge = || merge_group(&d.0, G, LogIndex(3), 1, 0, false);
        assert!(merge().is_err());
        assert_eq!(heal_snapshots::<Files, _>(&stores, &d.0, G).await, vec![local_path(G, Kind::Snap, LogIndex(2))]);
        assert_eq!(merge(), Ok(Some(LogIndex(3))));
    }

    /// A reindex job that cannot build a key has the files it read checked.
    /// Those that no store has are asked from the members of their groups:
    /// no read may ever come to ask for them.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reindex_heals_the_files_it_failed_on() {
        let d = Dir::new("reindex").await;
        let stores = stores();
        let (hurt, fine) = (LogIndex(3), LogIndex(4));
        let bytes = sealed(b"no run at all, whatever the reader takes it for");
        let other = GroupId(G.0 + 1);
        for (group, seg) in [(G, hurt), (G, fine), (other, fine)] {
            stores[0].insert(&object_key(group, Kind::Warm, seg), bytes.clone());
        }
        d.put(&local_path(G, Kind::Warm, hurt), &flipped(&bytes));
        d.put(&local_path(G, Kind::Warm, fine), &bytes);
        let run = |group, seg| RunRef { file: RunFile::Warm { group, seg }, offset: 0, len: 24 };
        let since = plinth_core::LogTime(0);
        let limits = plinth_core::control::BlockLimits { head_max: 4096, page_max: 1024, pts_since: since, rid_since: since, act_since: since, compress: true };
        let job = async |runs: &[RunRef]| {
            let keys = [(Key::new(7, 1), runs.to_vec())];
            let job = Reindex { group: G, gen: LogIndex(9), limits, drain: &[], jobs: &keys, carry: &[] };
            let mut unread = Unread::default();
            assert!(reindex::<Files, _>(&stores, &d.0, &job, B, &SLOTS, &mut unread).await.is_err());
            (unread.replaced, unread.lost.into_iter().collect::<Vec<_>>())
        };
        let path = local_path(G, Kind::Warm, hurt);
        assert_eq!(job(&[run(G, hurt), run(G, fine)]).await, (vec![path.clone()], vec![]));
        assert_eq!(d.get(&path), bytes);
        // Damaged here, and the stores lost it.
        d.put(&path, &flipped(&bytes));
        stores[0].delete(&object_key(G, Kind::Warm, hurt)).await.unwrap();
        assert_eq!(job(&[run(G, hurt)]).await, (vec![], vec![Gap::lost(G)]));
        // Another group's, which was never here: downloaded, then lost too.
        assert_eq!(job(&[run(other, fine)]).await, (vec![], vec![]));
        stores[0].delete(&object_key(other, Kind::Warm, fine)).await.unwrap();
        assert_eq!(job(&[run(other, fine)]).await, (vec![], vec![Gap::lost(other)]));
    }
}
