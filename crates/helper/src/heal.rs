//! Files that heal by themselves (docs/DESIGN.md, "Damaged files"):
//! - [`heal`]: check a local file whole, and put S3's copy in its place if
//!   it is damaged;
//! - [`store_again`]: send the stores the files of a group that they lost
//!   and this helper still holds;
//! - [`replace_damaged`]: replace an object that a store damaged;
//! - [`store_history`]: the same before an engine that left a group removes
//!   its files.

use crate::files::{closed_segment, file_crc, local_path, object_key, object_prefix, parse_object_key, parse_side_key, parse_snap_name, parse_warm_name, resolve, tmp_path, Kind};
use crate::jobs::{self, Backoff, FetchFailed, PutRule};
use crate::store::ObjectStore;
use plinth_core::cold::FileId;
use plinth_core::engine::EngineFiles;
use plinth_core::{GroupId, LogIndex};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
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
            FetchFailed::Failed(_) => None,
        }
    }
}

/// The disk could not read the bytes (`errno`).
const EIO: i32 = 5;

/// A file the engine reads again after it wrote it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
        Ok(false) => eprintln!("plinth-helper: ALARM: {rel} is damaged"),
        Err(e) => eprintln!("plinth-helper: ALARM: {rel} is damaged: {e}"),
    }
    let mut last = FetchFailed::Missing("in no store".to_string());
    for store in stores {
        let key = file.key();
        let got = match file {
            LocalFile::Block(id) => jobs::download_verified(store.as_ref(), data_dir, &key, rel, Some((id.len, id.crc))).await,
            LocalFile::Object(_, Kind::Warm, _) => jobs::download_segment(store.as_ref(), data_dir, &key, rel).await,
            // Only its upload asks, and found that no store has it.
            LocalFile::Object(_, Kind::Sec, _) => Ok(false),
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
    for (_, kind, index) in jobs::local_files(data_dir, Some(group)) {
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
        Err(e) => {
            eprintln!("plinth-helper: {rel} not replaced: {e}");
            return group_of(&rel).map(|group| Gap::of(group, &e).unwrap_or(Gap::lost(group)));
        }
    }
    None
}

/// A store lost files of `group` that it had confirmed, or never got them:
/// send every store what it lacks of what is here, after one listing of what
/// it holds. Only whole files go. Returns how many uploads were made.
pub async fn store_again<F: EngineFiles, S: ObjectStore>(
    stores: &[Arc<S>],
    data_dir: &str,
    group: GroupId,
    backoff: Backoff,
    slots: &[Semaphore],
) -> Result<usize, String> {
    let files = jobs::local_files(data_dir, Some(group));
    let blocks = jobs::local_blocks(data_dir, group);
    let (mut lacking, mut n) = (BTreeSet::new(), 0);
    for (store, slots) in stores.iter().zip(slots) {
        let mut held = BTreeSet::new();
        for kind in [Kind::Warm, Kind::Snap, Kind::Base, Kind::Sec] {
            let prefix = object_prefix(group, kind);
            let keys = jobs::list_all(store.as_ref(), &prefix, None).await?;
            held.extend(keys.iter().filter_map(|key| match kind {
                Kind::Sec => parse_side_key(&prefix, key).map(|(index, _)| (kind, index)),
                _ => parse_object_key(&prefix, key).map(|index| (kind, index)),
            }));
        }
        lacking.extend(files.iter().filter(|(_, kind, index)| !held.contains(&(*kind, *index))).copied());
        let keys: BTreeSet<String> = jobs::list_all(store.as_ref(), &format!("runs/{}/", group.0), None).await?.into_iter().collect();
        // Dead ones too: a key that moved to another group may need them.
        for id in blocks.iter().filter(|id| !keys.contains(&id.key())) {
            let key = id.key();
            match jobs::upload_file(store.as_ref(), data_dir, &key, &key, Some((id.len, id.crc)), PutRule::CreateOnly, backoff, slots).await {
                Ok(_) => n += 1,
                Err(e) => eprintln!("plinth-helper: {key} not stored again: {e}"),
            }
        }
    }
    let lacking: Vec<_> = lacking.into_iter().collect();
    let open = jobs::newest_warm(files.into_iter());
    Ok(n + jobs::sweep_files::<F, S>(stores, data_dir, &lacking, &open, backoff, slots).await)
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
    let segments = jobs::local_files(data_dir, Some(group)).into_iter().filter(|(_, kind, _)| *kind == Kind::Warm);
    let blocks = jobs::local_blocks(data_dir, group).into_iter().map(LocalFile::Block);
    let files: Vec<_> = segments.map(|(g, kind, index)| LocalFile::Object(g, kind, index)).chain(blocks).collect();
    let mut n = 0;
    for (store, slots) in stores.iter().zip(slots) {
        let mut held: BTreeSet<String> = BTreeSet::new();
        for prefix in [object_prefix(group, Kind::Warm), format!("runs/{}/", group.0)] {
            held.extend(jobs::list_all(store.as_ref(), &prefix, None).await?);
        }
        for file in files.iter().filter(|f| !held.contains(&f.key())) {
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
            jobs::upload_file(store.as_ref(), data_dir, &rel, &key, Some(sum), PutRule::CreateOnly, backoff, slots).await?;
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
    use plinth_core::{Key, LogTime};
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
        (0..n)
            .map(|_| {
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
        for s in &stores {
            s.insert(&jobs::dead_marker(&dead), Vec::new());
        }
        // The second store still has the block.
        stores[1].insert(&files[0].1, files[0].2.clone());
        assert_eq!(store_again::<Files, _>(&stores, &d.0, G, B, &SLOTS).await, Ok(9));
        for s in &stores {
            let mut want: Vec<String> = files.iter().map(|(_, key, _)| key.clone()).chain([dead.key(), jobs::dead_marker(&dead)]).collect();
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
            let failed = jobs::fetch(&stores, &[], &other.0, &job(1)).await.unwrap_err();
            assert_eq!(Gap::of(G, &failed), Some(Gap { group: G, damaged: Some(key.clone()) }), "{failed}");
            assert_eq!(replace_damaged::<Files, _>(&stores, &here.0, G, &key, &SLOTS).await, Ok(0), "{path}: not here");
            here.put(&path, &flipped(&bytes));
            assert_eq!(replace_damaged::<Files, _>(&stores, &here.0, G, &key, &SLOTS).await, Ok(0), "{path}: damaged here");
            here.put(&path, &bytes);
            assert_eq!(replace_damaged::<Files, _>(&stores, &here.0, G, &key, &SLOTS).await, Ok(1), "{path}");
            assert_eq!(replace_damaged::<Files, _>(&stores, &here.0, G, &key, &SLOTS).await, Ok(0), "{path}: whole now");
            assert_eq!(stores[0].get(&key), Some(bytes.clone()));
            assert_eq!(jobs::fetch(&stores, &[], &other.0, &job(2)).await, Ok(("fetch/2".into(), None)));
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
