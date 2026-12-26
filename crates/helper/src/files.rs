//! File and object naming, and the safe
//! way to put a file on the engine's disk.
//!
//! The engine must never see a partial file: every file the helper writes
//! under the data directory is written into `helper-tmp/`, which the
//! engine never lists, synced, renamed to its final path, and the parent
//! directory is synced.

use plinth_directory::keys::unit_name;
use plinth_core::{GroupId, LogIndex, LogTime, MoveUnit};
use plinth_state::segment::{SegmentEnd, TRAILER_BYTES};
use std::path::{Path, PathBuf};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Directory for files being written, relative to the data directory.
pub const TMP_DIR: &str = "helper-tmp";

/// What an S3 object of a group holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    /// A snapshot delta.
    Snap,
    /// A merged snapshot base.
    Base,
    /// A warm segment.
    Warm,
    /// The side part of a snapshot (per-key side state).
    /// Its S3 key also carries the snapshot's log time (`side_key`).
    Sec,
}

impl Kind {
    /// The kind's name in S3 keys.
    pub fn name(self) -> &'static str {
        match self {
            Kind::Snap => "snap",
            Kind::Base => "base",
            Kind::Warm => "warm",
            Kind::Sec => "sec",
        }
    }
}

/// S3 key `<dc>/<group>/<kind>/<index:020>`, the DC the group's id
/// names: one key per object, in whichever store holds it.
pub fn object_key(group: GroupId, kind: Kind, index: LogIndex) -> String {
    format!("{}{:020}", object_prefix(group, kind), index.0)
}

/// S3 prefix of one kind of a group's objects.
pub fn object_prefix(group: GroupId, kind: Kind) -> String {
    format!("{}/{}/{}/", group.0 >> GroupId::DC_SHIFT, group.0, kind.name())
}

/// The index of an object key under `prefix`.
pub fn parse_object_key(prefix: &str, key: &str) -> Option<LogIndex> {
    let rest = key.strip_prefix(prefix)?;
    if rest.len() != 20 || !rest.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    rest.parse().ok().map(LogIndex)
}

/// S3 key of a move export without its contents (`Core::upload_key`):
/// `move/<group>/<unit>/<epoch>`. The group is the one whose old snapshots
/// it is deleted with (`jobs::prune_stored`): the importing one wherever
/// that reads it.
pub fn export_key(group: GroupId, unit: MoveUnit, epoch: u64) -> String {
    format!("{}{}/{epoch}", export_prefix(group), unit_name(unit))
}

/// S3 prefix of every export kept for `group`.
pub fn export_prefix(group: GroupId) -> String {
    format!("move/{}/", group.0)
}

/// Local path (relative) of a group's file of `kind` at `index`.
pub fn local_path(group: GroupId, kind: Kind, index: LogIndex) -> String {
    match kind {
        Kind::Snap => format!("snap/{}/{:020}.snap", group.0, index.0),
        Kind::Base => format!("snap/{}/{:020}.base", group.0, index.0),
        Kind::Warm => format!("warm/{}/{:020}.seg", group.0, index.0),
        Kind::Sec => format!("snap/{}/{:020}.sec", group.0, index.0),
    }
}

/// S3 key of the side part of the snapshot at `index` (log time
/// `time`): `<dc>/<group>/sec/<index:020>-<time:020>`. The time lets the
/// helper delete old parts by listing alone.
pub fn side_key(group: GroupId, index: LogIndex, time: LogTime) -> String {
    format!("{}{:020}", side_index_prefix(group, index), time.0)
}

/// The prefix of the side part keys of the snapshot at `index`.
pub fn side_index_prefix(group: GroupId, index: LogIndex) -> String {
    format!("{}{:020}-", object_prefix(group, Kind::Sec), index.0)
}

/// The index and log time of a side part key under `prefix`
/// (`object_prefix(Kind::Sec)`).
pub fn parse_side_key(prefix: &str, key: &str) -> Option<(LogIndex, LogTime)> {
    let (index, time) = key.strip_prefix(prefix)?.split_once('-')?;
    let digits = |s: &str| s.len() == 20 && s.bytes().all(|b| b.is_ascii_digit());
    if !digits(index) || !digits(time) {
        return None;
    }
    Some((LogIndex(index.parse().ok()?), LogTime(time.parse().ok()?)))
}

/// Parse a snapshot directory entry: `<index:020>.snap` or `.base`.
pub fn parse_snap_name(name: &str) -> Option<(Kind, LogIndex)> {
    let (stem, ext) = name.split_once('.')?;
    let kind = match ext {
        "snap" => Kind::Snap,
        "base" => Kind::Base,
        "sec" => Kind::Sec,
        _ => return None,
    };
    if stem.len() != 20 || !stem.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some((kind, LogIndex(stem.parse().ok()?)))
}

/// Parse a warm directory entry: `<index:020>.seg`.
pub fn parse_warm_name(name: &str) -> Option<LogIndex> {
    let stem = name.strip_suffix(".seg")?;
    if stem.len() != 20 || !stem.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    stem.parse().ok().map(LogIndex)
}

/// True for a relative path with no `..`, no empty or `.` parts and not
/// absolute. Paths from the engine are checked before use.
pub fn safe_relative(path: &str) -> bool {
    !path.is_empty() && !path.starts_with('/') && path.split('/').all(|c| !c.is_empty() && c != "." && c != "..")
}

/// `data_dir/rel`, or an error if `rel` is not a safe relative path.
pub fn resolve(data_dir: &str, rel: &str) -> Result<PathBuf, String> {
    if safe_relative(rel) {
        Ok(Path::new(data_dir).join(rel))
    } else {
        Err(format!("unsafe path {rel:?}"))
    }
}

/// Length and CRC32C of a file, read in chunks.
pub async fn file_crc(path: &Path) -> std::io::Result<(u64, u32)> {
    let mut f = tokio::fs::File::open(path).await?;
    let mut buf = vec![0u8; 1 << 20];
    let (mut len, mut crc) = (0u64, 0u32);
    loop {
        let n = f.read(&mut buf).await?;
        if n == 0 {
            return Ok((len, crc));
        }
        crc = crc32c::crc32c_append(crc, &buf[..n]);
        len += n as u64;
    }
}

/// A complete closed warm segment ([`closed_segment`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClosedSegment {
    /// What its trailer states.
    pub end: SegmentEnd,
    /// Length of the whole file.
    pub len: u64,
    /// CRC32C of the whole file (what an upload is verified by).
    pub crc: u32,
}

/// The warm segment at `path` if it is a complete closed segment:
/// `plinth_state::segment::trailer` on its last bytes, then the CRC32C of
/// everything before the trailer against the one it states (the check
/// `segment::closed` makes, streamed so a 256 MiB segment is not read into
/// memory). The whole file's CRC comes from the same pass. `None` for an
/// open or partial segment (a crashed leader's): it must never be uploaded
/// or served.
pub async fn closed_segment(path: &Path) -> std::io::Result<Option<ClosedSegment>> {
    use tokio::io::AsyncSeekExt;
    let mut f = tokio::fs::File::open(path).await?;
    let len = f.metadata().await?.len();
    let Some(body) = len.checked_sub(TRAILER_BYTES as u64) else { return Ok(None) };
    f.seek(std::io::SeekFrom::Start(body)).await?;
    let mut tail = vec![0u8; TRAILER_BYTES];
    f.read_exact(&mut tail).await?;
    let Some(end) = plinth_state::segment::trailer(&tail, len) else { return Ok(None) };
    f.seek(std::io::SeekFrom::Start(0)).await?;
    let mut buf = vec![0u8; 1 << 20];
    let (mut left, mut crc) = (body, 0u32);
    while left > 0 {
        let want = usize::try_from(left).unwrap_or(usize::MAX).min(buf.len());
        let n = f.read(&mut buf[..want]).await?;
        if n == 0 {
            return Ok(None);
        }
        crc = crc32c::crc32c_append(crc, &buf[..n]);
        left -= n as u64;
    }
    // Same rule as `segment::closed`: a segment holds at least its header.
    let whole = crc32c::crc32c_append(crc, &tail);
    Ok((crc == end.crc && end.records >= 1).then_some(ClosedSegment { end, len, crc: whole }))
}

/// A fresh temp path under the data directory (unique within the process).
pub fn tmp_path(data_dir: &str, label: &str) -> PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let label: String = label.chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '_' }).collect();
    Path::new(data_dir).join(TMP_DIR).join(format!("{}-{n}-{label}", std::process::id()))
}

/// Write `bytes` to a new file at `path`, synced.
pub async fn write_synced(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let mut f = tokio::fs::File::create(path).await?;
    f.write_all(bytes).await?;
    sync_written(f).await
}

/// fsync a file that was just written. tokio's `sync_all` alone does not say
/// that the last write failed, as on a full disk: only a flush does.
pub async fn sync_written(mut f: tokio::fs::File) -> std::io::Result<()> {
    f.flush().await?;
    f.sync_all().await
}

/// fsync a directory, so a rename or create in it survives a crash.
pub async fn sync_dir(dir: &Path) -> std::io::Result<()> {
    tokio::fs::File::open(dir).await?.sync_all().await
}

/// Make the synced temp file `tmp` appear at `data_dir/rel`, durably.
pub async fn publish(tmp: &Path, data_dir: &str, rel: &str) -> Result<(), String> {
    let dest = resolve(data_dir, rel)?;
    let parent = dest.parent().ok_or_else(|| format!("no parent for {rel}"))?.to_path_buf();
    tokio::fs::create_dir_all(&parent).await.map_err(|e| format!("mkdir {}: {e}", parent.display()))?;
    tokio::fs::rename(tmp, &dest).await.map_err(|e| format!("rename to {rel}: {e}"))?;
    sync_dir(&parent).await.map_err(|e| format!("sync dir {}: {e}", parent.display()))
}

/// Make sure the temp directory exists and drop leftovers of a crash.
pub async fn reset_tmp(data_dir: &str) -> std::io::Result<()> {
    let dir = Path::new(data_dir).join(TMP_DIR);
    if tokio::fs::metadata(&dir).await.is_ok() {
        tokio::fs::remove_dir_all(&dir).await?;
    }
    tokio::fs::create_dir_all(&dir).await
}

/// Test support: `body` closed with a valid segment trailer, built as
/// `plinth_state::warm` does (a framed record: length, CRC32C, payload of
/// tag 23, `MSWE`, version 7, body length, records, body CRC; all little
/// endian). A format change shows up as a failing `closed_segment` test.
#[cfg(any(test, feature = "testkit"))]
pub(crate) fn sealed(body: &[u8]) -> Vec<u8> {
    let end = plinth_state::segment::SegmentEnd { len: body.len() as u64, records: 1, crc: crc32c::crc32c(body) };
    [body, &plinth_state::segment::trailer_record(&end)].concat()
}

/// Test support: true in a process whose files take no byte, as on a full
/// disk. In any other the test `name`, which asks, runs once more in such a
/// process, where it has to pass.
#[cfg(test)]
pub(crate) fn without_room(name: &str) -> bool {
    const LIMITED: &str = "PLINTH_TEST_WITHOUT_ROOM";
    if std::env::var_os(LIMITED).is_some() {
        return true;
    }
    // Ignored, the signal of the limit leaves the write an error.
    let script = "trap '' XFSZ && ulimit -f 0 && exec \"$0\" --exact \"$1\"";
    let run = std::process::Command::new("sh").args(["-c", script]).arg(std::env::current_exe().unwrap()).arg(name).env(LIMITED, "1").output().unwrap();
    let said = [run.stdout, run.stderr].concat();
    let said = String::from_utf8_lossy(&said);
    assert!(run.status.success() && said.contains("1 passed"), "without room: {said}");
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::{Key, VShardId};

    /// Groups 7 and 2 of DC 1: keys and paths name the whole id.
    const G7: GroupId = GroupId(1 << GroupId::DC_SHIFT | 7);
    const G2: GroupId = GroupId(1 << GroupId::DC_SHIFT | 2);

    #[tokio::test]
    async fn closed_segments_need_a_valid_trailer_and_crc() {
        let dir = std::env::temp_dir().join(format!("plinth-files-seg-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = |name: &str, bytes: &[u8]| {
            let p = dir.join(name);
            std::fs::write(&p, bytes).unwrap();
            p
        };
        let body = vec![7u8; (1 << 20) + 5]; // past one read buffer
        let whole = sealed(&body);
        assert_eq!(whole.len(), body.len() + TRAILER_BYTES);
        let c = closed_segment(&file("ok", &whole)).await.unwrap().unwrap();
        assert_eq!((c.end.len, c.end.crc), (body.len() as u64, crc32c::crc32c(&body)));
        // The whole file's length and CRC from the same pass.
        assert_eq!((c.len, c.crc), (whole.len() as u64, crc32c::crc32c(&whole)));
        // The same as the state's own full check.
        assert_eq!(plinth_state::segment::closed(&whole), Some(c.end));
        // Open (no trailer), cut short, grown, changed, tiny: not closed.
        assert_eq!(closed_segment(&file("open", &body)).await.unwrap(), None);
        assert_eq!(closed_segment(&file("cut", &whole[..whole.len() - 1])).await.unwrap(), None);
        let mut grown = whole.clone();
        grown.push(0);
        assert_eq!(closed_segment(&file("grown", &grown)).await.unwrap(), None);
        let mut changed = whole.clone();
        changed[3] ^= 1;
        assert_eq!(closed_segment(&file("changed", &changed)).await.unwrap(), None);
        assert_eq!(closed_segment(&file("tiny", b"x")).await.unwrap(), None);
        assert!(closed_segment(&dir.join("missing")).await.is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn object_keys_round_trip() {
        let k = object_key(G7, Kind::Warm, LogIndex(42));
        assert_eq!(k, "1/281474976710663/warm/00000000000000000042");
        let p = object_prefix(G7, Kind::Warm);
        assert_eq!(parse_object_key(&p, &k), Some(LogIndex(42)));
        assert_eq!(parse_object_key(&p, "1/281474976710663/warm/42"), None);
        assert_eq!(parse_object_key(&p, "1/281474976710663/warm/0000000000000000004x"), None);
        assert_eq!(parse_object_key(&p, "1/281474976710664/warm/00000000000000000042"), None);
    }

    #[test]
    fn export_keys() {
        assert_eq!(export_key(GroupId(2), MoveUnit::VShard(VShardId(3)), 9), "move/2/v3/9");
        assert_eq!(export_key(GroupId(2), MoveUnit::Key(Key::new(0, 5)), 9), "move/2/u5/9");
    }

    #[test]
    fn local_paths_and_names() {
        assert_eq!(local_path(G2, Kind::Snap, LogIndex(5)), "snap/281474976710658/00000000000000000005.snap");
        assert_eq!(local_path(G2, Kind::Base, LogIndex(5)), "snap/281474976710658/00000000000000000005.base");
        assert_eq!(local_path(G2, Kind::Warm, LogIndex(5)), "warm/281474976710658/00000000000000000005.seg");
        assert_eq!(parse_snap_name("00000000000000000005.snap"), Some((Kind::Snap, LogIndex(5))));
        assert_eq!(parse_snap_name("00000000000000000005.base"), Some((Kind::Base, LogIndex(5))));
        assert_eq!(parse_snap_name("00000000000000000005.sec"), Some((Kind::Sec, LogIndex(5))));
        assert_eq!(local_path(G2, Kind::Sec, LogIndex(5)), "snap/281474976710658/00000000000000000005.sec");
        let k = side_key(G7, LogIndex(5), LogTime(9));
        assert_eq!(k, "1/281474976710663/sec/00000000000000000005-00000000000000000009");
        assert!(k.starts_with(&side_index_prefix(G7, LogIndex(5))));
        let p = object_prefix(G7, Kind::Sec);
        assert_eq!(parse_side_key(&p, &k), Some((LogIndex(5), LogTime(9))));
        assert_eq!(parse_side_key(&p, "1/281474976710663/sec/00000000000000000005"), None);
        assert_eq!(parse_side_key(&p, "1/281474976710663/sec/0000000000000000000x-00000000000000000009"), None);
        assert_eq!(parse_snap_name("5.snap"), None);
        assert_eq!(parse_snap_name("00000000000000000005.tmp"), None);
        assert_eq!(parse_snap_name("nodot"), None);
        assert_eq!(parse_warm_name("00000000000000000009.seg"), Some(LogIndex(9)));
        assert_eq!(parse_warm_name("9.seg"), None);
        assert_eq!(parse_warm_name("00000000000000000009.snap"), None);
    }

    #[test]
    fn unsafe_paths_are_refused() {
        assert!(safe_relative("snap/1/x.snap"));
        for p in ["", "/etc/passwd", "../x", "a/../b", "a//b", "./a"] {
            assert!(!safe_relative(p), "{p}");
            assert!(resolve("/data", p).is_err());
        }
        assert_eq!(resolve("/data", "a/b").unwrap(), PathBuf::from("/data/a/b"));
    }

    #[test]
    fn tmp_paths_are_unique_and_tame() {
        let a = tmp_path("/d", "x/../y");
        let b = tmp_path("/d", "x/../y");
        assert_ne!(a, b);
        assert!(a.starts_with("/d/helper-tmp"));
        assert!(!a.to_string_lossy().contains(".."));
    }

    #[tokio::test]
    async fn crc_publish_and_reset() {
        let dir = std::env::temp_dir().join(format!("plinth-files-{}", std::process::id()));
        let data = dir.to_string_lossy().to_string();
        reset_tmp(&data).await.unwrap();
        let tmp = tmp_path(&data, "t");
        tokio::fs::write(&tmp, b"hello").await.unwrap();
        assert_eq!(file_crc(&tmp).await.unwrap(), (5, crc32c::crc32c(b"hello")));
        publish(&tmp, &data, "snap/1/x.snap").await.unwrap();
        assert_eq!(tokio::fs::read(dir.join("snap/1/x.snap")).await.unwrap(), b"hello");
        assert!(publish(&tmp, &data, "../escape").await.is_err());
        reset_tmp(&data).await.unwrap();
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}
