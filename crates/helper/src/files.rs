//! File and object naming, and the safe
//! way to put a file on the engine's disk.
//!
//! The engine must never see a partial file: every file the helper writes
//! under the data directory is written into `helper-tmp/`, which the
//! engine never lists, synced, renamed to its final path, and the parent
//! directory is synced.

use plinth_directory::keys::unit_name;
use plinth_core::{DcId, GroupId, LogIndex, LogTime, MoveUnit};
use plinth_state::segment::{SegmentEnd, TRAILER_BYTES, TRAILER_BYTES_1_1};
use std::path::{Path, PathBuf};
use tokio::io::AsyncReadExt;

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
    /// The side part of a snapshot (device key queues).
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

/// S3 key `<dc>/<group>/<kind>/<index:020>`.
pub fn object_key(dc: DcId, group: GroupId, kind: Kind, index: LogIndex) -> String {
    format!("{}{:020}", object_prefix(dc, group, kind), index.0)
}

/// S3 prefix of one kind of a group's objects.
pub fn object_prefix(dc: DcId, group: GroupId, kind: Kind) -> String {
    format!("{}/{}/{}/", dc.0, group.0, kind.name())
}

/// The index of an object key under `prefix`.
pub fn parse_object_key(prefix: &str, key: &str) -> Option<LogIndex> {
    let rest = key.strip_prefix(prefix)?;
    if rest.len() != 20 || !rest.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    rest.parse().ok().map(LogIndex)
}

/// S3 key of a move export: `move/<unit>/<epoch>`.
pub fn export_key(unit: MoveUnit, epoch: u64) -> String {
    format!("{}{epoch}", export_prefix(unit))
}

/// S3 prefix of every export of a unit.
pub fn export_prefix(unit: MoveUnit) -> String {
    format!("move/{}/", unit_name(unit))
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
pub fn side_key(dc: DcId, group: GroupId, index: LogIndex, time: LogTime) -> String {
    format!("{}{:020}", side_index_prefix(dc, group, index), time.0)
}

/// The prefix of the side part keys of the snapshot at `index`.
pub fn side_index_prefix(dc: DcId, group: GroupId, index: LogIndex) -> String {
    format!("{}{:020}-", object_prefix(dc, group, Kind::Sec), index.0)
}

/// The index and log time of a side part key under `prefix`
/// (`object_prefix(.., Kind::Sec)`).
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
    if len < TRAILER_BYTES_1_1 as u64 {
        return Ok(None);
    }
    // Either version's trailer is in the last TRAILER_BYTES.
    let tail_len = len.min(TRAILER_BYTES as u64);
    f.seek(std::io::SeekFrom::Start(len - tail_len)).await?;
    let mut tail = vec![0u8; tail_len as usize];
    f.read_exact(&mut tail).await?;
    let Some(end) = plinth_state::segment::trailer(&tail, len) else { return Ok(None) };
    let body = end.len;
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
    // The tail read may begin before a 1.1 trailer: only the trailer is
    // past the body.
    let whole = crc32c::crc32c_append(crc, &tail[tail.len() - end.size()..]);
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
/// tag 23, `MSWE`, version 7, body length, records, body CRC, the closing
/// entry's index and term; all little endian). A format change shows up
/// as a failing `closed_segment` test.
#[cfg(any(test, feature = "testkit"))]
pub(crate) fn sealed(body: &[u8]) -> Vec<u8> {
    sealed_as(body, Some((1, 1)))
}

/// `sealed`, with the closing entry `closed_by` (index, term), or in
/// plinth 1.1's form (version 6, no entry) if `None`.
#[cfg(any(test, feature = "testkit"))]
pub(crate) fn sealed_as(body: &[u8], closed_by: Option<(u64, u64)>) -> Vec<u8> {
    let mut payload = vec![23u8];
    payload.extend_from_slice(b"MSWE");
    payload.push(if closed_by.is_some() { 7 } else { 6 });
    payload.extend_from_slice(&(body.len() as u64).to_le_bytes());
    payload.extend_from_slice(&1u64.to_le_bytes());
    payload.extend_from_slice(&crc32c::crc32c(body).to_le_bytes());
    if let Some((index, term)) = closed_by {
        payload.extend_from_slice(&index.to_le_bytes());
        payload.extend_from_slice(&term.to_le_bytes());
    }
    let mut out = body.to_vec();
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&crc32c::crc32c(&payload).to_le_bytes());
    out.extend_from_slice(&payload);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::{Key, VShardId};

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
        assert_eq!(c.end.closed_by.map(|m| (m.index.0, m.term)), Some((1, 1)));
        // Plinth 1.1's trailer, 16 bytes shorter: closed too, with no
        // closing entry; the whole file's CRC ends with that trailer.
        let old = sealed_as(&body, None);
        assert_eq!(old.len(), body.len() + TRAILER_BYTES_1_1);
        let c = closed_segment(&file("old", &old)).await.unwrap().unwrap();
        assert_eq!((c.end.len, c.end.closed_by, c.len, c.crc), (body.len() as u64, None, old.len() as u64, crc32c::crc32c(&old)));
        assert_eq!(plinth_state::segment::closed(&old), Some(c.end));
        let short = sealed_as(b"", None);
        assert_eq!(closed_segment(&file("short", &short)).await.unwrap().map(|c| c.len), Some(TRAILER_BYTES_1_1 as u64), "shorter than this version's trailer");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn object_keys_round_trip() {
        let k = object_key(DcId(1), GroupId(7), Kind::Warm, LogIndex(42));
        assert_eq!(k, "1/7/warm/00000000000000000042");
        let p = object_prefix(DcId(1), GroupId(7), Kind::Warm);
        assert_eq!(parse_object_key(&p, &k), Some(LogIndex(42)));
        assert_eq!(parse_object_key(&p, "1/7/warm/42"), None);
        assert_eq!(parse_object_key(&p, "1/7/warm/0000000000000000004x"), None);
        assert_eq!(parse_object_key(&p, "1/8/warm/00000000000000000042"), None);
    }

    #[test]
    fn export_keys() {
        assert_eq!(export_key(MoveUnit::VShard(VShardId(3)), 9), "move/v3/9");
        assert_eq!(export_prefix(MoveUnit::Key(Key::new(0, 5))), "move/u5/");
    }

    #[test]
    fn local_paths_and_names() {
        assert_eq!(local_path(GroupId(2), Kind::Snap, LogIndex(5)), "snap/2/00000000000000000005.snap");
        assert_eq!(local_path(GroupId(2), Kind::Base, LogIndex(5)), "snap/2/00000000000000000005.base");
        assert_eq!(local_path(GroupId(2), Kind::Warm, LogIndex(5)), "warm/2/00000000000000000005.seg");
        assert_eq!(parse_snap_name("00000000000000000005.snap"), Some((Kind::Snap, LogIndex(5))));
        assert_eq!(parse_snap_name("00000000000000000005.base"), Some((Kind::Base, LogIndex(5))));
        assert_eq!(parse_snap_name("00000000000000000005.sec"), Some((Kind::Sec, LogIndex(5))));
        assert_eq!(local_path(GroupId(2), Kind::Sec, LogIndex(5)), "snap/2/00000000000000000005.sec");
        let k = side_key(DcId(1), GroupId(7), LogIndex(5), LogTime(9));
        assert_eq!(k, "1/7/sec/00000000000000000005-00000000000000000009");
        assert!(k.starts_with(&side_index_prefix(DcId(1), GroupId(7), LogIndex(5))));
        let p = object_prefix(DcId(1), GroupId(7), Kind::Sec);
        assert_eq!(parse_side_key(&p, &k), Some((LogIndex(5), LogTime(9))));
        assert_eq!(parse_side_key(&p, "1/7/sec/00000000000000000005"), None);
        assert_eq!(parse_side_key(&p, "1/7/sec/0000000000000000000x-00000000000000000009"), None);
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
