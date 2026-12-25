//! One disk per node id. Raft counts a voter by what it promised before:
//! one that comes back empty under its old id could help elect a leader
//! that lacks committed writes. So a data directory gets a random id at its
//! first start, etcd keeps the id each node started with, and a helper whose
//! directory is another one does not start: an engine without its helper is
//! given no groups.
//!
//! And one helper per disk, so one per node: two would take the node's
//! registration in etcd from each other. The second start ends at the lock.

use crate::coord::{Coord, CoordError};
use crate::files::{publish, tmp_path, write_synced};
use plinth_core::NodeId;
use plinth_directory::keys::{node_key, EtcdKeys};
use std::path::Path;

/// The disk id's file in the data directory.
const DISK_FILE: &str = "disk-id";

/// The file a running helper holds locked in its data directory.
const LOCK_FILE: &str = "helper.lock";

/// Take `data_dir` for this helper, until the file returned is closed or the
/// process ends.
pub fn lock(data_dir: &str) -> Result<std::fs::File, String> {
    use rustix::fs::{flock, FlockOperation};
    let path = Path::new(data_dir).join(LOCK_FILE);
    let failed = |e: std::io::Error| format!("{}: {e}", path.display());
    std::fs::create_dir_all(data_dir).map_err(failed)?;
    let file = std::fs::File::options().write(true).create(true).truncate(false).open(&path).map_err(failed)?;
    match flock(&file, FlockOperation::NonBlockingLockExclusive) {
        Ok(()) => Ok(file),
        Err(rustix::io::Errno::WOULDBLOCK) => Err(format!("another helper runs on {data_dir} ({} is locked): this one does not start", path.display())),
        Err(e) => Err(failed(e.into())),
    }
}

/// Why a disk is not claimed.
#[derive(Debug)]
pub enum ClaimError {
    /// etcd did not answer: worth another try.
    Etcd(CoordError),
    /// The disk is another node's, or fails.
    Disk(String),
}

impl From<CoordError> for ClaimError {
    fn from(e: CoordError) -> Self {
        ClaimError::Etcd(e)
    }
}

/// Check that `data_dir` is the disk `node` started with, or record it as
/// that. The file is durable before etcd names it, so a crash in between
/// leaves nothing a restart does not finish. A line to log, if etcd does not
/// know a disk that has an id.
pub async fn claim<K: Coord>(etcd: &K, keys: &EtcdKeys, node: NodeId, data_dir: &str) -> Result<Option<String>, ClaimError> {
    let mine = disk_id(data_dir).await.map_err(ClaimError::Disk)?;
    let key = node_key(keys.disks_prefix(), node);
    let held = etcd.get(&key).await?;
    let unknown = (mine.is_some() && held.is_none()).then(|| forgotten(node));
    let id = match (mine, held) {
        (Some(mine), Some(held)) if mine == held => return Ok(None),
        (_, Some(_)) => return Err(ClaimError::Disk(other_disk(node, data_dir))),
        (Some(mine), None) => mine,
        (None, None) => new_disk_id(data_dir).await.map_err(ClaimError::Disk)?,
    };
    if etcd.cas(&key, None, &id).await? {
        Ok(unknown)
    } else {
        Err(ClaimError::Disk(other_disk(node, data_dir)))
    }
}

/// A first start that was cut short looks the same.
fn forgotten(node: NodeId) -> String {
    format!(
        "ALARM: etcd did not know the disk of node {}, which was used before: unless its first start was cut short, etcd lost its data or was put back from an older copy (docs/DESIGN.md, \"An older etcd\")",
        node.0
    )
}

fn other_disk(node: NodeId, data_dir: &str) -> String {
    format!(
        "node id {} belongs to another disk than {data_dir}: mount the right one, or, if that disk is lost, start this engine under a node id never used before and replace the old one in its groups",
        node.0
    )
}

/// The id in `data_dir`, if it has one.
async fn disk_id(data_dir: &str) -> Result<Option<String>, String> {
    let path = Path::new(data_dir).join(DISK_FILE);
    match tokio::fs::read_to_string(&path).await {
        Ok(id) => Ok(Some(id)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("{}: {e}", path.display())),
    }
}

/// Give `data_dir` a random id.
async fn new_disk_id(data_dir: &str) -> Result<String, String> {
    const RANDOM: &str = "/proc/sys/kernel/random/uuid";
    let text = tokio::fs::read_to_string(RANDOM).await.map_err(|e| format!("{RANDOM}: {e}"))?;
    let id = text.trim().to_string();
    let tmp = tmp_path(data_dir, DISK_FILE);
    write_synced(&tmp, id.as_bytes()).await.map_err(|e| format!("{}: {e}", tmp.display()))?;
    publish(&tmp, data_dir, DISK_FILE).await?;
    Ok(id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coord::MemCoord;
    use crate::files::reset_tmp;
    use plinth_core::DcId;

    fn node(n: u64) -> NodeId {
        NodeId::in_dc(DcId(1), n).unwrap()
    }

    /// A new, empty data directory.
    async fn empty_disk(name: &str) -> String {
        let dir = std::env::temp_dir().join(format!("plinth-disk-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let dir = dir.to_string_lossy().into_owned();
        reset_tmp(&dir).await.unwrap();
        dir
    }

    #[tokio::test]
    async fn one_helper_runs_on_a_disk() {
        let dir = empty_disk("lock").await;
        let first = lock(&dir).unwrap();
        assert!(lock(&dir).unwrap_err().contains("another helper runs"));
        drop(first);
        let _again = lock(&dir).expect("the first is gone");
        std::fs::create_dir(Path::new(&dir).join("full")).unwrap();
        std::fs::create_dir(Path::new(&dir).join("full").join(LOCK_FILE)).unwrap();
        assert!(lock(&format!("{dir}/full")).unwrap_err().contains(LOCK_FILE), "it cannot be made");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn an_empty_disk_does_not_take_over_a_used_node_id() {
        let (c, keys) = (MemCoord::new(), EtcdKeys::default());
        let first = empty_disk("first").await;
        assert_eq!(claim(&c, &keys, node(4), &first).await.unwrap(), None);
        assert_eq!(claim(&c, &keys, node(4), &first).await.expect("a restart on the same disk"), None);

        let swapped = empty_disk("swapped").await;
        let why = claim(&c, &keys, node(4), &swapped).await.unwrap_err();
        assert!(matches!(&why, ClaimError::Disk(why) if why.contains("belongs to another disk")), "{why:?}");
        assert_eq!(disk_id(&swapped).await, Ok(None), "the refused disk stays blank");
        claim(&c, &keys, node(5), &swapped).await.expect("under a new node id");
        // The two disks change places.
        assert!(claim(&c, &keys, node(4), &swapped).await.is_err());
        assert!(claim(&c, &keys, node(5), &first).await.is_err());
        claim(&c, &keys, node(4), &first).await.unwrap();
        for dir in [first, swapped] {
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    /// Two disks with an empty id would pass for each other.
    #[tokio::test]
    async fn a_disk_without_room_for_its_id_is_not_claimed() {
        if !crate::files::without_room("disk::tests::a_disk_without_room_for_its_id_is_not_claimed") {
            return;
        }
        let (c, keys) = (MemCoord::new(), EtcdKeys::default());
        let dir = empty_disk("full").await;
        let claimed = claim(&c, &keys, node(4), &dir).await;
        let id = disk_id(&dir).await;
        let _ = std::fs::remove_dir_all(dir);
        assert!(matches!(&claimed, Err(ClaimError::Disk(why)) if why.contains("too large")), "{claimed:?}");
        assert_eq!(id, Ok(None));
        assert_eq!(c.get(&node_key(keys.disks_prefix(), node(4))).await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_start_cut_short_before_etcd_knows_the_disk_is_finished_by_the_next() {
        let (c, keys) = (MemCoord::new(), EtcdKeys::default());
        let dir = empty_disk("cut").await;
        let id = new_disk_id(&dir).await.unwrap();
        c.set_down(true);
        assert!(matches!(claim(&c, &keys, node(4), &dir).await, Err(ClaimError::Etcd(_))), "etcd is down");
        c.set_down(false);
        // Etcd may as well have lost what it knew.
        let line = claim(&c, &keys, node(4), &dir).await.unwrap();
        assert!(line.is_some_and(|l| l.starts_with("ALARM") && l.contains("lost its data")));
        assert_eq!(claim(&c, &keys, node(4), &dir).await.unwrap(), None, "said once");
        assert_eq!(disk_id(&dir).await, Ok(Some(id.clone())), "the disk keeps its id");
        assert_eq!(c.get(&node_key(keys.disks_prefix(), node(4))).await.unwrap(), Some(id));
        let _ = std::fs::remove_dir_all(dir);
    }
}
