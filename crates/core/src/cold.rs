//! Cold-tier files: the block files an engine's reindex jobs write. The
//! shell keeps their liveness (`plinth-state` gc) from the file refs each
//! unit reports; the page layout inside is the engine's.

use crate::{GroupId, LogIndex};
use serde::{Deserialize, Serialize};

/// A block file of one group.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct FileId {
    /// The group whose helper wrote it.
    pub group: GroupId,
    /// The leader's last applied entry when it listed the job: orders the
    /// files, and tells those of two leaderships apart.
    pub gen: LogIndex,
    /// crc32c of the whole file.
    pub crc: u32,
    /// Length of the whole file.
    pub len: u64,
}

impl FileId {
    /// The id of `bytes`, a finished file (trailer included) of `group`'s
    /// reindex job `gen`.
    pub fn of(group: GroupId, gen: LogIndex, bytes: &[u8]) -> Self {
        FileId { group, gen, crc: crc32c::crc32c(bytes), len: bytes.len() as u64 }
    }

    /// Its path under the data directory, also its S3 key.
    pub fn key(&self) -> String {
        format!("runs/{}/{:020}-{:08x}-{}.blk", self.group.0, self.gen.0, self.crc, self.len)
    }

    /// The group whose file `key` names (`runs/<group>/...`), read without
    /// allocating: what the engine keeps per key with a block (`apply`
    /// accepts only keys [`FileId::parse`] accepts).
    pub fn group_of(key: &str) -> Option<GroupId> {
        let (group, _) = key.strip_prefix("runs/")?.split_once('/')?;
        group.parse().ok().map(GroupId)
    }

    /// The id named by `key`, if `key` is exactly what [`FileId::key`] makes.
    pub fn parse(key: &str) -> Option<Self> {
        let (group, name) = key.strip_prefix("runs/")?.strip_suffix(".blk")?.split_once('/')?;
        let mut parts = name.splitn(3, '-');
        let id = FileId {
            group: GroupId(group.parse().ok()?),
            gen: LogIndex(parts.next()?.parse().ok()?),
            crc: u32::from_str_radix(parts.next()?, 16).ok()?,
            len: parts.next()?.parse().ok()?,
        };
        (id.key() == key).then_some(id)
    }
}
