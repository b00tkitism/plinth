//! Log commands: what one Raft entry contains.
//!
//! Rules:
//! - One Raft entry = one [`Batch`]; the leader stamps `time` once per batch,
//!   never lower than the previous batch's time.
//! - Commands are **fully resolved** before they are proposed: anything that
//!   needs a disk read (origin -> local id, read receipts) is looked up by the
//!   leader first. Applying a command never reads disk, so replay is pure.
//! - Applying the same log always gives the same state on every member.

use crate::config::GroupTune;
use crate::engine::StreamEntry;
use crate::peer::MovedUnit;
use crate::{Key, KeyAt, DcId, GroupId, LeftKey, LogIndex, LogTime, MoveUnit, SourceEpoch, StreamKey, StreamSeq, VShardId};
use serde::{Deserialize, Serialize};

/// The log commands every engine shares. An
/// engine's command enum holds them under these tags, which are frozen; every
/// other tag is the engine's own.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CoreCmd {
    /// Close or cut the warm segment (`Slice`).
    Slice(Slice),
    /// A vshard or home move step.
    Move(MoveCmd),
    /// A change-stream cursor step.
    Cursor(CursorCmd),
    /// New group settings.
    SetGroupTune(GroupTune),
    /// Release held outbox entries.
    Requeue(Requeue),
    /// Forget delivery streams of groups that are gone.
    ForgetStreams(ForgetStreams),
    /// A delivery stream epoch step (source start, destination rebase).
    StreamEpoch(StreamEpoch),
}

impl CoreCmd {
    /// Tag of [`CoreCmd::Slice`].
    pub const SLICE: u8 = 11;
    /// Tag of [`CoreCmd::Move`].
    pub const MOVE: u8 = 12;
    /// Tag of [`CoreCmd::Cursor`].
    pub const CURSOR: u8 = 13;
    /// Tag of [`CoreCmd::SetGroupTune`].
    pub const SET_GROUP_TUNE: u8 = 240;
    /// Tag of [`CoreCmd::Requeue`].
    pub const REQUEUE: u8 = 19;
    /// Tag of [`CoreCmd::ForgetStreams`].
    pub const FORGET_STREAMS: u8 = 20;
    /// Tag of [`CoreCmd::StreamEpoch`].
    pub const STREAM_EPOCH: u8 = 32;

    /// True if `tag` is one of the core's.
    pub const fn owns(tag: u8) -> bool {
        matches!(tag, Self::SLICE | Self::MOVE | Self::CURSOR | Self::SET_GROUP_TUNE | Self::REQUEUE | Self::FORGET_STREAMS | Self::STREAM_EPOCH)
    }

    /// The command, borrowed (what `LogCmd::core` returns).
    pub fn by_ref(&self) -> CoreCmdRef<'_> {
        match self {
            CoreCmd::Slice(c) => CoreCmdRef::Slice(c),
            CoreCmd::Move(c) => CoreCmdRef::Move(c),
            CoreCmd::Cursor(c) => CoreCmdRef::Cursor(c),
            CoreCmd::SetGroupTune(c) => CoreCmdRef::SetGroupTune(c),
            CoreCmd::Requeue(c) => CoreCmdRef::Requeue(c),
            CoreCmd::ForgetStreams(c) => CoreCmdRef::ForgetStreams(c),
            CoreCmd::StreamEpoch(c) => CoreCmdRef::StreamEpoch(c),
        }
    }
}

/// A [`CoreCmd`] inside an engine's command, borrowed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CoreCmdRef<'a> {
    /// See [`CoreCmd::Slice`].
    Slice(&'a Slice),
    /// See [`CoreCmd::Move`].
    Move(&'a MoveCmd),
    /// See [`CoreCmd::Cursor`].
    Cursor(&'a CursorCmd),
    /// See [`CoreCmd::SetGroupTune`].
    SetGroupTune(&'a GroupTune),
    /// See [`CoreCmd::Requeue`].
    Requeue(&'a Requeue),
    /// See [`CoreCmd::ForgetStreams`].
    ForgetStreams(&'a ForgetStreams),
    /// See [`CoreCmd::StreamEpoch`].
    StreamEpoch(&'a StreamEpoch),
}

/// An engine's log command type: its own commands and the core's.
pub trait LogCmd: From<CoreCmd> {
    /// The core command this is, if it is one.
    fn core(&self) -> Option<CoreCmdRef<'_>>;
    /// True if the change stream (`ReadLog`) shows this command. A command
    /// it hides still leaves its batch in the stream, so a consumer sees
    /// every index.
    fn in_change_stream(&self) -> bool;
    /// Where this command sits in a delivery stream, if it applies
    /// deliveries (the engine's `Deliver` or a run of them).
    fn delivery(&self) -> Option<DeliverySpan>;
    /// Set the source's recorded acknowledgement mark a delivery command
    /// carries (`PeerMsg::Deliveries::acked`); other commands stay as they
    /// are.
    fn set_delivery_acked(&mut self, acked: StreamSeq);
}

/// The stream place of a command that applies deliveries
/// (`LogCmd::delivery`): consecutive sequences `first..=last` of `stream`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeliverySpan {
    /// The stream.
    pub stream: StreamKey,
    /// Sequence of the first delivery.
    pub first: StreamSeq,
    /// Sequence of the last delivery (`first` for one).
    pub last: StreamSeq,
}

impl DeliverySpan {
    /// How many deliveries the command applies.
    pub fn count(&self) -> u64 {
        self.last.0.saturating_sub(self.first.0).saturating_add(1)
    }
}

/// Destination acknowledgement marks, recorded in the source log, with the
/// engine's stream item `I`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeliveryAck<I> {
    /// The stream.
    pub stream: StreamKey,
    /// Highest sequence the destination consumed (applied or bounced);
    /// entries up to it leave the stream.
    pub applied: StreamSeq,
    /// The source epoch the destination rebased into (`PeerMsg::Ack::epoch`):
    /// an ack of another epoch than the source's current one changes nothing.
    pub epoch: SourceEpoch,
    /// Entries at or below `applied` the destination bounced, as it echoed
    /// them (ascending): they move to the source's held list of their key,
    /// in order, instead of being dropped.
    pub bounced: Vec<StreamEntry<I>>,
    // CONTRACT: added (home move rules).
    /// The keys of `bounced` that live in another DC now: their entries
    /// held here go there.
    pub moved: Vec<MovedUnit>,
}

/// The data of one normal Raft entry. Keepers read only the tag byte, so a
/// `Trim` costs them no decoding of batches.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EntryData<C> {
    /// Commands for the state machine (leader applies).
    Batch(Batch<C>),
    /// Every member compacts its log below `below` and records the snapshot
    /// marker. Proposed by the leader once all trim conditions hold.
    Trim {
        /// Entries below this index may be dropped.
        below: LogIndex,
        /// The verified snapshot covering them.
        snapshot_index: LogIndex,
        /// Term at `snapshot_index`.
        snapshot_term: u64,
    },
}

/// Commands of one Raft entry, of an engine's command type `C`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Batch<C> {
    /// Leader's wall clock at batch close, clamped to be non-decreasing.
    pub time: LogTime,
    /// Commands in apply order.
    pub cmds: Vec<C>,
}

// CONTRACT: added (streams per group pair).
/// What a list of held outbox entries waits for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum HeldKey {
    /// Entries from a source unit this group imported, until the group it
    /// came from has delivered everything it sequenced for it.
    Src(MoveUnit),
    /// Entries for a destination key or vshard in DC `.0` that bounced, or
    /// that wait while another group's stream still carries entries for it.
    Dst(DcId, MoveUnit),
    /// The queue of a DC with many entries whose groups are not known (it is
    /// away): entries for any key of it, behind those under `Dst` keys.
    Dc(DcId),
}

// CONTRACT: added (streams per group pair).
/// Put held outbox entries back on streams, in order (proposed by the
/// leader on its 1 s tick and when the map changes). Each key's entries are
/// routed again one by one: one that still cannot go is held again. One
/// command moves a bounded number of entries, and the leader proposes the
/// next once it applied.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Requeue {
    /// The keys, each with the group its entries go to now (from the
    /// leader's map) for a `Dst` key, or `None` (each entry keeps its own
    /// group) for a `Src` or `Dc` key.
    pub keys: Vec<(HeldKey, Option<GroupId>)>,
    /// The next entries of these keys that are on disk, in order, as the
    /// leader read them. One that is not a key's next any more is ignored.
    pub records: Vec<HeldRecord>,
    /// The groups of the vshards that entries of `Src` and `Dc` keys go to
    /// and that have none themselves (from the leader's map), ascending. One
    /// whose vshard is not here waits under a `Dst` key.
    pub owners: Vec<(DcId, VShardId, GroupId)>,
}

impl Requeue {
    /// The bytes of the records (`cmd_bytes` of an engine's command).
    pub fn record_bytes(&self) -> usize {
        self.records.iter().map(|r| r.bytes.len()).sum()
    }

    /// The group in `owners` for an entry to `to`.
    pub fn owner_in(owners: &[(DcId, VShardId, GroupId)], to: KeyAt) -> Option<GroupId> {
        let at = owners.binary_search_by_key(&(to.dc, to.key.vshard()), |(dc, v, _)| (*dc, *v)).ok()?;
        Some(owners[at].2)
    }
}

/// A record of held outbox entries read back from a warm segment.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeldRecord {
    /// Where it was read.
    pub at: RecordAt,
    /// Its frame.
    pub bytes: Vec<u8>,
}

// CONTRACT: added (streams per group pair).
/// Forget the streams with these groups (absent from every map for 7 days,
/// so they will never send or take deliveries again): the inbound marks of
/// streams from them, and the empty outbox streams to them.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForgetStreams {
    /// The groups, with their DC.
    pub groups: Vec<(DcId, GroupId)>,
}

/// Delivery stream epochs. In periodic-sync mode a source group may lose
/// its last sync window after the window's entries were applied at their
/// destinations; it then numbers new entries again from its shorter log.
/// Each new leader of such a group starts an epoch before anything it
/// sequences, and a destination rebases into it before taking its
/// entries: its mark goes down to the stream's last sequence at the
/// epoch's start, so renumbered entries apply. A destination that lost
/// its window instead catches up to the source's recorded mark (`Raise`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StreamEpoch {
    /// Source: the epoch of the leader's term `term` starts. Every outbox
    /// stream records its last sequence as the epoch's base. An epoch not
    /// above the current one changes nothing.
    Start {
        /// The leader's term.
        term: u64,
    },
    /// Destination: inbound `stream` takes the source's epoch `epoch`; its
    /// applied mark goes down to `base` if above it (`None`: stays).
    /// Bounced entries above the new mark go. An epoch not above the
    /// stream's changes nothing.
    Rebase {
        /// The stream.
        stream: StreamKey,
        /// The source's epoch.
        epoch: SourceEpoch,
        /// The stream's last sequence when the first epoch after the
        /// destination's began, if the source sent one.
        base: Option<StreamSeq>,
    },
    /// Destination: inbound `stream`'s applied mark goes up to `applied`,
    /// the source's recorded acknowledgement mark, if below it: the
    /// destination lost a window of entries it had acknowledged, and the
    /// source dropped them.
    Raise {
        /// The stream.
        stream: StreamKey,
        /// The source's recorded mark.
        applied: StreamSeq,
    },
    /// Group `from`, a 1-voter group, was restored as group `to`
    /// (`docs/DESIGN.md`, "Stream handover"): every stream of this group
    /// with `from` becomes the same stream with `to`, its sequences, marks
    /// and entries kept, and so do held entries, pending positions and
    /// marks naming `from`. The state remembers it: what is still made for
    /// `from` goes to `to`, and nothing comes from `from`.
    Retarget {
        /// The restored group.
        from: GroupId,
        /// The group it was restored as.
        to: GroupId,
    },
    // CONTRACT: added (merged sends; sub-tag 4).
    /// Destination: sequences `first..=last` of inbound `stream` were
    /// merged away at the source (`Item::merge_key`: a newer entry of
    /// their frame replaced each): consumed with no item and no engine
    /// call, never bounced. Like a delivery, refused unless `first` is at
    /// most the applied mark plus one; sequences at or below the mark are
    /// left as they are. Bounced entries up to `acked` go, as with a
    /// delivery (`Deliveries::acked`).
    Skip {
        /// The stream.
        stream: StreamKey,
        /// First sequence skipped.
        first: StreamSeq,
        /// Last sequence skipped.
        last: StreamSeq,
        /// The source's recorded mark when the frame came.
        acked: StreamSeq,
    },
    /// This group, restored from another (`Admin::RestoreGroup`), takes the
    /// old group's streams as its own: until then they keep the old name at
    /// this end, as the old group's log, which it may replay past the
    /// snapshot, names them. Its outbox streams start its first epoch, each
    /// with its last sequence as the base, or the one in `bases`. In a
    /// group whose streams are `to`'s already it changes nothing. It names all
    /// it decides: a group restored a second time may replay it from another
    /// base, and must come out the same. (Wire sub-tag 5.)
    Adopt {
        /// The restored group.
        to: GroupId,
        /// The outbox streams (under their old names) with entries the old
        /// group may never have committed, each with the last sequence
        /// before those: their destinations may have got others under the
        /// same sequences, so they take what comes after it.
        bases: Vec<(StreamKey, StreamSeq)>,
        /// Keys that had moved to other DCs when the group was restored. What
        /// is left of one here goes, unless it came back since.
        left: Vec<LeftKey>,
    },
}

// CONTRACT: replaces `WarmCut` (RAM model).
/// Warm slice: every entry, patch and update record written since the
/// last slice leaves RAM and is appended to the group's open warm segment
/// (with each key's index run). Proposed every `tune.slice_ms`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Slice {
    /// End the open segment after this slice (proposed before a snapshot):
    /// the next slice starts a new file.
    pub close: bool,
}

/// Where one index run of a key is stored.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum RunFile {
    /// Inside group `group`'s warm segment `seg` (named by the log index of
    /// the slice that opened it).
    Warm {
        /// Group that wrote it.
        group: GroupId,
        /// The segment's first slice's log index.
        seg: LogIndex,
    },
    // CONTRACT: since blocks always a block file.
    /// A block file (`plinth_core::cold::FileId`); `key` is both its S3
    /// key and its path under the data directory (`runs/...`). A run in it
    /// is a key's block: `offset`/`len` cover its head region.
    Merged(ObjectRef),
    // CONTRACT: added (carried runs).
    /// A slice run carried into a block file by a reindex job instead of
    /// being folded: its bytes as written, right after a copy of the warm
    /// record they name. Boxed: rare, and every run's `RunFile` stays
    /// small.
    Carried(Box<CarriedFile>),
}

/// Where a carried slice run is (`RunFile::Carried`).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct CarriedFile {
    /// The block file holding it.
    pub file: ObjectRef,
    /// Where the warm record its entries name was written (the run is
    /// copied as it is, so it still names that place). Its copy ends where
    /// the run starts, in `file`. Length 0: it names none.
    pub record: RecordAt,
}

/// Where a warm record was written: a frame in group `group`'s warm
/// segment `seg` (the engine's `WarmRef`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct RecordAt {
    /// Group that wrote the segment.
    pub group: GroupId,
    /// The segment.
    pub seg: LogIndex,
    /// Byte offset of the record frame.
    pub offset: u64,
    /// Length of the record frame.
    pub len: u32,
}

/// One index run.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct RunRef {
    /// The file.
    pub file: RunFile,
    /// Byte offset of the run in it.
    pub offset: u64,
    /// Byte length of the run.
    pub len: u64,
}

// CONTRACT: per group; since blocks
// a reindex: `replaces` is a prefix of the key's run
// list and the new run is its block.
/// Replace the first runs of many keys of a group by their new blocks, all
/// in one block file. Apply reads no file: per key it checks that the run
/// list starts with `replaces` and swaps them for the block; a key whose
/// list no longer does (moved, reindexed already) is skipped, the others
/// still apply.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexMerge {
    /// The merged run file (already on local disk and verified in S3).
    pub merged: ObjectRef,
    /// The keys, each with its merged run's place in `merged`.
    pub keys: Vec<KeyMerge>,
}

// CONTRACT: added with the per-group `IndexMerge`.
/// One key of an `IndexMerge`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyMerge {
    /// The key.
    pub key: Key,
    /// The runs folded, oldest first: the start of the key's run list.
    pub replaces: Vec<RunRef>,
    /// Byte offset of the key's block (its head region) in the file.
    pub offset: u64,
    /// Length of its head region.
    pub len: u64,
    // CONTRACT: added:
    // `sealed` and `freed` replace `IndexMerge::pages`.
    /// Bytes of sealed pages (data and directory pages outside the head
    /// region) the build wrote for this key into `merged`
    /// (`block::Built::Done::sealed`).
    pub sealed: u64,
    /// Sealed pages of the key's old block that the new one no longer
    /// refers to, per file of this group (`block::Built::Done::freed`).
    pub freed: Vec<PagesFreed>,
    // CONTRACT: added (carried runs).
    /// Empty for a fold. A carry (no new block: `offset`, `len` and
    /// `sealed` are 0, `freed` empty): `replaces` are slice runs (a
    /// contiguous part of the key's list, not its start), each copied into
    /// `merged` as it is, here in the same order.
    pub carried: Vec<CarriedRun>,
}

/// Where a carry put one slice run in the job's block file
/// (`KeyMerge::carried`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CarriedRun {
    /// Byte offset of the run's copy (its length is unchanged).
    pub offset: u64,
    /// Length of the copy of the warm record it names, right before it (0:
    /// it names none).
    pub record: u32,
}

/// Bytes of sealed pages a new block no longer refers to in one block file
/// of the group applying the `IndexMerge` (`plinth_core::cold::FileId` without its
/// group).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PagesFreed {
    /// The file's `FileId::gen`.
    pub gen: LogIndex,
    /// The file's `FileId::crc`.
    pub crc: u32,
    /// The file's `FileId::len`.
    pub len: u64,
    /// Bytes freed in it.
    pub bytes: u64,
}

/// Where an exported unit's state lives.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ObjectRef {
    /// S3 key.
    pub key: String,
    /// Byte length.
    pub len: u64,
    /// CRC32C of the whole object.
    pub crc: u32,
}

/// Move steps. Safety argument: docs/DESIGN.md.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MoveCmd {
    /// Stop serving the unit; requests get `Moved`.
    Freeze {
        /// The unit.
        unit: MoveUnit,
        /// The unit's epoch here; refused if it differs (a stale mover).
        epoch: u64,
    },
    /// Load an exported unit as inactive. Replay fetches `object` if it is not local.
    Import {
        /// The unit.
        unit: MoveUnit,
        /// The export.
        object: ObjectRef,
    },
    /// Serve the unit (only after the map/directory swap to this group).
    Activate {
        /// The unit.
        unit: MoveUnit,
        /// The new epoch.
        epoch: u64,
    },
    /// Drop the unit after it moved away.
    Release {
        /// The unit.
        unit: MoveUnit,
        /// Its home DC from now on (this DC for vshard moves). Deliveries
        /// that still arrive for a released key bounce back to their source
        /// naming it (`MovedUnit`).
        home: crate::DcId,
        /// The epoch the unit was frozen at; refused if it differs.
        epoch: u64,
    },
    /// Serve the unit again (only after the abort swap).
    Unfreeze {
        /// The unit.
        unit: MoveUnit,
        /// The new epoch.
        epoch: u64,
    },
    /// Drop an inactive import (the move was aborted).
    DropImport {
        /// The unit.
        unit: MoveUnit,
        /// The epoch the export carried (the source's epoch at the freeze);
        /// refused if the import here has another one.
        epoch: u64,
    },
    // CONTRACT: added (item 38, live vshard moves; log entry tag 6).
    /// Bring an inactive vshard imported from a base export (copied while
    /// it was served) up to its frozen state: `object` is the delta export
    /// (the keys changed after the base, and the vshard record). Replay
    /// fetches it if it is not local, like `Import`.
    ImportDelta {
        /// The unit (a vshard).
        unit: MoveUnit,
        /// The delta export.
        object: ObjectRef,
        /// The move's epoch (its `Activate`'s): refused unless the import
        /// here is at the epoch just before it.
        epoch: u64,
    },
    /// Stop serving a unit that left after the state this group was restored
    /// from: a vshard that went to another group, or a key whose move to another
    /// DC is recorded. Nothing that a move waits for refuses it, as it would a
    /// `Freeze`: that is this older state's, and the old group was past it.
    FreezeStray {
        /// The unit.
        unit: MoveUnit,
        /// The vshard's epoch in the map; of a key, its move's.
        epoch: u64,
    },
}

/// Change-stream cursor commands.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CursorCmd {
    /// Create a cursor at the current commit index.
    Register {
        /// Name.
        name: String,
    },
    /// Record progress.
    Advance {
        /// Name.
        name: String,
        /// Everything up to and including this index has been consumed.
        index: LogIndex,
    },
    /// Remove a cursor.
    Remove {
        /// Name.
        name: String,
    },
    /// Invalidate a cursor that fell behind the cap.
    Invalidate {
        /// Name.
        name: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn by_ref_borrows_the_same_command() {
        let slice = CoreCmd::Slice(Slice { close: true });
        assert!(matches!(slice.by_ref(), CoreCmdRef::Slice(s) if s.close));
        let forget = CoreCmd::ForgetStreams(ForgetStreams { groups: vec![(DcId(1), GroupId(2))] });
        assert!(matches!(forget.by_ref(), CoreCmdRef::ForgetStreams(f) if f.groups == [(DcId(1), GroupId(2))]));
        let requeue = CoreCmd::Requeue(Requeue { keys: Vec::new(), records: Vec::new(), owners: Vec::new() });
        assert!(matches!(requeue.by_ref(), CoreCmdRef::Requeue(r) if r.keys.is_empty()));
    }
}
