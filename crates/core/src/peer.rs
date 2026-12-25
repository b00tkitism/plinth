//! Messages between engine processes, over the engine's stream item `I`.
//! Encoded by `plinth-wire`.

use crate::config::FollowerApply;
use crate::control::DiskSpace;
use crate::engine::StreamEntry;
use crate::{Key, DcId, GroupId, LogTime, MapEpoch, MoveUnit, NodeId, SourceEpoch, StreamKey, StreamSeq, VShardId};
use serde::{Deserialize, Serialize};

/// One frame between two engine processes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PeerMsg<I> {
    /// First frame on every peer connection, both directions.
    Hello {
        /// Sender process.
        node: NodeId,
        /// Its peer address: a process of another DC answers it there
        /// (it holds no addresses of other DCs).
        addr: String,
    },
    /// A Raft message for one group (raft-proto `Message`, prost-encoded).
    Raft {
        /// Group.
        group: GroupId,
        /// Encoded message.
        msg: Vec<u8>,
    },
    /// Source -> destination: deliveries in stream order.
    Deliveries {
        /// Stream.
        stream: StreamKey,
        /// The source's recorded acknowledgement mark (its log's): the
        /// destination stops keeping bounced entries at or below it.
        acked: StreamSeq,
        /// The source's stream epoch (`Streams::epoch`): the destination
        /// takes entries only of the epoch it rebased into, and rebases
        /// first when this one is newer.
        epoch: SourceEpoch,
        /// Epochs the destination has not acknowledged yet, ascending,
        /// with the stream's last sequence when each began (`OutStream::epochs`):
        /// a destination still at an older epoch lowers its mark to the
        /// base of the first one after it. Empty once acknowledged.
        bases: Vec<(SourceEpoch, StreamSeq)>,
        /// Ascending sequences: with `skipped`, consecutive. A frame without
        /// either asks whether entries are taken now: an `Ack` says so.
        entries: Vec<StreamEntry<I>>,
        // CONTRACT: added (merged sends; encoded under its own tag when
        // not empty).
        /// Sequences of the frame whose items a newer entry of the frame
        /// replaced (`Item::merge_key`), ascending, none of `entries`':
        /// the destination consumes them with no item. Empty for most
        /// frames.
        skipped: Vec<StreamSeq>,
        /// To a destination of another DC: the groups the source group was
        /// restored from (every group whose chain of restores ends at it,
        /// `Routing::restores_into`). The destination retargets its
        /// streams with them before it takes an entry of this stream
        /// (docs/SCALE.md, "Restores"). Empty for every other frame.
        restores: Vec<Restore>,
    },
    /// Destination -> source: acknowledgement marks.
    Ack {
        /// Stream.
        stream: StreamKey,
        /// Highest consumed sequence (applied or bounced).
        applied: StreamSeq,
        /// The source epoch the destination rebased into: the source takes
        /// only an ack of its current epoch.
        epoch: SourceEpoch,
        /// The bounced entries the source has not recorded yet (ascending,
        /// at or below `applied`): consumed without being applied because
        /// their key or vshard is not served there now. Sent again with
        /// every ack until the source's `acked` covers them, so a lost ack
        /// loses nothing.
        bounced: Vec<StreamEntry<I>>,
        // CONTRACT: added (home move rules).
        /// The keys of `bounced` that live in another DC now, with it: the
        /// source sends their entries there.
        moved: Vec<MovedUnit>,
        /// For each vshard of `bounced` that another group of the
        /// destination's DC serves now, that group (from the destination's
        /// own map): a source of another DC routes the requeue there.
        owners: Vec<Owner>,
        /// The restores whose chain ends at a group of `owners`: the source
        /// retargets with them before it sends to that group.
        restores: Vec<Restore>,
    },
    /// Destination -> source: this node does not lead the destination
    /// group (or does not have it). The source tries the next member.
    NotHere {
        /// Stream.
        stream: StreamKey,
    },
    /// Destination's DC -> a source of another DC: the destination group
    /// was restored as another group (the last of `restores`' chain). A
    /// `NotHere` that also names the restores, so the source retargets its
    /// stream (`StreamEpoch::Retarget`) instead of opening a new one.
    Restored {
        /// Stream.
        stream: StreamKey,
        /// Every restore whose chain ends where the destination's does.
        restores: Vec<Restore>,
    },
    /// Destination -> source on (re)connect or leadership change: send from
    /// `applied + 1`.
    Resume {
        /// Stream.
        stream: StreamKey,
        /// Highest applied sequence.
        applied: StreamSeq,
        /// As `Ack::epoch`.
        epoch: SourceEpoch,
    },
    /// Destination -> source: the destination leader is overloaded; send
    /// nothing on this stream for `ms`, then resend from the acknowledged
    /// mark. Unlike `NotHere` the source keeps its target member.
    Paused {
        /// Stream.
        stream: StreamKey,
        /// How long to wait.
        ms: u32,
    },
    // CONTRACT: added (source moves).
    /// New owner -> old owner of a source unit: has every entry you
    /// sequenced or hold for `unit` been delivered?
    DrainQuery {
        /// The old owner (the asked group).
        group: GroupId,
        /// The unit.
        unit: MoveUnit,
        /// The asking group.
        asker: GroupId,
        /// The asker's id for this import/hold, echoed in `Drained` so a late
        /// reply from an earlier move is ignored.
        ctx: u64,
    },
    // CONTRACT: added (source moves).
    /// Old owner -> new owner: the answer to a `DrainQuery`.
    Drained {
        /// The asking group.
        asker: GroupId,
        /// The unit.
        unit: MoveUnit,
        /// From the `DrainQuery`.
        ctx: u64,
        /// True: nothing for `unit` is left to deliver there.
        drained: bool,
        /// True: it released `unit`, a key, to the asker's DC, so the key's
        /// move was committed. It knows only while it serves the key's vshard.
        let_go: bool,
    },
    // CONTRACT: added (quorum-durable mark, plinth 1.2).
    /// A leader -> a front door of another DC: which groups serve these
    /// vshards there? Answered from the front door's own map.
    Locate {
        /// The asking group (the answer goes to it).
        asker: GroupId,
        /// The vshards, of the front door's DC.
        vshards: Vec<VShardId>,
    },
    /// Front door -> the asking group: the owners its map names (a vshard
    /// it has no owner for is left out).
    Located {
        /// The asking group.
        asker: GroupId,
        /// The front door's DC.
        dc: DcId,
        /// The owners.
        owners: Vec<Owner>,
        /// The restores whose chain ends at a group of `owners` (see
        /// `Ack::restores`).
        restores: Vec<Restore>,
    },
    /// A standby (a learner in another DC than its group's) -> a front door
    /// of the group's DC -> the group's leader, always in a `Forward`: it
    /// hears no leader. The leader's node learns its address from the
    /// `Forward`, and raft's next heartbeat goes there.
    Standby {
        /// The group.
        group: GroupId,
    },
    /// Origin -> a front door of the destination's DC -> the destination
    /// group's leader: a frame with a `PeerMsg::forwarded_to` whose
    /// sender does not know that leader. The front door forwards it in
    /// memory; the leader answers `origin` at `addr` directly.
    Forward {
        /// The sending process.
        origin: NodeId,
        /// Its peer address.
        addr: String,
        /// Times it was forwarded inside the DC: a member that does not
        /// lead the group forwards it to the leader it knows, up to
        /// `FORWARD_HOPS_MAX` (so stale views never bounce it for ever).
        hops: u8,
        /// The frame: one that `forwarded_to` names a group for.
        frame: Box<PeerMsg<I>>,
    },
    /// Follower -> its groups' leader node, after each periodic `syncfs`
    /// that covered log writes of groups led there: how far each log is
    /// durable. One frame per leader node per `syncfs`, sent again when
    /// the link to it reconnects.
    Durable {
        /// One mark per group, ascending by group.
        marks: Vec<DurableMark>,
    },
    // CONTRACT: added (follower reads, plinth 1.4).
    /// Follower -> leader: the read index for the reads that arrived at
    /// the follower in one turn. Answered by `ReadAnswer` or `ReadRefused`.
    ReadAsk {
        /// Group.
        group: GroupId,
        /// The follower's id for the ask.
        ctx: u64,
    },
    /// Leader -> follower: reads asked about with `ctx` may be served once
    /// the follower applied `index`. `index` is the leader's commit index
    /// when the ask arrived under its lease, or the index of a ReadIndex
    /// round that started after it arrived.
    ReadAnswer {
        /// Group.
        group: GroupId,
        /// From the ask.
        ctx: u64,
        /// The leader's term.
        term: u64,
        /// The read index.
        index: u64,
        /// The leader's batch clock when it answered: time rules
        /// (expiry) see what a leader read would see.
        time: LogTime,
    },
    /// Leader -> follower: the ask is not answered (not the leader, not
    /// serving yet, the round failed).
    ReadRefused {
        /// Group.
        group: GroupId,
        /// From the ask.
        ctx: u64,
        /// The leader this node knows, if any.
        hint: Option<NodeId>,
    },
    /// An engine with files of a group -> the group's leader: do you lead,
    /// and am I a member? From one that hears no leader (it may have been
    /// removed), and from one that forgot its votes (its log was damaged, or
    /// it joined empty). The leader answers `Member` or `NotMember` once it
    /// is sure that it leads since the ask; else nothing, and the engine
    /// asks again.
    MemberAsk {
        /// Group.
        group: GroupId,
        /// The engine's id for the ask.
        ctx: u64,
    },
    /// Leader -> the engine that asked: it is a member, and this node led in
    /// `term` after the ask.
    Member {
        /// Group.
        group: GroupId,
        /// From the ask.
        ctx: u64,
        /// The leader's term.
        term: u64,
    },
    /// Leader -> the engine that asked: the group removed it, or never had
    /// it. It may remove its files of the group.
    NotMember {
        /// Group.
        group: GroupId,
        /// From the ask.
        ctx: u64,
    },
    /// A leader that needs the stores to load, which are away or lack a file
    /// -> the voters: who has all it needs on its own disk?
    LoadAsk {
        /// Group.
        group: GroupId,
    },
    /// A voter -> the leader that asked: this one can lead without the
    /// stores (one that cannot says nothing).
    LoadsAlone {
        /// Group.
        group: GroupId,
    },
    /// Leader -> voters: the group's follower setting, and in periodic-sync
    /// mode the index a quorum holds on disk (a follower writes no warm
    /// file past it). Sent when either changes and about once a second.
    Follow {
        /// Group.
        group: GroupId,
        /// The leader's term.
        term: u64,
        /// `GroupTune::followers`, as applied by the leader.
        mode: FollowerApply,
        /// The quorum-durable index; `u64::MAX` while every voter syncs on
        /// commit (what is committed is on a quorum's disks).
        durable: u64,
    },
    /// Every engine -> each engine it has a link to, about once a second:
    /// what the others' leaders need to know of it.
    Beat {
        /// The room on the sender's disk.
        disk: DiskSpace,
        /// Its log writes wait long for that disk: no leadership is handed
        /// to it.
        slow: bool,
        /// Its helper is not in touch with etcd or S3 (`ToEngine::InTouch`):
        /// none is either.
        unfit: bool,
        /// What its server's clock says, in ms since the Unix epoch. Also
        /// sent first thing on a new link.
        clock_ms: u64,
        /// It syncs its logs now and then (`EngineConfig::sync_on_commit`
        /// off): what it acknowledges may not be on its disk yet.
        periodic: bool,
    },
}

// CONTRACT: added (quorum-durable mark, plinth 1.2).
/// A member's log of `group` holds `index`, whose entry is of `term`,
/// and every entry before it on disk (a `syncfs` issued after their
/// writes landed).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DurableMark {
    /// The group.
    pub group: GroupId,
    /// The last durable log index. `u64::MAX` from an engine that syncs on
    /// commit: all it has acknowledged, and all it will.
    pub index: u64,
    /// The term of the entry at `index` (of the leader, with `u64::MAX`).
    pub term: u64,
}

/// Group `from` of the sender's DC was restored as group `to`
/// (docs/DESIGN.md, "Restore"). Carried to other DCs, which hold no
/// record of this DC's restores (docs/SCALE.md, "Restores").
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Restore {
    /// The restored group.
    pub from: GroupId,
    /// The group it was restored as.
    pub to: GroupId,
}

/// Most times a front door's frame is passed on inside its DC: the front
/// door, then a member that knows the leader.
pub const FORWARD_HOPS_MAX: u8 = 2;

impl<I> PeerMsg<I> {
    /// The group a frame that may be forwarded is for: a `Deliveries`
    /// frame's destination, a `DrainQuery`'s asked group, a `Standby`'s or
    /// `MemberAsk`'s own.
    /// `None` for every other message (it is never forwarded).
    pub fn forwarded_to(&self) -> Option<GroupId> {
        match self {
            PeerMsg::Deliveries { stream, .. } => Some(stream.dst_group),
            PeerMsg::DrainQuery { group, .. } | PeerMsg::Standby { group } | PeerMsg::MemberAsk { group, .. } => Some(*group),
            _ => None,
        }
    }
}

/// The group that serves a vshard in its DC's map, and the epoch of that
/// map entry (newer entries replace older ones, never the reverse).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Owner {
    /// The vshard.
    pub vshard: VShardId,
    /// Its group.
    pub group: GroupId,
    /// The map entry's epoch.
    pub epoch: MapEpoch,
}

// CONTRACT: added (home move rules).
/// A key that moved home to another DC: an old home bounces its entries
/// back to their source with it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MovedUnit {
    /// The key.
    pub key: Key,
    /// Its home DC now.
    pub home: DcId,
}
