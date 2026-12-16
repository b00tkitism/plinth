//! Messages between engine processes, over the engine's stream item `I`.
//! Encoded by `plinth-wire`.

use crate::engine::StreamEntry;
use crate::{Key, DcId, GroupId, MoveUnit, NodeId, StreamKey, StreamSeq};
use serde::{Deserialize, Serialize};

/// One frame between two engine processes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PeerMsg<I> {
    /// First frame on every peer connection, both directions.
    Hello {
        /// Sender process.
        node: NodeId,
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
        epoch: u64,
        /// Epochs the destination has not acknowledged yet, ascending,
        /// with the stream's last sequence when each began (`OutStream::epochs`):
        /// a destination still at an older epoch lowers its mark to the
        /// base of the first one after it. Empty once acknowledged.
        bases: Vec<(u64, StreamSeq)>,
        /// Ascending sequences: with `skipped`, consecutive.
        entries: Vec<StreamEntry<I>>,
        // CONTRACT: added (merged sends; encoded under its own tag when
        // not empty).
        /// Sequences of the frame whose items a newer entry of the frame
        /// replaced (`Item::merge_key`), ascending, none of `entries`':
        /// the destination consumes them with no item. Empty for most
        /// frames.
        skipped: Vec<StreamSeq>,
    },
    /// Destination -> source: acknowledgement marks.
    Ack {
        /// Stream.
        stream: StreamKey,
        /// Highest consumed sequence (applied or bounced).
        applied: StreamSeq,
        /// The source epoch the destination rebased into: the source takes
        /// only an ack of its current epoch.
        epoch: u64,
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
    },
    /// Destination -> source: this node does not lead the destination
    /// group (or does not have it). The source tries the next member.
    NotHere {
        /// Stream.
        stream: StreamKey,
    },
    /// Destination -> source on (re)connect or leadership change: send from
    /// `applied + 1`.
    Resume {
        /// Stream.
        stream: StreamKey,
        /// Highest applied sequence.
        applied: StreamSeq,
        /// As `Ack::epoch`.
        epoch: u64,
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
    },
    // CONTRACT: added (source moves).
    /// Old owner -> new owner: the answer to a `DrainQuery`.
    Drained {
        /// The asking group.
        asker: GroupId,
        /// The unit.
        unit: MoveUnit,
        /// True: nothing for `unit` is left to deliver there.
        drained: bool,
    },
    // CONTRACT: added (quorum-durable mark, plinth 1.2).
    /// Follower -> its groups' leader node, after each periodic `syncfs`
    /// that covered log writes of groups led there: how far each log is
    /// durable. One frame per leader node per `syncfs`, sent again when
    /// the link to it reconnects.
    Durable {
        /// One mark per group, ascending by group.
        marks: Vec<DurableMark>,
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
    /// The last durable log index.
    pub index: u64,
    /// The term of the entry at `index`.
    pub term: u64,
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
