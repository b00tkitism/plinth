//! The key-value engine's requests, replies, log commands and outbox item,
//! and their encodings. Tags stay clear of the core's (`CoreRequest`,
//! `CoreCmd`), whose requests and commands ride inside these encodings.

use plinth_core::cmd::{Batch, CoreCmd, CoreCmdRef, CursorCmd, DeliveryAck, DeliverySpan, IndexMerge, LogCmd};
use plinth_core::engine::{CoreError, Item};
use plinth_core::feed::FeedMark;
use plinth_core::request::{ClientRequest, CoreRequest, CoreRequestRef};
use plinth_core::{KeyAt, Key, GroupId, LogIndex, MapEpoch, NodeId, StreamKey, StreamSeq};
use plinth_wire::{get_core_cmd, get_core_request, put_core_cmd, put_core_request, put_tag, DecodeError, Reader, Wire};

/// The key kind of the engine's keys: one the engine refuses, so
/// the core is seen to treat kinds as opaque.
pub const KV_KIND: u8 = 7;

/// Most log entries one `Log` reply holds when decoded.
const LOG_ENTRIES_MAX: usize = 1 << 16;
/// Most groups one `Subscribed` reply names when decoded.
const GROUPS_MAX: usize = 1 << 16;

/// The key `id`.
pub fn key(id: u64) -> Key {
    Key { kind: KV_KIND, id }
}

/// A client request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KvRequest {
    /// The key's value and version.
    Get {
        /// The key.
        key: Key,
    },
    /// Set the key's value; with `if_version`, only if the key is at that
    /// version (0: not written yet).
    Put {
        /// The key.
        key: Key,
        /// The new value.
        value: u64,
        /// The version the key must be at.
        if_version: Option<u64>,
    },
    /// Move `amount` of `from`'s balance to `to` (through the outbox).
    Transfer {
        /// The key debited.
        from: Key,
        /// The key credited, and its DC.
        to: KeyAt,
        /// How much.
        amount: u64,
    },
    /// Register, advance or remove a named cursor of a group's log.
    Cursor {
        /// The group.
        group: GroupId,
        /// The operation.
        op: CursorCmd,
    },
    /// A request the node serves itself.
    Core(CoreRequest),
}

/// A reply.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KvReply {
    /// A `Get`: the key's version (0: never written), value and balance.
    Value {
        /// Version.
        version: u64,
        /// Value.
        value: u64,
        /// Balance.
        balance: u64,
    },
    /// A write applied; the key's version now.
    Done {
        /// Version.
        version: u64,
    },
    /// A `Put` whose `if_version` did not hold: the key's version.
    Conflict {
        /// Version.
        version: u64,
    },
    /// Refused.
    Err(CoreError),
    /// A `Subscribe` answer (`CoreAnswer::Subscribed`).
    Subscribed {
        /// Groups not led by the node asked, with a leader hint.
        not_leader: Vec<(GroupId, Option<NodeId>)>,
    },
    /// A `ReadLog` answer (`CoreAnswer::Log`).
    Log {
        /// The entries.
        entries: Vec<(LogIndex, Batch<KvCmd>)>,
        /// The last entry read.
        last: FeedMark,
        /// The log does not go on after the entry asked for.
        trimmed: bool,
    },
    /// A `ReadFeed` answer (`CoreAnswer::Feed`).
    Feed {
        /// Groups led here, with their records.
        chunks: Vec<plinth_core::feed::FeedChunk>,
        /// Groups not led here.
        not_leader: Vec<(GroupId, Option<NodeId>)>,
        /// Groups whose feed went back.
        rewound: Vec<plinth_core::feed::FeedRewound>,
    },
    /// A `FeedInfo` answer (`CoreAnswer::FeedInfo`).
    FeedInfo {
        /// Groups led here.
        infos: Vec<plinth_core::feed::FeedInfo>,
        /// Groups not led here.
        not_leader: Vec<(GroupId, Option<NodeId>)>,
    },
    /// A `Hello` answer (`CoreAnswer::Hello`).
    Hello {
        /// The engine's wire version.
        wire: u32,
        /// The engine's release.
        release: String,
    },
}

/// What one transfer sends to the credited key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KvItem {
    /// Add `amount` to the key; a key that does not exist sends it back.
    Credit {
        /// The key debited, and its DC: where a refund goes.
        from: KeyAt,
        /// How much.
        amount: u64,
    },
    /// A credit sent back: add `amount` to the key. It was debited, so it
    /// exists, and a refund is never sent back again.
    Refund {
        /// How much.
        amount: u64,
    },
    /// Set an existing key's value to `value` (a missing key drops it):
    /// the newest one replaces the others (`Item::merge_key`), so the
    /// outbox's merged sends are tested on it.
    Stamp {
        /// The value.
        value: u64,
    },
}

/// A log command.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KvCmd {
    /// See `KvRequest::Put`.
    Put {
        /// The key.
        key: Key,
        /// The new value.
        value: u64,
        /// The version the key must be at.
        if_version: Option<u64>,
    },
    /// The debit of a transfer; apply queues the credit.
    Debit {
        /// The key debited.
        from: Key,
        /// The key credited.
        to: KeyAt,
        /// The credited key's group, if the map named it (`dest_keys`).
        group: Option<GroupId>,
        /// How much.
        amount: u64,
    },
    /// One entry of an inbound stream.
    Deliver {
        /// The stream.
        stream: StreamKey,
        /// The entry's sequence.
        seq: StreamSeq,
        /// The key it goes to.
        key: Key,
        /// What it carries.
        item: KvItem,
        /// The entry ends a bounce block of its key.
        unblocks: bool,
        /// The source's recorded mark.
        acked: StreamSeq,
        /// Prepared while the key was not served: it bounces.
        unresolved: bool,
        /// A credit: the group its sender's key is in now, for a refund
        /// (filled in by the leader, as a debit's `group`).
        back: Option<GroupId>,
    },
    /// A destination's answer to this group's stream.
    Ack(DeliveryAck<KvItem>),
    /// A reindex answer (the engine has no index: refused).
    Merge(IndexMerge),
    /// A command every engine shares.
    Core(CoreCmd),
}

impl From<CoreRequest> for KvRequest {
    fn from(r: CoreRequest) -> Self {
        KvRequest::Core(r)
    }
}

impl ClientRequest for KvRequest {
    fn core(&self) -> Option<CoreRequestRef<'_>> {
        match self {
            KvRequest::Core(r) => Some(request_ref(r)),
            _ => None,
        }
    }
}

impl From<CoreCmd> for KvCmd {
    fn from(c: CoreCmd) -> Self {
        KvCmd::Core(c)
    }
}

impl From<DeliveryAck<KvItem>> for KvCmd {
    fn from(a: DeliveryAck<KvItem>) -> Self {
        KvCmd::Ack(a)
    }
}

impl From<IndexMerge> for KvCmd {
    fn from(m: IndexMerge) -> Self {
        KvCmd::Merge(m)
    }
}

impl LogCmd for KvCmd {
    fn core(&self) -> Option<CoreCmdRef<'_>> {
        match self {
            KvCmd::Core(c) => Some(c.by_ref()),
            _ => None,
        }
    }

    fn in_change_stream(&self) -> bool {
        true
    }

    fn delivery(&self) -> Option<DeliverySpan> {
        match self {
            KvCmd::Deliver { stream, seq, .. } => Some(DeliverySpan { stream: *stream, first: *seq, last: *seq }),
            _ => None,
        }
    }

    fn set_delivery_acked(&mut self, mark: StreamSeq) {
        if let KvCmd::Deliver { acked, .. } = self {
            *acked = mark;
        }
    }
}

impl Item for KvItem {
    fn heap_bytes(&self) -> usize {
        0
    }

    fn queue_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }

    /// Stamps only: one key for all of them.
    fn merge_key(&self) -> Option<u64> {
        matches!(self, KvItem::Stamp { .. }).then_some(0)
    }
}

// ----- encodings -------------------------------------------------------------

impl Wire for KvRequest {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            KvRequest::Get { key } => {
                put_tag(out, 1);
                key.encode(out);
            }
            KvRequest::Put { key, value, if_version } => {
                put_tag(out, 2);
                key.encode(out);
                value.encode(out);
                if_version.encode(out);
            }
            KvRequest::Transfer { from, to, amount } => {
                put_tag(out, 3);
                from.encode(out);
                to.encode(out);
                amount.encode(out);
            }
            KvRequest::Cursor { group, op } => {
                put_tag(out, 4);
                group.encode(out);
                op.encode(out);
            }
            KvRequest::Core(r) => put_core_request(out, request_ref(r)),
        }
    }

    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let tag = r.u8()?;
        if let Some(core) = get_core_request(tag, r) {
            return core.map(KvRequest::Core);
        }
        Ok(match tag {
            1 => KvRequest::Get { key: Key::decode(r)? },
            2 => KvRequest::Put { key: Key::decode(r)?, value: r.u64()?, if_version: Option::decode(r)? },
            3 => KvRequest::Transfer { from: Key::decode(r)?, to: KeyAt::decode(r)?, amount: r.u64()? },
            4 => KvRequest::Cursor { group: GroupId::decode(r)?, op: CursorCmd::decode(r)? },
            _ => return Err(DecodeError::Invalid("KvRequest tag")),
        })
    }
}

impl Wire for KvReply {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            KvReply::Value { version, value, balance } => {
                put_tag(out, 0);
                version.encode(out);
                value.encode(out);
                balance.encode(out);
            }
            KvReply::Done { version } => {
                put_tag(out, 1);
                version.encode(out);
            }
            KvReply::Conflict { version } => {
                put_tag(out, 2);
                version.encode(out);
            }
            KvReply::Err(e) => {
                put_tag(out, 3);
                put_error(out, e);
            }
            KvReply::Subscribed { not_leader } => {
                put_tag(out, 4);
                not_leader.encode(out);
            }
            KvReply::Log { entries, last, trimmed } => {
                put_tag(out, 5);
                entries.encode(out);
                last.encode(out);
                trimmed.encode(out);
            }
            KvReply::Feed { chunks, not_leader, rewound } => {
                put_tag(out, 6);
                plinth_wire::put_feed_answer(out, chunks, not_leader, rewound);
            }
            KvReply::FeedInfo { infos, not_leader } => {
                put_tag(out, 7);
                plinth_wire::put_feed_info_answer(out, infos, not_leader);
            }
            KvReply::Hello { wire, release } => {
                put_tag(out, 8);
                wire.encode(out);
                release.encode(out);
            }
        }
    }

    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(match r.u8()? {
            0 => KvReply::Value { version: r.u64()?, value: r.u64()?, balance: r.u64()? },
            1 => KvReply::Done { version: r.u64()? },
            2 => KvReply::Conflict { version: r.u64()? },
            3 => KvReply::Err(get_error(r)?),
            4 => KvReply::Subscribed { not_leader: r.vec("KvReply.not_leader", GROUPS_MAX)? },
            5 => KvReply::Log { entries: r.vec("KvReply.entries", LOG_ENTRIES_MAX)?, last: FeedMark::decode(r)?, trimmed: r.bool()? },
            6 => {
                let (chunks, not_leader, rewound) = plinth_wire::get_feed_answer(r)?;
                KvReply::Feed { chunks, not_leader, rewound }
            }
            7 => {
                let (infos, not_leader) = plinth_wire::get_feed_info_answer(r)?;
                KvReply::FeedInfo { infos, not_leader }
            }
            8 => KvReply::Hello { wire: r.u32()?, release: String::decode(r)? },
            _ => return Err(DecodeError::Invalid("KvReply tag")),
        })
    }
}

fn put_error(out: &mut Vec<u8>, e: &CoreError) {
    match e {
        CoreError::NotLeader { hint } => {
            put_tag(out, 0);
            hint.encode(out);
        }
        CoreError::NotReady => put_tag(out, 1),
        CoreError::Moved { epoch } => {
            put_tag(out, 2);
            epoch.encode(out);
        }
        CoreError::WrongDc => put_tag(out, 3),
        CoreError::RetryLater { ms } => {
            put_tag(out, 4);
            ms.encode(out);
        }
        CoreError::NotFound => put_tag(out, 5),
        CoreError::Invalid(why) => {
            put_tag(out, 6);
            plinth_wire::put_bytes(out, why.as_bytes());
        }
        CoreError::NoCopy { leader, copy } => {
            put_tag(out, 7);
            leader.encode(out);
            copy.encode(out);
        }
    }
}

fn get_error(r: &mut Reader<'_>) -> Result<CoreError, DecodeError> {
    Ok(match r.u8()? {
        0 => CoreError::NotLeader { hint: Option::decode(r)? },
        1 => CoreError::NotReady,
        2 => CoreError::Moved { epoch: MapEpoch::decode(r)? },
        3 => CoreError::WrongDc,
        4 => CoreError::RetryLater { ms: r.u32()? },
        5 => CoreError::NotFound,
        6 => CoreError::Invalid(r.string("CoreError.why", 1 << 10)?),
        7 => CoreError::NoCopy { leader: NodeId::decode(r)?, copy: NodeId::decode(r)? },
        _ => return Err(DecodeError::Invalid("CoreError tag")),
    })
}

impl Wire for KvItem {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            KvItem::Credit { from, amount } => {
                put_tag(out, 0);
                from.encode(out);
                amount.encode(out);
            }
            KvItem::Refund { amount } => {
                put_tag(out, 1);
                amount.encode(out);
            }
            KvItem::Stamp { value } => {
                put_tag(out, 2);
                value.encode(out);
            }
        }
    }

    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(match r.u8()? {
            0 => KvItem::Credit { from: KeyAt::decode(r)?, amount: r.u64()? },
            1 => KvItem::Refund { amount: r.u64()? },
            2 => KvItem::Stamp { value: r.u64()? },
            _ => return Err(DecodeError::Invalid("KvItem tag")),
        })
    }
}

impl Wire for KvCmd {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            KvCmd::Put { key, value, if_version } => {
                put_tag(out, 1);
                key.encode(out);
                value.encode(out);
                if_version.encode(out);
            }
            KvCmd::Debit { from, to, group, amount } => {
                put_tag(out, 2);
                from.encode(out);
                to.encode(out);
                group.encode(out);
                amount.encode(out);
            }
            KvCmd::Deliver { stream, seq, key, item, unblocks, acked, unresolved, back } => {
                put_tag(out, 3);
                stream.encode(out);
                seq.encode(out);
                key.encode(out);
                item.encode(out);
                unblocks.encode(out);
                acked.encode(out);
                unresolved.encode(out);
                back.encode(out);
            }
            KvCmd::Ack(a) => {
                put_tag(out, 4);
                a.encode(out);
            }
            KvCmd::Merge(m) => {
                put_tag(out, 5);
                m.encode(out);
            }
            KvCmd::Core(c) => put_core_cmd(out, c.by_ref()),
        }
    }

    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let tag = r.u8()?;
        if let Some(core) = get_core_cmd(tag, r) {
            return core.map(KvCmd::Core);
        }
        Ok(match tag {
            1 => KvCmd::Put { key: Key::decode(r)?, value: r.u64()?, if_version: Option::decode(r)? },
            2 => KvCmd::Debit { from: Key::decode(r)?, to: KeyAt::decode(r)?, group: Option::decode(r)?, amount: r.u64()? },
            3 => KvCmd::Deliver {
                stream: StreamKey::decode(r)?,
                seq: StreamSeq::decode(r)?,
                key: Key::decode(r)?,
                item: KvItem::decode(r)?,
                unblocks: r.bool()?,
                acked: StreamSeq::decode(r)?,
                unresolved: r.bool()?,
                back: Option::decode(r)?,
            },
            4 => KvCmd::Ack(DeliveryAck::decode(r)?),
            5 => KvCmd::Merge(IndexMerge::decode(r)?),
            _ => return Err(DecodeError::Invalid("KvCmd tag")),
        })
    }
}

/// A core request by reference.
fn request_ref(r: &CoreRequest) -> CoreRequestRef<'_> {
    match r {
        CoreRequest::ReadLog { group, after, max_bytes } => CoreRequestRef::ReadLog { group: *group, after: *after, max_bytes: *max_bytes },
        CoreRequest::Subscribe { groups, replace } => CoreRequestRef::Subscribe { groups, replace: *replace },
        CoreRequest::Unsubscribe { groups } => CoreRequestRef::Unsubscribe { groups },
        CoreRequest::ReadFeed { from, wait_ms, max_bytes } => CoreRequestRef::ReadFeed { from, wait_ms: *wait_ms, max_bytes: *max_bytes },
        CoreRequest::FeedInfo { groups } => CoreRequestRef::FeedInfo { groups },
        CoreRequest::Hello { wire } => CoreRequestRef::Hello { wire: *wire },
        CoreRequest::SubscribeLed => CoreRequestRef::SubscribeLed,
    }
}
