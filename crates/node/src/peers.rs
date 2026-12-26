//! Outgoing links to other engine processes: one connection per peer
//!, connected on demand, reconnected with
//! backoff, with a bounded queue while it is down.
//!
//! Each frame has a class (`raft_class`, `peer_class`). **Control** frames
//! (Raft votes, heartbeats, ReadIndex rounds, `TimeoutNow` and every
//! response; delivery `Ack`s without bodies, `NotHere`, `Resume`,
//! `Paused`, `DrainQuery`, `Drained`) go out as `Output::Send`: the runtime
//! sends them before every bulk buffer it has not handed to the kernel
//! yet, so a heartbeat or a lease renewal never waits behind megabytes of
//! appends. **Bulk** frames (Raft appends and snapshots, delivery runs,
//! `Ack`s carrying bounced bodies) go out as `Output::SendBulk`, in their
//! own order; at the runtime's queue cap a bulk buffer is dropped and the
//! connection, with its control frames, stays up.
//!
//! Control frames overtaking bulk ones is safe:
//! - Raft: appends and snapshots keep their order (an append that overtook
//!   an earlier one of its group would be rejected and drop the follower
//!   back to probing). Raft tolerates the rest arriving early or not at
//!   all: a heartbeat's commit is capped at the follower's match.
//! - Deliveries: a stream's runs go source to destination and its `Ack`,
//!   `NotHere`, `Resume` and `Paused` the other way, so only the latter
//!   share a direction. Of those only an `Ack` with bounced entries is bulk.
//!   A bodiless `Ack` that overtakes it is harmless: the destination sends
//!   the bounced entries with every ack until the source's recorded mark
//!   covers them, so a bodiless one only goes out once the source recorded
//!   them. `NotHere`, `Resume` and `Paused` only rewind the source, and a
//!   late `Ack` above the source's recorded mark is still recorded.
//!   `DrainQuery` is asked again every second.
//! - A dropped bulk buffer costs time only: Raft retransmits, the outbox
//!   resends from its acknowledged mark.
//!
//! While a link is down its frames are queued, except those that only say
//! what holds now (`Waits`): heartbeats, their answers, `TimeoutNow` and
//! `Beat`. Each is made again soon, or sent first on a new link, and an old
//! one does harm: a leader answers every heartbeat answer of a member that is
//! behind with the entries it lacks, and a `Beat` tells the time. Those of
//! Raft are queued while the link may be back at once (`BRIEF_MS`): a leader
//! whose links break again and again still hears that it is followed.
//!
//! Frames between a group's leader and its read replicas (appends, the
//! replicas' answers to them, `Follow`) are **held** (`hold_raft`, `hold`)
//! and sent once per `Tune::replica_flush_ms`, one send per link and class
//! for every group and loop turn: a replica then costs its leader a few
//! sends a flush, not one per loop turn. Held bulk frames go before any
//! later bulk frame of their link, so appends keep their order; held
//! control frames may be overtaken, as above. A read index answered to a
//! replica (`ReadAnswer`) sends its link's held frames at once
//! (`flush_held_to`): the read waits for those entries.

use crate::framing::{frame_raft, frame_value, raft_frame_len};
use prost::Message as _;
use crate::sink::{Class, IoSink, BULK_JOIN_MAX};
use plinth_core::io::{tag, ConnId, Output};
use plinth_core::peer::PeerMsg;
use plinth_core::{FastMap, FastSet, GroupId, Mono, NodeId};
use plinth_wire::Wire;
use raft::eraftpb::{Message as RaftMessage, MessageType};
use std::collections::VecDeque;

/// Most bytes queued per class for one peer while its link is down. Beyond
/// it frames of that class are dropped (Raft retransmits and the outbox
/// resends, so a drop only costs time); a full bulk queue leaves room for
/// control frames.
pub(crate) const PEER_PENDING_MAX: usize = 8 << 20;
/// A held buffer's first size (`Peers::hold`); it grows as frames join.
const HELD_START_BYTES: usize = 4 << 10;
const BACKOFF_MIN_MS: u64 = 50;
const BACKOFF_MAX_MS: u64 = 5_000;
/// A link that broke is up again within this time if its node runs: the first
/// two tries fall into it. A few heartbeats, and less than an election timeout.
const BRIEF_MS: u64 = 200;
/// Failed connects in a row after which a link of another DC no longer
/// holds its place at the cap while it connects again (`Peers::make_room`):
/// a dead node is not retried at the cost of every newcomer.
const DEAD_AFTER_FAILS: u32 = 3;
/// How long an address-less same-DC link waits for `set_addr` before
/// `close_idle` evicts it and marks the peer gone (covers a dead voter
/// recovered from a log on startup that is absent from etcd).
const NO_ADDR_TTL_NS: u64 = 5_000 * 1_000_000;
/// Cap on remembered departed same-DC peers so long-lived processes stay
/// bounded across node replacements.
const GONE_MAX: usize = 4_096;

/// The class of a Raft message. Appends (empty ones too) and snapshots are
/// bulk, in one order: an append that overtook an earlier one of its group
/// would be rejected, and raft would drop that follower back to probing
/// and send the window again. Everything else is small.
pub(crate) fn raft_class(m: &RaftMessage) -> Class {
    match m.get_msg_type() {
        MessageType::MsgAppend | MessageType::MsgSnapshot => Class::Bulk,
        _ => Class::Control,
    }
}

/// Whether a frame is queued for a link that is down (see the module comment).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Waits {
    Yes,
    /// Only if the link was up `BRIEF_MS` ago.
    Briefly,
    No,
}

/// A read that waits for a heartbeat's answer rides on the next heartbeat too,
/// and a leader gives a hand-over up that is not taken.
fn raft_waits(m: &RaftMessage) -> Waits {
    match m.get_msg_type() {
        MessageType::MsgHeartbeat | MessageType::MsgHeartbeatResponse | MessageType::MsgTimeoutNow => Waits::Briefly,
        _ => Waits::Yes,
    }
}

fn waits<I>(msg: &PeerMsg<I>) -> Waits {
    match msg {
        PeerMsg::Beat { .. } => Waits::No,
        _ => Waits::Yes,
    }
}

/// The class of a peer message: delivery runs (and a raw Raft frame, which
/// `send_raft` normally carries) and acks carrying bodies are bulk, the
/// rest is small. See the module comment for why the order between the
/// classes does not matter.
pub(crate) fn peer_class<I>(msg: &PeerMsg<I>) -> Class {
    match msg {
        PeerMsg::Deliveries { .. } | PeerMsg::Raft { .. } => Class::Bulk,
        // An ack carrying bounced entries carries their bodies.
        PeerMsg::Ack { bounced, .. } if !bounced.is_empty() => Class::Bulk,
        // A forwarded frame is a delivery frame.
        PeerMsg::Forward { .. } => Class::Bulk,
        PeerMsg::Hello { .. }
        | PeerMsg::Locate { .. }
        | PeerMsg::Located { .. }
        | PeerMsg::Ack { .. }
        | PeerMsg::NotHere { .. }
        | PeerMsg::Restored { .. }
        | PeerMsg::Resume { .. }
        | PeerMsg::Paused { .. }
        | PeerMsg::DrainQuery { .. }
        | PeerMsg::Drained { .. }
        | PeerMsg::Standby { .. }
        | PeerMsg::Beat { .. }
        | PeerMsg::Durable { .. }
        | PeerMsg::ReadAsk { .. }
        | PeerMsg::ReadAnswer { .. }
        | PeerMsg::ReadRefused { .. }
        | PeerMsg::MemberAsk { .. }
        | PeerMsg::Member { .. }
        | PeerMsg::NotMember { .. }
        | PeerMsg::LoadAsk { .. }
        | PeerMsg::LoadsAlone { .. }
        | PeerMsg::Follow { .. } => Class::Control,
    }
}

/// The server a peer address is on: its host. Engines of one server have
/// different ports.
fn server_of(addr: &str) -> &str {
    addr.rsplit_once(':').map_or(addr, |(host, _)| host)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Idle,
    Connecting(u64),
    Up(ConnId),
}

/// Frames of one class waiting for the link to come up.
#[derive(Default)]
struct Pending {
    frames: VecDeque<Vec<u8>>,
    bytes: usize,
}

impl Pending {
    /// Queue `frame`; false (dropped) past `PEER_PENDING_MAX`.
    fn push(&mut self, frame: Vec<u8>) -> bool {
        if self.bytes + frame.len() > PEER_PENDING_MAX {
            return false;
        }
        self.bytes += frame.len();
        self.frames.push_back(frame);
        true
    }

    /// Hand every frame to `conn` as `class`, in order.
    fn flush(&mut self, conn: ConnId, class: Class, sink: &mut IoSink) {
        for data in self.frames.drain(..) {
            sink.send_class_vec(conn, class, data);
        }
        self.bytes = 0;
    }
}

/// The connection to one peer, with what waits for it.
struct Link {
    addr: Option<String>,
    state: State,
    control: Pending,
    bulk: Pending,
    backoff_ms: u64,
    retry_at: Mono,
    /// A node of another DC (`Peers::learn_addr`): its queues count
    /// against `learned_queue_max` and it closes when idle.
    learned: bool,
    /// Learned or learned again since the last flush (`Peers::flushed`):
    /// what was heard from it is answered at that flush.
    fresh: bool,
    /// When this link entry was created (for expiring `addr: None` links).
    created_at: Mono,
    /// When a frame was last sent or queued on it.
    used_at: Mono,
    /// When it was last up.
    broke_at: Mono,
    /// Connects failed in a row since then.
    failed_connects: u32,
    /// Frames waiting for the next replica flush (`Peers::hold`).
    held: Held,
}

/// A link's frames held for the next replica flush, one buffer per class.
#[derive(Default)]
struct Held {
    control: Vec<u8>,
    bulk: Vec<u8>,
}

impl Link {
    fn new(now: Mono) -> Self {
        Self {
            addr: None,
            state: State::Idle,
            control: Pending::default(),
            bulk: Pending::default(),
            backoff_ms: BACKOFF_MIN_MS,
            retry_at: Mono(0),
            learned: false,
            fresh: false,
            created_at: now,
            used_at: Mono(0),
            broke_at: Mono(0),
            failed_connects: 0,
            held: Held::default(),
        }
    }

    fn queued(&self) -> usize {
        self.control.bytes + self.bulk.bytes
    }

    fn pending(&mut self, class: Class) -> &mut Pending {
        match class {
            Class::Control => &mut self.control,
            Class::Bulk => &mut self.bulk,
        }
    }

    fn has_pending(&self) -> bool {
        !self.control.frames.is_empty() || !self.bulk.frames.is_empty()
    }

    /// Send the held frames, one send per class (dropped if not up).
    fn send_held(&mut self, sink: &mut IoSink) {
        let held = std::mem::take(&mut self.held);
        if let State::Up(conn) = self.state {
            sink.send_class_vec(conn, Class::Control, held.control);
            sink.send_class_vec(conn, Class::Bulk, held.bulk);
        }
    }

    fn back_off(&mut self, now: Mono) {
        self.state = State::Idle;
        self.retry_at = now.plus_ms(self.backoff_ms);
        self.backoff_ms = (self.backoff_ms * 2).min(BACKOFF_MAX_MS);
    }
}

impl Peers {
    /// Bytes queued on links that are down, for the RAM report.
    pub fn pending_bytes(&self) -> usize {
        self.links.values().map(|l| l.control.bytes + l.bulk.bytes).sum()
    }
}

/// All outgoing peer links.
pub(crate) struct Peers {
    me: NodeId,
    /// The peer address others reach this process at, sent in every `Hello`:
    /// as the helper names it (`set_addr`). Until then the one it listens
    /// at, which may be a wildcard.
    my_addr: String,
    /// The server this process runs on, once the helper named its address.
    my_server: Option<String>,
    links: FastMap<NodeId, Link>,
    by_conn: FastMap<ConnId, NodeId>,
    by_token: FastMap<u64, NodeId>,
    /// Nodes of other DCs whose address was learned (a `Hello`, a forwarded
    /// frame, a front door), oldest first; at `learned_max` the oldest one
    /// nothing waits on is dropped (`make_room`).
    learned: VecDeque<NodeId>,
    /// The links marked `fresh`, unmarked at the next flush.
    fresh: Vec<NodeId>,
    learned_max: usize,
    /// Links evicted at `learned_max` so far.
    learned_evicted: u64,
    /// Bytes queued on links to nodes of other DCs while they are down,
    /// and the most allowed in all (their share of `memory_mib`).
    learned_queued: usize,
    learned_queue_max: usize,
    /// `Tune::learned_idle_ms` in ns: a link to another DC idle this long
    /// closes (`close_idle`).
    learned_idle_ns: u64,
    /// Links with held frames, and when the first of them was held.
    holding: Vec<NodeId>,
    held_since: Option<Mono>,
    /// Same-DC peers removed by `PeerGone` (or whose address-less link
    /// expired): sends to them drop instead of re-creating an `addr: None`
    /// link, until `set_addr` names them again.
    gone: FastSet<NodeId>,
    gone_order: VecDeque<NodeId>,
}

impl Peers {
    /// No links yet. `learned_max`: most links to nodes of other DCs;
    /// `learned_queue_max`: most bytes queued on them in all while down;
    /// `learned_idle_ms`: when an idle one closes.
    pub fn new(me: NodeId, my_addr: String, learned_max: usize, learned_queue_max: usize, learned_idle_ms: u64) -> Self {
        Self {
            me,
            my_addr,
            my_server: None,
            links: FastMap::default(),
            by_conn: FastMap::default(),
            by_token: FastMap::default(),
            learned: VecDeque::new(),
            fresh: Vec::new(),
            learned_max: learned_max.max(1),
            learned_evicted: 0,
            learned_queued: 0,
            learned_queue_max,
            learned_idle_ns: learned_idle_ms.saturating_mul(1_000_000),
            holding: Vec::new(),
            held_since: None,
            gone: FastSet::default(),
            gone_order: VecDeque::new(),
        }
    }

    fn mark_gone(&mut self, node: NodeId) {
        if self.other_dc(node) || !self.gone.insert(node) {
            return;
        }
        self.gone_order.push_back(node);
        if self.gone.len() > GONE_MAX {
            if let Some(old) = self.gone_order.pop_front() {
                self.gone.remove(&old);
            }
        }
    }

    fn clear_gone(&mut self, node: NodeId) {
        if self.gone.remove(&node) {
            if let Some(pos) = self.gone_order.iter().position(|n| *n == node) {
                self.gone_order.remove(pos);
            }
        }
    }

    /// Learn the address of a node of another DC (a `Hello`, a forwarded
    /// frame, a front door). Node ids hold their DC, so it never names a
    /// node of this DC, whose addresses only the helper gives
    /// (`set_addr`). A changed address replaces the one held. Links to
    /// other DCs are capped: at the cap the oldest one that no frame waits
    /// on goes first (`make_room`); with none, `node` is not learned.
    pub fn learn_addr(&mut self, node: NodeId, addr: &str, sink: &mut IoSink) {
        if !self.other_dc(node) || addr.is_empty() {
            return;
        }
        let known = self.links.contains_key(&node);
        if !known && !self.make_room(sink) {
            return;
        }
        self.set_addr(node, addr.to_string(), sink);
        let Some(link) = self.links.get_mut(&node) else { return };
        if !link.fresh {
            link.fresh = true;
            self.fresh.push(node);
        }
        if !known {
            link.learned = true;
            self.learned.push_back(node);
        }
    }

    /// `node` said `Hello`: its process runs. The link to it waits no longer
    /// for its next try (tries failed for as long as it was down), nor for
    /// one that may still hang from then.
    pub fn runs(&mut self, node: NodeId, sink: &mut IoSink) {
        let Some(link) = self.links.get_mut(&node) else { return };
        link.backoff_ms = BACKOFF_MIN_MS;
        link.retry_at = sink.now;
        let tries_now = match link.state {
            State::Up(_) => false,
            State::Idle => link.has_pending(),
            State::Connecting(seq) => self.by_token.remove(&seq).is_some(),
        };
        if tries_now {
            self.connect(node, sink);
        }
    }

    /// The node flushed what it produced: the replies to nodes heard from
    /// went out, so their links may be evicted again. O(links learned
    /// since the last flush).
    pub fn flushed(&mut self) {
        for node in self.fresh.drain(..) {
            if let Some(link) = self.links.get_mut(&node) {
                link.fresh = false;
            }
        }
    }

    /// Below the cap, or room made by evicting the oldest learned link
    /// that nothing waits on. Kept are a link whose frames wait for a
    /// connect in progress (dropping them would lose what was just sent:
    /// an `Ack` to an origin, evicted by the next origin's `Forward`, every
    /// time) and one learned since the last flush (its node's frames are
    /// answered at that flush: a resend through a front door, in one read
    /// with other origins' `Forward`s, would lose its `Ack` the same way).
    /// Each wait ends with its connect, failed or not, or at the flush, so
    /// a refused node is learned when its sender's stream sends again. A
    /// node whose last `DEAD_AFTER_FAILS` connects failed holds no place
    /// while it is tried again: a dead node, retried at every backoff,
    /// would otherwise keep newcomers out at a small cap.
    /// O(links waiting) to find one.
    fn make_room(&mut self, sink: &mut IoSink) -> bool {
        if self.learned.len() < self.learned_max {
            return true;
        }
        let links = &self.links;
        let connecting = |l: &Link| l.has_pending() && matches!(l.state, State::Connecting(_)) && l.failed_connects < DEAD_AFTER_FAILS;
        let waits = |n: &NodeId| links.get(n).is_some_and(|l| l.fresh || connecting(l));
        let Some(i) = self.learned.iter().position(|n| !waits(n)) else { return false };
        if let Some(old) = self.learned.remove(i) {
            self.remove(old, sink);
            self.learned_evicted += 1;
        }
        true
    }

    /// The peer address others reach this process at.
    pub fn my_addr(&self) -> &str {
        &self.my_addr
    }

    /// Whether `node` is of another DC than this process.
    fn other_dc(&self, node: NodeId) -> bool {
        node.dc() != self.me.dc()
    }

    /// Links to nodes of other DCs held now.
    pub fn learned_links(&self) -> usize {
        self.learned.len()
    }

    /// Links to nodes of other DCs evicted at the cap so far.
    pub fn learned_evicted(&self) -> u64 {
        self.learned_evicted
    }

    /// Bytes of the link table (each link, its address, the learned
    /// order), for the RAM report; queued frames are `pending_bytes`.
    /// Walks the links: for the periodic report only.
    pub fn table_bytes(&self) -> usize {
        use std::mem::size_of;
        let addrs: usize = self.links.values().map(|l| l.addr.as_ref().map_or(0, String::capacity)).sum();
        self.links.capacity() * (size_of::<(NodeId, Link)>() + 1)
            + addrs
            + self.learned.capacity() * size_of::<NodeId>()
            + (self.by_conn.capacity() + self.by_token.capacity()) * (size_of::<(u64, NodeId)>() + 1)
            + self.gone.capacity() * (size_of::<NodeId>() + 1)
            + self.gone_order.capacity() * size_of::<NodeId>()
    }

    /// Record a peer's address, or this process's own (`my_addr`). A changed
    /// address takes effect on the next connect; an open link is closed and
    /// detached at once, and an in-flight connect to the old address is
    /// cancelled so waiting or new traffic connects to the new address.
    pub fn set_addr(&mut self, node: NodeId, addr: String, sink: &mut IoSink) {
        if node == self.me {
            self.my_server = Some(server_of(&addr).to_string());
            self.my_addr = addr;
            return;
        }
        self.clear_gone(node);
        let link = self.links.entry(node).or_insert_with(|| Link::new(sink.now));
        if link.addr.as_deref() == Some(addr.as_str()) {
            return;
        }
        link.addr = Some(addr);
        link.backoff_ms = BACKOFF_MIN_MS;
        link.retry_at = sink.now;
        link.failed_connects = 0;
        match link.state {
            State::Up(conn) => {
                link.state = State::Idle;
                link.held = Held::default();
                self.by_conn.remove(&conn);
                sink.close(conn);
            }
            State::Connecting(seq) => {
                link.state = State::Idle;
                self.by_token.remove(&seq);
            }
            State::Idle => {}
        }
        if link.state == State::Idle && link.has_pending() {
            self.connect(node, sink);
        }
    }

    /// `node` left the view: close its link and drop it with its
    /// queued frames, so it is neither kept nor reconnected forever. For a
    /// peer of this DC, later sends are dropped until `set_addr` names it
    /// again.
    pub fn remove(&mut self, node: NodeId, sink: &mut IoSink) {
        self.mark_gone(node);
        let Some(link) = self.links.remove(&node) else { return };
        if link.learned {
            self.learned_queued -= link.queued();
        }
        match link.state {
            State::Up(conn) => {
                self.by_conn.remove(&conn);
                sink.close(conn);
            }
            // Its completion finds no link and is dropped as stale.
            State::Connecting(seq) => {
                self.by_token.remove(&seq);
            }
            State::Idle => {}
        }
    }

    /// Send one message in its class (`peer_class`). Returns false if it
    /// was dropped (queue full, no address known, or not one to queue).
    pub fn send<I: Wire>(&mut self, node: NodeId, msg: &PeerMsg<I>, sink: &mut IoSink) -> bool {
        self.send_encoded(node, peer_class(msg), 0, waits(msg), sink, |out| {
            frame_value(msg, out);
        })
    }

    /// Send a Raft message of `group` in its class (`raft_class`), encoded
    /// straight into the call's send buffer. Returns false if it was
    /// dropped.
    pub fn send_raft(&mut self, node: NodeId, group: GroupId, m: &RaftMessage, sink: &mut IoSink) -> bool {
        let msg_len = m.encoded_len();
        self.send_encoded(node, raft_class(m), raft_frame_len(msg_len), raft_waits(m), sink, |out| frame_raft(group, m, msg_len, out))
    }

    /// Frame a message of `room` bytes (0: not known) with `encode`: on an
    /// open link into the call's send buffer of its class, with the room
    /// made first, else into the link's queue of that class if it `waits`.
    ///
    /// A node of another DC whose address is not held (never learned, or
    /// its link was evicted) gets no link: the frame is dropped, so no
    /// queue grows outside the shared cap, and the sender's timeout sends
    /// the next frame through a front door (`remote_failed`).
    fn send_encoded(&mut self, node: NodeId, class: Class, room: usize, waits: Waits, sink: &mut IoSink, encode: impl FnOnce(&mut Vec<u8>)) -> bool {
        if !self.links.contains_key(&node) && (self.other_dc(node) || self.gone.contains(&node)) {
            return false;
        }
        let link = self.links.entry(node).or_insert_with(|| Link::new(sink.now));
        link.used_at = sink.now;
        if let State::Up(conn) = link.state {
            if class == Class::Bulk && !link.held.bulk.is_empty() {
                // Bulk frames keep their order: held ones go first.
                sink.send_class_vec(conn, Class::Bulk, std::mem::take(&mut link.held.bulk));
            }
            sink.send_class_room_with(conn, class, room, encode);
            return true;
        }
        let brief = sink.now < link.broke_at.plus_ms(BRIEF_MS);
        let mut queued = false;
        if waits == Waits::Yes || (waits == Waits::Briefly && brief) {
            let mut frame = Vec::with_capacity(room);
            encode(&mut frame);
            let len = frame.len();
            // A link of another DC queues only within the share left for all
            // of them.
            let room = !link.learned || self.learned_queued + len <= self.learned_queue_max;
            queued = room && link.pending(class).push(frame);
            if queued && link.learned {
                self.learned_queued += len;
            }
        }
        // A frame not queued still opens the link: later ones go straight
        // out, and the stream sends a refused one again.
        if link.state == State::Idle && sink.now >= link.retry_at {
            self.connect(node, sink);
        }
        queued
    }

    /// Hold a Raft message of `group` for `node` until `flush_held`, in its
    /// class. Returns false if it was dropped.
    pub fn hold_raft(&mut self, node: NodeId, group: GroupId, m: &RaftMessage, sink: &mut IoSink) -> bool {
        let msg_len = m.encoded_len();
        self.hold_encoded(node, raft_class(m), raft_frame_len(msg_len), sink, |out| frame_raft(group, m, msg_len, out))
    }

    /// Hold a peer message for `node` until `flush_held`, in its class.
    pub fn hold<I: Wire>(&mut self, node: NodeId, msg: &PeerMsg<I>, sink: &mut IoSink) -> bool {
        self.hold_encoded(node, peer_class(msg), 0, sink, |out| {
            frame_value(msg, out);
        })
    }

    /// Frame a message into `node`'s held buffer of `class`, so frames
    /// between leaders and read replicas share one send per
    /// `Tune::replica_flush_ms` instead of one per loop turn. A full buffer
    /// of bulk frames (`BULK_JOIN_MAX`) goes at once. A link that
    /// is not up queues the frame as `send_encoded` does.
    fn hold_encoded(&mut self, node: NodeId, class: Class, room: usize, sink: &mut IoSink, encode: impl FnOnce(&mut Vec<u8>)) -> bool {
        let Some((link, conn)) = self.links.get_mut(&node).and_then(|l| if let State::Up(conn) = l.state { Some((l, conn)) } else { None }) else {
            return self.send_encoded(node, class, room, Waits::Yes, sink, encode);
        };
        link.used_at = sink.now;
        if link.held.control.is_empty() && link.held.bulk.is_empty() {
            self.holding.push(node);
        }
        let buf = match class {
            Class::Control => &mut link.held.control,
            Class::Bulk => &mut link.held.bulk,
        };
        if buf.capacity() == 0 {
            *buf = plinth_core::buf::take(HELD_START_BYTES.max(room));
        }
        self.held_since.get_or_insert(sink.now);
        encode(buf);
        if class == Class::Bulk && buf.len() >= BULK_JOIN_MAX {
            sink.send_class_vec(conn, class, std::mem::take(buf));
        }
        true
    }

    /// When the oldest held frame was held, if any is.
    pub fn held_since(&self) -> Option<Mono> {
        self.held_since
    }

    /// Send every held frame, one send per link and class. A link that
    /// went down meanwhile loses its frames: Raft sends them again, and
    /// `Follow` goes again on its next change or period.
    pub fn flush_held(&mut self, sink: &mut IoSink) {
        self.held_since = None;
        for node in self.holding.drain(..) {
            if let Some(link) = self.links.get_mut(&node) {
                link.send_held(sink);
            }
        }
    }

    /// Send `node`'s held frames now: a read there waits for them.
    pub fn flush_held_to(&mut self, node: NodeId, sink: &mut IoSink) {
        if let Some(link) = self.links.get_mut(&node) {
            link.send_held(sink);
        }
    }

    /// Close every link to a node of another DC that nothing was sent on
    /// for `Tune::learned_idle_ms`; its address stays, and the next send opens
    /// it again. Also evict any address-less same-DC link that never received
    /// `set_addr` within `NO_ADDR_TTL_NS`. Called once a second.
    pub fn close_idle(&mut self, sink: &mut IoSink) {
        for node in &self.learned {
            let Some(link) = self.links.get_mut(node) else { continue };
            if let State::Up(conn) = link.state {
                if sink.now.since(link.used_at) >= self.learned_idle_ns {
                    link.state = State::Idle;
                    link.held = Held::default();
                    self.by_conn.remove(&conn);
                    sink.close(conn);
                }
            }
        }
        let mut stale: Vec<NodeId> = self
            .links
            .iter()
            .filter(|(_, l)| l.addr.is_none() && sink.now.since(l.created_at) >= NO_ADDR_TTL_NS)
            .map(|(n, _)| *n)
            .collect();
        stale.sort_unstable();
        for node in stale {
            self.remove(node, sink);
        }
    }

    fn connect(&mut self, node: NodeId, sink: &mut IoSink) {
        let Some(link) = self.links.get_mut(&node) else { return };
        let Some(addr) = link.addr.clone() else { return };
        let token = sink.token(tag::CONNECT, GroupId(0));
        link.state = State::Connecting(token.seq);
        self.by_token.insert(token.seq, node);
        sink.out.push(Output::Connect { token, addr });
    }

    /// A connect finished: send `Hello` and `beat` (`PeerMsg::Beat`: the
    /// peer is to know this engine's clock before it leads by its vote),
    /// then the queued control frames, then the queued bulk ones.
    pub fn on_connected(&mut self, seq: u64, conn: ConnId, beat: &PeerMsg<()>, sink: &mut IoSink) -> Option<NodeId> {
        let node = self.by_token.remove(&seq);
        let live = node.and_then(|n| self.links.get(&n)).is_some_and(|l| l.state == State::Connecting(seq));
        let (Some(node), true) = (node, live) else {
            // A stale connect (it failed or was replaced meanwhile).
            sink.close(conn);
            return None;
        };
        self.by_conn.insert(conn, node);
        let (me, my_addr) = (self.me, &self.my_addr);
        sink.send_with(conn, |out| {
            // No stream items in a Hello: any item type encodes it alike.
            frame_value(&PeerMsg::<()>::Hello { node: me, addr: my_addr.clone() }, out);
            frame_value(beat, out);
        });
        let link = self.links.get_mut(&node)?;
        link.state = State::Up(conn);
        link.backoff_ms = BACKOFF_MIN_MS;
        link.failed_connects = 0;
        if link.learned {
            self.learned_queued -= link.queued();
        }
        link.control.flush(conn, Class::Control, sink);
        link.bulk.flush(conn, Class::Bulk, sink);
        Some(node)
    }

    /// A connect failed; retry later with a longer backoff.
    pub fn on_connect_failed(&mut self, seq: u64, now: Mono) -> Option<NodeId> {
        let node = self.by_token.remove(&seq)?;
        let link = self.links.get_mut(&node)?;
        if link.state == State::Connecting(seq) {
            link.failed_connects = link.failed_connects.saturating_add(1);
            link.back_off(now);
        }
        Some(node)
    }

    /// An outgoing link closed.
    pub fn on_closed(&mut self, conn: ConnId, now: Mono) -> Option<NodeId> {
        let node = self.by_conn.remove(&conn)?;
        let link = self.links.get_mut(&node)?;
        if link.state == State::Up(conn) {
            link.held = Held::default();
            link.broke_at = now;
            link.back_off(now);
        }
        Some(node)
    }

    /// Reconnect idle links that have a known address, queued frames, and
    /// whose backoff passed, in node order (connect tokens are handed out
    /// in it).
    pub fn tick(&mut self, sink: &mut IoSink) {
        let mut due: Vec<NodeId> = self
            .links
            .iter()
            .filter(|(_, l)| l.addr.is_some() && l.state == State::Idle && l.has_pending() && sink.now >= l.retry_at)
            .map(|(n, _)| *n)
            .collect();
        due.sort_unstable();
        for node in due {
            self.connect(node, sink);
        }
    }

    /// One line per outgoing link, in node order (for simulation traces).
    pub fn describe(&self) -> Vec<String> {
        let mut links: Vec<(&NodeId, &Link)> = self.links.iter().collect();
        links.sort_unstable_by_key(|(n, _)| **n);
        links
            .into_iter()
            .map(|(n, l)| {
                format!(
                    "link to {}: {:?}, addr known {}, {} control and {} bulk frames queued, retry_at {}",
                    n.0,
                    l.state,
                    l.addr.is_some(),
                    l.control.frames.len(),
                    l.bulk.frames.len(),
                    l.retry_at.0
                )
            })
            .collect()
    }

    /// The address held for `node`, if any.
    #[cfg(test)]
    pub fn addr_of(&self, node: NodeId) -> Option<&str> {
        self.links.get(&node).and_then(|l| l.addr.as_deref())
    }

    /// True if `node` is gone (`remove` / expired without an address), or
    /// the link to it closed or failed a connect since it was last up: what
    /// is sent there now is dropped or likely lost.
    pub fn is_down(&self, node: NodeId) -> bool {
        self.gone.contains(&node) || self.links.get(&node).is_some_and(|l| l.backoff_ms > BACKOFF_MIN_MS)
    }

    /// True if `node` is a departed same-DC peer whose sends are dropped
    /// until `set_addr` names it again.
    pub fn is_gone(&self, node: NodeId) -> bool {
        self.gone.contains(&node)
    }

    /// True if an address of `node` is known.
    pub fn has_addr(&self, node: NodeId) -> bool {
        self.links.get(&node).is_some_and(|l| l.addr.is_some())
    }

    /// True if `seq` is one of our connect tokens.
    #[cfg(test)]
    pub fn owns_token(&self, seq: u64) -> bool {
        self.by_token.contains_key(&seq)
    }

    /// True if `conn` is one of our outgoing links.
    #[cfg(test)]
    pub fn owns_conn(&self, conn: ConnId) -> bool {
        self.by_conn.contains_key(&conn)
    }

    /// The server of engine `node`. `None` if it is this process's own, or if
    /// the helper did not name both yet.
    pub fn other_server(&self, node: NodeId) -> Option<&str> {
        let mine = self.my_server.as_deref()?;
        let theirs = server_of(self.links.get(&node)?.addr.as_deref()?);
        (theirs != mine).then_some(theirs)
    }

    /// The engines of this DC on other servers.
    pub fn on_other_servers(&self) -> Vec<NodeId> {
        self.links.iter().filter(|(n, l)| !l.learned && self.other_server(**n).is_some()).map(|(n, _)| *n).collect()
    }

    /// The peers whose link is up.
    pub fn up(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.links.iter().filter(|(_, l)| matches!(l.state, State::Up(_))).map(|(n, _)| *n)
    }

    /// True if the link to `node` is up.
    pub fn is_up(&self, node: NodeId) -> bool {
        self.links.get(&node).is_some_and(|l| matches!(l.state, State::Up(_)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    /// The test engine's peer frames.
    type PeerMsg = plinth_core::peer::PeerMsg<plinth_kvtest::KvItem>;
    use plinth_core::io::Token;
    use plinth_core::DcId;

    /// A small control frame (any would do).
    fn beat() -> plinth_core::peer::PeerMsg<()> {
        plinth_core::peer::PeerMsg::Beat { disk: plinth_core::control::DiskSpace::Ok, slow: false, unfit: false, clock_ms: 7, periodic: false }
    }

    fn hello() -> PeerMsg {
        PeerMsg::Hello { node: NodeId(1), addr: "me:1".into() }
    }

    fn connect_token(out: &[Output]) -> Token {
        out.iter()
            .find_map(|o| match o {
                Output::Connect { token, .. } => Some(*token),
                _ => None,
            })
            .expect("connect")
    }

    #[test]
    fn queues_until_connected_then_flushes_after_hello() {
        let mut p = Peers::new(NodeId(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        let mut s = IoSink::new(Mono(0), 0, 0);
        p.set_addr(NodeId(2), "a:1".into(), &mut s);
        assert!(s.out.is_empty(), "no connect without traffic");
        assert!(p.send(NodeId(2), &hello(), &mut s));
        let t = connect_token(&s.out);
        assert!(p.owns_token(t.seq));
        s.out.clear();
        assert_eq!(p.on_connected(t.seq, ConnId(5), &beat(), &mut s), Some(NodeId(2)));
        assert_eq!(s.out.len(), 2, "hello + queued frame");
        let Output::Send { data, .. } = &s.out[0] else { panic!("the hello") };
        let mut first = Vec::new();
        frame_value(&PeerMsg::Hello { node: NodeId(1), addr: "me:1".into() }, &mut first);
        frame_value(&beat(), &mut first);
        assert_eq!(data[..], first[..], "with this engine's clock, before anything else");
        assert!(p.is_up(NodeId(2)));
        s.out.clear();
        p.send(NodeId(2), &hello(), &mut s);
        assert!(matches!(s.out[0], Output::Send { conn: ConnId(5), .. }));
    }

    /// A Raft message of known size is framed into one pooled send buffer
    /// of that size: no regrowth from the sink's small start buffer, and
    /// the buffer goes back to the pool once sent (a power of two).
    #[test]
    fn a_raft_frame_takes_one_pooled_buffer_of_its_size() {
        use raft::eraftpb::Entry;
        let mut p = Peers::new(NodeId(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        let mut s = IoSink::new(Mono(0), 0, 0);
        p.set_addr(NodeId(2), "a:1".into(), &mut s);
        assert!(p.send(NodeId(2), &hello(), &mut s));
        let t = connect_token(&s.out);
        p.on_connected(t.seq, ConnId(5), &beat(), &mut s);
        assert!(p.is_up(NodeId(2)));
        let e = Entry { index: 5, term: 2, data: vec![9; 40_000].into(), ..Default::default() };
        let m = RaftMessage { msg_type: MessageType::MsgAppend as i32, to: 2, from: 1, term: 2, entries: vec![e], ..Default::default() };
        let len = raft_frame_len(m.encoded_len());
        let pooled = plinth_core::buf::take(len);
        let at = pooled.as_ptr();
        plinth_core::buf::recycle(pooled);
        let mut s = IoSink::new(Mono(0), 0, 0);
        assert!(p.send_raft(NodeId(2), GroupId(4), &m, &mut s));
        let Some(Output::SendBulk { data, .. }) = s.out.first() else { panic!("no bulk send: {:?}", s.out.len()) };
        assert_eq!((data.as_ptr(), data.capacity(), data.len()), (at, len.next_power_of_two(), len));
    }

    /// Addresses of other DCs' nodes are learned only where none is known,
    /// and at the cap the oldest learned link goes with its queue.
    /// Node `n` of DC 1 (this process's DC in the tests below) and of DC 2.
    fn own(n: u64) -> NodeId {
        NodeId::in_dc(DcId(1), n).unwrap()
    }
    fn far(n: u64) -> NodeId {
        NodeId::in_dc(DcId(2), n).unwrap()
    }

    /// Addresses are learned for nodes of other DCs only (the helper gives
    /// this DC's), never empty ones; a changed one replaces the old; links
    /// to other DCs are capped, the oldest going first. A node of another
    /// DC with the same number as one here is another node, with its own
    /// link.
    #[test]
    fn learned_addresses_are_of_other_dcs_only_and_capped() {
        let mut p = Peers::new(own(1), "me:1".into(), 2, PEER_PENDING_MAX, 60_000);
        let mut s = IoSink::new(Mono(0), 0, 0);
        p.set_addr(own(2), "own:2".into(), &mut s);
        p.learn_addr(own(2), "far:2", &mut s);
        p.learn_addr(own(1), "far:1", &mut s);
        p.learn_addr(far(3), "", &mut s);
        assert_eq!(p.learned_links(), 0, "never this DC's nodes or an empty address");
        p.learn_addr(far(2), "far:2", &mut s);
        assert_eq!(p.learned_links(), 1, "DC 2's node 2 is not DC 1's node 2");
        assert_eq!(p.describe().len(), 2);
        assert!(p.send(own(2), &hello(), &mut s) && p.send(far(2), &hello(), &mut s));
        let addrs: Vec<&str> = s.out.iter().filter_map(|o| if let Output::Connect { addr, .. } = o { Some(addr.as_str()) } else { None }).collect();
        assert_eq!(addrs, vec!["own:2", "far:2"], "two links, each to its own node");
        // Up, so nothing waits on it (`a_link_with_frames_waiting_...`).
        let t2 = s.out.iter().filter_map(|o| if let Output::Connect { token, .. } = o { Some(*token) } else { None }).next_back().expect("far 2's connect");
        p.on_connected(t2.seq, ConnId(3), &beat(), &mut s);
        s.out.clear();
        p.learn_addr(far(2), "far:2b", &mut s);
        assert_eq!(p.learned_links(), 1, "a changed address replaces the old one");
        for n in 3..=5 {
            p.flushed();
            p.learn_addr(far(n), &format!("far:{n}"), &mut s);
        }
        assert_eq!(p.learned_links(), 2);
        assert!(!p.has_addr(far(3)) && !p.has_addr(far(2)), "the oldest went with their addresses");
        assert!(p.has_addr(far(4)) && p.has_addr(own(2)));
        s.out.clear();
        assert!(p.send(far(5), &hello(), &mut s));
        let t = connect_token(&s.out);
        s.out.clear();
        p.on_connected(t.seq, ConnId(9), &beat(), &mut s);
        let Output::Send { data, .. } = &s.out[0] else { panic!("the hello") };
        assert!(data.windows(4).any(|w| w == b"me:1"), "the hello carries my address");
    }

    /// At the cap a link whose frames wait for its connect is not evicted
    /// (they would be lost: an `Ack` sent to an origin, then the next
    /// origin's `Forward`, every time), nor one learned since the last
    /// flush (what its node sent is answered there). The oldest link that
    /// nothing waits on goes instead, wherever it is in the order; with
    /// none, the newcomer is not learned (its sender's stream sends again
    /// through a front door). A link up, a failed connect and a flush each
    /// end a wait: a dead node does not hold its place.
    #[test]
    fn a_link_that_something_waits_on_is_not_evicted() {
        let mut p = Peers::new(own(1), "me:1".into(), 2, 1 << 20, 60_000);
        let mut s = IoSink::new(Mono(0), 0, 0);
        let sent = |p: &mut Peers, n: u64, s: &mut IoSink| {
            s.out.clear();
            assert!(p.send(far(n), &hello(), s));
            connect_token(&s.out)
        };
        let held = |p: &Peers| (1..=12).filter(|n| p.has_addr(far(*n))).collect::<Vec<u64>>();
        p.learn_addr(far(8), "far:8", &mut s);
        let t8 = sent(&mut p, 8, &mut s);
        p.learn_addr(far(7), "far:7", &mut s);
        p.flushed();
        p.learn_addr(far(9), "far:9", &mut s);
        assert_eq!(held(&p), [8, 9], "far 8 waits for its connect: far 7, younger, goes");
        p.learn_addr(far(10), "far:10", &mut s);
        assert_eq!(held(&p), [8, 9], "far 9 was learned since the last flush: far 10 is not learned");
        assert!(!p.send(far(10), &hello(), &mut s), "dropped: no address");
        p.flushed();
        p.learn_addr(far(10), "far:10", &mut s);
        assert_eq!(held(&p), [8, 10], "flushed: far 9 goes");
        s.out.clear();
        assert_eq!(p.on_connected(t8.seq, ConnId(5), &beat(), &mut s), Some(far(8)));
        assert_eq!(s.out.len(), 2, "the hello and the frame that waited");
        p.flushed();
        p.learn_addr(far(11), "far:11", &mut s);
        assert_eq!(held(&p), [10, 11], "far 8 is up: it goes");
        p.flushed();
        let t10 = sent(&mut p, 10, &mut s);
        sent(&mut p, 11, &mut s);
        p.learn_addr(far(12), "far:12", &mut s);
        assert_eq!(held(&p), [10, 11], "both wait for their connects");
        p.on_connect_failed(t10.seq, Mono(0));
        p.learn_addr(far(12), "far:12", &mut s);
        assert_eq!(held(&p), [11, 12], "a failed connect gives its place up");
        assert_eq!(p.learned_evicted(), 4);
        assert_eq!(p.learned_queued, p.pending_bytes(), "with its queue: only far 11's is left");
    }

    /// A dead node with frames queued reconnects after each backoff, and
    /// while it connects its frames wait: at cap 1 every newcomer would be
    /// refused for as long as the dead node is retried. After
    /// `DEAD_AFTER_FAILS` failed connects in a row it no longer holds its
    /// place (a newcomer evicts it, with its queue), and a link that comes
    /// up counts its failures from none again.
    #[test]
    fn a_node_that_failed_its_connects_gives_its_place_up() {
        let mut p = Peers::new(own(1), "me:1".into(), 1, 1 << 20, 60_000);
        let mut s = IoSink::new(Mono(0), 0, 0);
        p.learn_addr(far(8), "far:8", &mut s);
        p.flushed();
        assert!(p.send(far(8), &hello(), &mut s));
        let mut now = 0;
        for fails in 0..DEAD_AFTER_FAILS {
            let t = connect_token(&s.out);
            p.learn_addr(far(9), "far:9", &mut s);
            assert!(p.has_addr(far(8)) && !p.has_addr(far(9)), "connect {fails}: far 8's frame waits for it");
            p.on_connect_failed(t.seq, Mono(now));
            now += BACKOFF_MAX_MS * 1_000_000;
            s = IoSink::new(Mono(now), 0, u64::from(fails + 1) * 10);
            p.tick(&mut s);
        }
        connect_token(&s.out);
        p.learn_addr(far(9), "far:9", &mut s);
        assert!(!p.has_addr(far(8)) && p.has_addr(far(9)), "far 8 failed {DEAD_AFTER_FAILS} connects in a row: it goes");
        assert_eq!((p.learned_evicted(), p.learned_queued), (1, 0), "with its queue");
        // Up once, its failures count from none.
        p.flushed();
        s.out.clear();
        assert!(p.send(far(9), &hello(), &mut s));
        let t = connect_token(&s.out);
        p.links.get_mut(&far(9)).expect("far 9").failed_connects = DEAD_AFTER_FAILS;
        p.on_connected(t.seq, ConnId(4), &beat(), &mut s);
        assert_eq!(p.links[&far(9)].failed_connects, 0);
    }

    /// A send to a node of another DC whose address is not held (never
    /// learned, or its link was evicted) is dropped and makes no link: no
    /// queue grows outside the shared cap. A node of this DC with no
    /// address yet queues as before (the helper gives it soon).
    #[test]
    fn a_send_to_another_dc_without_an_address_makes_no_queue() {
        let mut p = Peers::new(own(1), "me:1".into(), 1, 1 << 20, 60_000);
        let mut s = IoSink::new(Mono(0), 0, 0);
        assert!(!p.send(far(7), &hello(), &mut s), "never learned");
        p.learn_addr(far(8), "far:8", &mut s);
        p.flushed();
        p.learn_addr(far(9), "far:9", &mut s);
        assert!(!p.has_addr(far(8)), "evicted");
        assert_eq!(p.learned_evicted(), 1, "and counted");
        for _ in 0..1_000 {
            assert!(!p.send(far(8), &hello(), &mut s));
        }
        assert_eq!((p.describe().len(), p.pending_bytes(), p.learned_queued), (1, 0, 0), "only far 9's link");
        assert!(s.out.is_empty(), "no connect without an address");
        assert!(p.send(own(5), &hello(), &mut s), "this DC queues until the helper names the address");
        assert!(p.pending_bytes() > 0);
    }

    /// Links to nodes of other DCs queue, while down, only within one
    /// share for all of them (a frame past it is dropped but still opens
    /// the link); a flush or a dropped link gives its bytes back. A learned
    /// link with nothing sent for `Tune::learned_idle_ms` closes and keeps
    /// its address: the next send opens it again. A link of this DC never
    /// closes for idleness.
    #[test]
    fn learned_links_share_one_queue_cap_and_close_when_idle() {
        let ack = |n: usize| PeerMsg::Raft { group: GroupId(1), msg: vec![0; n] };
        let frame_len = |n: usize| {
            let mut out = Vec::new();
            frame_value(&ack(n), &mut out);
            out.len()
        };
        let cap = 2 * frame_len(100);
        let idle_ms = 2_000;
        let mut p = Peers::new(own(1), "me:1".into(), 4, cap, idle_ms);
        let mut s = IoSink::new(Mono(0), 0, 0);
        p.set_addr(own(2), "own:2".into(), &mut s);
        for n in [3, 4] {
            p.learn_addr(far(n), &format!("far:{n}"), &mut s);
        }
        assert!(p.send(far(3), &ack(100), &mut s));
        let t3 = connect_token(&s.out);
        s.out.clear();
        assert!(p.send(far(4), &ack(100), &mut s));
        let t4 = connect_token(&s.out);
        assert!(!p.send(far(3), &ack(100), &mut s), "the share is used up across both links");
        s.out.clear();
        assert!(p.send(own(2), &ack(100), &mut s), "this DC's links are not in the share");
        let t2 = connect_token(&s.out);
        assert_eq!(p.learned_queued, cap);
        // A refused frame still opens its link: node 3's connect failed,
        // and once its backoff passed a refused send connects again.
        p.on_connect_failed(t3.seq, Mono(0));
        let mut s = IoSink::new(Mono(1_000_000_000), 0, 0);
        assert!(!p.send(far(3), &ack(100), &mut s));
        assert!(s.out.iter().any(|o| matches!(o, Output::Connect { .. })), "refused, but connecting");
        // Node 4's link comes up: its bytes come back.
        p.on_connected(t4.seq, ConnId(7), &beat(), &mut s);
        assert_eq!(p.learned_queued, frame_len(100), "node 4's queue went out");
        p.on_connected(t2.seq, ConnId(8), &beat(), &mut s);
        p.remove(far(3), &mut s);
        assert_eq!(p.learned_queued, 0, "a dropped link gives its bytes back");

        // Idle close: only after `learned_idle_ms` without a send (node 4
        // last sent at 0).
        let idle = idle_ms * 1_000_000;
        let mut s = IoSink::new(Mono(idle - 1), 0, 0);
        p.close_idle(&mut s);
        assert!(s.out.is_empty() && p.is_up(far(4)));
        let mut s = IoSink::new(Mono(idle), 0, 0);
        p.close_idle(&mut s);
        assert_eq!(s.out, vec![Output::Close { conn: ConnId(7) }], "this DC's link 8 stays");
        assert!(!p.is_up(far(4)) && p.has_addr(far(4)), "closed, address kept");
        assert_eq!(p.on_closed(ConnId(7), Mono(idle)), None, "its close is not a failure");
        s.out.clear();
        assert!(p.send(far(4), &hello(), &mut s));
        assert!(s.out.iter().any(|o| matches!(o, Output::Connect { .. })), "the next send opens it again");
    }

    #[test]
    fn a_gone_peer_is_dropped_with_its_queue() {
        // No link, queue or reconnect is kept for a removed peer.
        let mut p = Peers::new(NodeId(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        let mut s = IoSink::new(Mono(0), 0, 0);
        // Up: closed and dropped.
        p.set_addr(NodeId(2), "a:1".into(), &mut s);
        p.send(NodeId(2), &hello(), &mut s);
        let t = connect_token(&s.out);
        p.on_connected(t.seq, ConnId(5), &beat(), &mut s);
        s.out.clear();
        p.remove(NodeId(2), &mut s);
        assert!(s.out.iter().any(|o| matches!(o, Output::Close { conn: ConnId(5) })), "{:?}", s.out);
        assert!(!p.is_up(NodeId(2)) && !p.owns_conn(ConnId(5)));
        // Connecting with a frame queued: the queue goes, and the connect's
        // completion is stale.
        s.out.clear();
        p.set_addr(NodeId(3), "b:1".into(), &mut s);
        p.send(NodeId(3), &hello(), &mut s);
        let t = connect_token(&s.out);
        assert!(p.pending_bytes() > 0);
        p.remove(NodeId(3), &mut s);
        assert_eq!(p.pending_bytes(), 0);
        assert!(!p.owns_token(t.seq));
        assert_eq!(p.on_connected(t.seq, ConnId(6), &beat(), &mut s), None);
        // Nothing to reconnect later; an unknown peer is a no-op.
        let mut later = IoSink::new(Mono(u64::MAX / 2), 0, 100);
        p.tick(&mut later);
        assert!(!later.out.iter().any(|o| matches!(o, Output::Connect { .. })));
        p.remove(NodeId(9), &mut s);
        assert!(p.describe().is_empty());
    }

    #[test]
    fn messages_to_an_open_link_join_one_send_in_order() {
        use plinth_core::{DcId, GroupId, StreamKey};
        use plinth_wire::{from_bytes, FrameReader};
        use prost::Message as _;
        const SK: StreamKey = StreamKey { src_dc: DcId(1), src_group: GroupId(1), dst_dc: DcId(2), dst_group: GroupId(2) };
        let mut p = Peers::new(NodeId(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        let mut s = IoSink::new(Mono(0), 0, 0);
        p.set_addr(NodeId(2), "a:1".into(), &mut s);
        p.send(NodeId(2), &hello(), &mut s);
        let t = connect_token(&s.out);
        p.on_connected(t.seq, ConnId(5), &beat(), &mut s);
        let mut s = IoSink::new(Mono(0), 0, 50);
        let m = RaftMessage { to: 2, from: 1, term: 3, ..Default::default() };
        assert!(p.send_raft(NodeId(2), GroupId(4), &m, &mut s));
        assert!(p.send(NodeId(2), &PeerMsg::NotHere { stream: SK }, &mut s));
        assert_eq!(s.out.len(), 1, "one Send for both");
        let Output::Send { conn: ConnId(5), data } = &s.out[0] else { panic!("not a send: {:?}", s.out) };
        let mut fr = FrameReader::new(1 << 20);
        fr.push(data);
        let first = fr.next_frame().expect("ok").expect("frame");
        assert_eq!(from_bytes::<PeerMsg>(&first), Ok(PeerMsg::Raft { group: GroupId(4), msg: m.encode_to_vec() }));
        let second = fr.next_frame().expect("ok").expect("frame");
        assert!(matches!(from_bytes::<PeerMsg>(&second), Ok(PeerMsg::NotHere { .. })));
    }

    #[test]
    fn backoff_after_failure() {
        let mut p = Peers::new(NodeId(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        let mut s = IoSink::new(Mono(0), 0, 0);
        p.set_addr(NodeId(2), "a:1".into(), &mut s);
        p.send(NodeId(2), &hello(), &mut s);
        let t = connect_token(&s.out);
        assert_eq!(p.on_connect_failed(t.seq, Mono(0)), Some(NodeId(2)));
        let mut s = IoSink::new(Mono(10_000_000), 0, 10);
        p.tick(&mut s);
        assert!(s.out.is_empty(), "still backing off at 10 ms");
        let mut s = IoSink::new(Mono(60_000_000), 0, 20);
        p.tick(&mut s);
        connect_token(&s.out);
    }

    /// A peer that was down for long is back and says `Hello`: the link to it
    /// is tried at once, and again soon if that fails.
    #[test]
    fn a_peers_hello_ends_the_wait_of_the_link_to_it() {
        let mut p = Peers::new(NodeId(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        let (peer, mut now) = (NodeId(2), 0);
        let mut s = IoSink::new(Mono(0), 0, 0);
        p.set_addr(peer, "a:1".into(), &mut s);
        p.send(peer, &hello(), &mut s);
        for i in 1..=10 {
            p.on_connect_failed(connect_token(&s.out).seq, Mono(now));
            now += BACKOFF_MAX_MS * 1_000_000;
            s = IoSink::new(Mono(now), 0, i * 10);
            p.tick(&mut s);
        }
        let hung = connect_token(&s.out);
        p.on_connect_failed(hung.seq, Mono(now));
        let at = |ms: u64, ids: u64| IoSink::new(Mono(now + ms * 1_000_000), 0, ids);
        let mut s = at(1_000, 200);
        p.tick(&mut s);
        assert!(s.out.is_empty(), "it waits longer by now");
        p.runs(peer, &mut s);
        let first = connect_token(&s.out);
        // That one hangs, and the peer says so again.
        let mut s = at(2_000, 300);
        p.runs(peer, &mut s);
        let second = connect_token(&s.out);
        let mut s = at(2_000, 400);
        assert_eq!(p.on_connected(first.seq, ConnId(4), &beat(), &mut s), None);
        assert!(matches!(s.out[..], [Output::Close { conn: ConnId(4) }]), "{:?}", s.out);
        p.on_connect_failed(second.seq, at(2_000, 0).now);
        let mut s = at(2_100, 500);
        p.tick(&mut s);
        let third = connect_token(&s.out);
        assert_eq!(p.on_connected(third.seq, ConnId(5), &beat(), &mut s), Some(peer));
        let mut s = at(3_000, 600);
        p.runs(peer, &mut s);
        assert!(s.out.is_empty() && p.is_up(peer), "an open link stays: {:?}", s.out);
        // With nothing to send, the next frame opens it.
        p.on_closed(ConnId(5), s.now);
        p.runs(peer, &mut s);
        p.runs(NodeId(3), &mut s);
        assert!(s.out.is_empty(), "{:?}", s.out);
        p.send(peer, &hello(), &mut s);
        connect_token(&s.out);
    }

    #[test]
    fn closed_link_reconnects_on_traffic() {
        let mut p = Peers::new(NodeId(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        let mut s = IoSink::new(Mono(0), 0, 0);
        p.set_addr(NodeId(2), "a:1".into(), &mut s);
        p.send(NodeId(2), &hello(), &mut s);
        let t = connect_token(&s.out);
        p.on_connected(t.seq, ConnId(5), &beat(), &mut s);
        assert!(p.owns_conn(ConnId(5)));
        assert_eq!(p.on_closed(ConnId(5), Mono(0)), Some(NodeId(2)));
        assert!(!p.is_up(NodeId(2)));
    }

    #[test]
    fn pending_is_bounded() {
        let mut p = Peers::new(NodeId(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        let mut s = IoSink::new(Mono(0), 0, 0);
        let big = PeerMsg::Raft { group: GroupId(1), msg: vec![0; PEER_PENDING_MAX / 2] };
        assert!(p.send(NodeId(2), &big, &mut s));
        assert!(!p.send(NodeId(2), &big, &mut s));
    }

    /// Nodes in the order `tick` connects them, after links to `nodes`
    /// (added in this order) failed their first connect.
    fn reconnect_order(nodes: &[u64]) -> Vec<String> {
        let mut p = Peers::new(NodeId(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        let mut s = IoSink::new(Mono(0), 0, 0);
        for &n in nodes {
            p.set_addr(NodeId(n), format!("n{}:1", n), &mut s);
            p.send(NodeId(n), &hello(), &mut s);
        }
        let tokens: Vec<u64> = s
            .out
            .iter()
            .filter_map(|o| match o {
                Output::Connect { token, .. } => Some(token.seq),
                _ => None,
            })
            .collect();
        for seq in tokens {
            p.on_connect_failed(seq, Mono(0));
        }
        let mut s = IoSink::new(Mono(60_000_000), 0, 100);
        p.tick(&mut s);
        let lines = p.describe();
        assert!(lines.windows(2).all(|w| w[0] < w[1]), "described in node order: {:?}", lines);
        s.out
            .iter()
            .filter_map(|o| match o {
                Output::Connect { token, addr } => Some(format!("{}@{}", addr, token.seq)),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn reconnects_go_out_in_node_order() {
        let a = reconnect_order(&[4, 2, 3]);
        assert_eq!(a, vec!["n2:1@101", "n3:1@102", "n4:1@103"]);
        assert_eq!(a, reconnect_order(&[3, 4, 2]));
    }

    #[test]
    fn stale_connect_is_closed() {
        let mut p = Peers::new(NodeId(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        let mut s = IoSink::new(Mono(0), 0, 0);
        p.set_addr(NodeId(2), "a:1".into(), &mut s);
        p.send(NodeId(2), &hello(), &mut s);
        let t = connect_token(&s.out);
        p.on_connect_failed(t.seq, Mono(0));
        s.out.clear();
        assert_eq!(p.on_connected(t.seq, ConnId(9), &beat(), &mut s), None);
        assert_eq!(s.out, vec![Output::Close { conn: ConnId(9) }]);
    }

    fn raft(t: MessageType, entries: usize) -> RaftMessage {
        let e = raft::eraftpb::Entry { data: vec![7; 10].into(), ..Default::default() };
        RaftMessage { msg_type: t as i32, to: 2, from: 1, term: 3, entries: vec![e; entries], ..Default::default() }
    }

    const SK: plinth_core::StreamKey = plinth_core::StreamKey {
        src_dc: plinth_core::DcId(1),
        src_group: GroupId(1),
        dst_dc: plinth_core::DcId(2),
        dst_group: GroupId(2),
    };

    /// The frames in `data`, decoded.
    fn frames(data: &[u8]) -> Vec<PeerMsg> {
        use plinth_wire::{from_bytes, FrameReader};
        let mut fr = FrameReader::new(1 << 20);
        fr.push(data);
        let mut v = Vec::new();
        while let Ok(Some(f)) = fr.next_frame() {
            v.push(from_bytes::<PeerMsg>(&f).expect("peer frame"));
        }
        v
    }

    /// `m` of group 1 as the receiver decodes it.
    fn as_frame(m: &RaftMessage) -> PeerMsg {
        use prost::Message as _;
        PeerMsg::Raft { group: GroupId(1), msg: m.encode_to_vec() }
    }

    /// Each output as (bulk?, its frames); other outputs are left out.
    fn sends(out: &[Output]) -> Vec<(bool, Vec<PeerMsg>)> {
        out.iter()
            .filter_map(|o| match o {
                Output::Send { data, .. } => Some((false, frames(data))),
                Output::SendBulk { data, .. } => Some((true, frames(data))),
                _ => None,
            })
            .collect()
    }

    /// The link to node 2 up on conn 5.
    fn up(p: &mut Peers) {
        let mut s = IoSink::new(Mono(0), 0, 0);
        p.set_addr(NodeId(2), "a:1".into(), &mut s);
        p.send(NodeId(2), &hello(), &mut s);
        let t = connect_token(&s.out);
        let mut s = IoSink::new(Mono(0), 0, 10);
        assert_eq!(p.on_connected(t.seq, ConnId(5), &beat(), &mut s), Some(NodeId(2)));
    }

    #[test]
    fn frames_pick_their_class() {
        for t in [MessageType::MsgAppend, MessageType::MsgSnapshot] {
            assert_eq!(raft_class(&raft(t, 0)), Class::Bulk, "{:?}", t);
            assert_eq!(raft_class(&raft(t, 3)), Class::Bulk, "{:?}", t);
        }
        for t in [
            MessageType::MsgHeartbeat,
            MessageType::MsgHeartbeatResponse,
            MessageType::MsgRequestVote,
            MessageType::MsgRequestVoteResponse,
            MessageType::MsgRequestPreVote,
            MessageType::MsgRequestPreVoteResponse,
            MessageType::MsgAppendResponse,
            MessageType::MsgReadIndex,
            MessageType::MsgReadIndexResp,
            MessageType::MsgTimeoutNow,
        ] {
            assert_eq!(raft_class(&raft(t, 0)), Class::Control, "{:?}", t);
        }
        use plinth_core::{MoveUnit, StreamSeq, VShardId};
        let stream = SK;
        assert_eq!(peer_class(&PeerMsg::Deliveries { stream, acked: StreamSeq(0), epoch: 0, bases: Vec::new(), entries: Vec::new(), skipped: Vec::new(), restores: Vec::new() }), Class::Bulk);
        assert_eq!(peer_class(&PeerMsg::Raft { group: GroupId(1), msg: Vec::new() }), Class::Bulk);
        assert_eq!(peer_class(&PeerMsg::Ack { stream, applied: StreamSeq(1), epoch: 0, bounced: Vec::new(), moved: Vec::new(), owners: Vec::new(), restores: Vec::new() }), Class::Control);
        let bounced = vec![plinth_core::engine::StreamEntry {
            seq: StreamSeq(1),
            key: plinth_core::Key::new(0, 1),
            item: plinth_kvtest::KvItem::Refund { amount: 1 },
            unblocks: false,
        }];
        assert_eq!(peer_class(&PeerMsg::Ack { stream, applied: StreamSeq(1), epoch: 0, bounced, moved: Vec::new(), owners: Vec::new(), restores: Vec::new() }), Class::Bulk, "bodies go bulk");
        assert_eq!(peer_class(&PeerMsg::NotHere { stream }), Class::Control);
        assert_eq!(peer_class(&PeerMsg::Resume { stream, applied: StreamSeq(1), epoch: 0 }), Class::Control);
        assert_eq!(peer_class(&PeerMsg::Paused { stream, ms: 50 }), Class::Control);
        let unit = MoveUnit::VShard(VShardId(1));
        assert_eq!(peer_class(&PeerMsg::DrainQuery { group: GroupId(1), unit, asker: GroupId(2), ctx: 1 }), Class::Control);
        assert_eq!(peer_class(&PeerMsg::Drained { asker: GroupId(2), unit, ctx: 1, drained: true, let_go: false }), Class::Control);
        assert_eq!(peer_class(&PeerMsg::Durable { marks: Vec::new() }), Class::Control);
        assert_eq!(peer_class(&hello()), Class::Control);
    }

    /// On an open link, bulk frames join one `SendBulk` in their order and
    /// control frames one `Send` (which the runtime sends ahead of bulk
    /// bytes it has not handed to the kernel).
    #[test]
    fn each_class_keeps_its_order_on_one_connection() {
        let mut p = Peers::new(NodeId(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        up(&mut p);
        let mut s = IoSink::new(Mono(0), 0, 20);
        let (a1, a2, hb) = (raft(MessageType::MsgAppend, 1), raft(MessageType::MsgAppend, 2), raft(MessageType::MsgHeartbeat, 0));
        let run = PeerMsg::Deliveries { stream: SK, acked: plinth_core::StreamSeq(0), epoch: 0, bases: Vec::new(), entries: Vec::new(), skipped: Vec::new(), restores: Vec::new() };
        assert!(p.send_raft(NodeId(2), GroupId(1), &a1, &mut s));
        assert!(p.send_raft(NodeId(2), GroupId(1), &hb, &mut s));
        assert!(p.send(NodeId(2), &run, &mut s));
        assert!(p.send_raft(NodeId(2), GroupId(1), &a2, &mut s));
        assert!(p.send(NodeId(2), &PeerMsg::NotHere { stream: SK }, &mut s));
        assert!(s.out.iter().all(|o| matches!(o, Output::Send { conn: ConnId(5), .. } | Output::SendBulk { conn: ConnId(5), .. })), "{:?}", s.out);
        assert_eq!(sends(&s.out), vec![
            (true, vec![as_frame(&a1), run, as_frame(&a2)]),
            (false, vec![as_frame(&hb), PeerMsg::NotHere { stream: SK }]),
        ]);
    }

    /// Frames queued while the link was down go out after `Hello` control
    /// first, each class in its order.
    #[test]
    fn reconnect_sends_queued_control_frames_first() {
        let mut p = Peers::new(NodeId(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        up(&mut p);
        assert_eq!(p.on_closed(ConnId(5), Mono(0)), Some(NodeId(2)));
        let mut s = IoSink::new(Mono(0), 0, 20);
        let (a1, a2, vote) = (raft(MessageType::MsgAppend, 1), raft(MessageType::MsgAppend, 2), raft(MessageType::MsgRequestVote, 0));
        let ack = PeerMsg::Ack { stream: SK, applied: plinth_core::StreamSeq(4), epoch: 0, bounced: Vec::new(), moved: Vec::new(), owners: Vec::new(), restores: Vec::new() };
        assert!(p.send_raft(NodeId(2), GroupId(1), &a1, &mut s));
        assert!(p.send_raft(NodeId(2), GroupId(1), &vote, &mut s));
        assert!(p.send_raft(NodeId(2), GroupId(1), &a2, &mut s));
        assert!(p.send(NodeId(2), &ack, &mut s));
        assert!(s.out.is_empty(), "inside the backoff: {:?}", s.out);
        let mut s = IoSink::new(Mono(60_000_000), 0, 30);
        p.tick(&mut s);
        let t = connect_token(&s.out);
        let mut s = IoSink::new(Mono(60_000_000), 0, 40);
        assert_eq!(p.on_connected(t.seq, ConnId(7), &beat(), &mut s), Some(NodeId(2)));
        assert_eq!(p.pending_bytes(), 0);
        let got: Vec<(bool, PeerMsg)> = sends(&s.out).into_iter().flat_map(|(bulk, f)| f.into_iter().map(move |m| (bulk, m))).collect();
        assert_eq!(got, vec![
            (false, PeerMsg::Hello { node: NodeId(1), addr: "me:1".into() }),
            (false, PeerMsg::Beat { disk: plinth_core::control::DiskSpace::Ok, slow: false, unfit: false, clock_ms: 7, periodic: false }),
            (false, as_frame(&vote)),
            (false, ack),
            (true, as_frame(&a1)),
            (true, as_frame(&a2)),
        ]);
    }

    /// While the link is down a full bulk queue drops bulk frames only:
    /// control frames still queue, and go out first on connect.
    #[test]
    fn full_bulk_queue_leaves_room_for_control() {
        let mut p = Peers::new(NodeId(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        let mut s = IoSink::new(Mono(0), 0, 0);
        let big = PeerMsg::Raft { group: GroupId(1), msg: vec![0; PEER_PENDING_MAX / 2] };
        assert!(p.send(NodeId(2), &big, &mut s));
        assert!(!p.send(NodeId(2), &big, &mut s), "bulk queue full");
        assert!(p.send_raft(NodeId(2), GroupId(1), &raft(MessageType::MsgRequestVote, 0), &mut s), "control still queues");
        assert!(p.send(NodeId(2), &PeerMsg::NotHere { stream: SK }, &mut s));
        assert!(p.pending_bytes() > PEER_PENDING_MAX / 2);
        p.set_addr(NodeId(2), "a:1".into(), &mut s);
        let t = connect_token(&s.out);
        let mut s = IoSink::new(Mono(0), 0, 10);
        p.on_connected(t.seq, ConnId(5), &beat(), &mut s);
        let kinds: Vec<bool> = sends(&s.out).into_iter().map(|(bulk, _)| bulk).collect();
        assert_eq!(kinds, vec![false, false, false, true], "hello, vote, NotHere, then the bulk frame");
    }

    /// What was said to a node that is away is not told to it hours later: it
    /// hears what holds when it is back. Each such frame still tries the link.
    #[test]
    fn what_only_holds_now_does_not_wait_for_a_link() {
        let mut p = Peers::new(NodeId(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        up(&mut p);
        let broke = Mono(1_000_000_000);
        assert_eq!(p.on_closed(ConnId(5), broke), Some(NodeId(2)));
        let mut s = IoSink::new(broke, 0, 20);
        let vote = raft(MessageType::MsgRequestVote, 0);
        assert!(p.send_raft(NodeId(2), GroupId(1), &vote, &mut s));
        // It may be back at once.
        let answer = raft(MessageType::MsgHeartbeatResponse, 0);
        assert!(p.send_raft(NodeId(2), GroupId(1), &answer, &mut s));
        assert!(!p.send(NodeId(2), &beat(), &mut s), "an old clock is queued");
        assert!(s.out.is_empty(), "inside the backoff: {:?}", s.out);
        let queued = p.pending_bytes();
        let mut s = IoSink::new(broke.plus_ms(BRIEF_MS), 0, 30);
        for _ in 0..1_000 {
            for t in [MessageType::MsgHeartbeat, MessageType::MsgHeartbeatResponse, MessageType::MsgTimeoutNow] {
                assert!(!p.send_raft(NodeId(2), GroupId(1), &raft(t, 0), &mut s), "{t:?} is queued");
            }
            assert!(!p.send(NodeId(2), &beat(), &mut s), "an old clock is queued");
        }
        assert_eq!(p.pending_bytes(), queued);
        let t = connect_token(&s.out);
        let mut s = IoSink::new(broke.plus_ms(BRIEF_MS), 0, 40);
        assert_eq!(p.on_connected(t.seq, ConnId(7), &beat(), &mut s), Some(NodeId(2)));
        let now = PeerMsg::Beat { disk: plinth_core::control::DiskSpace::Ok, slow: false, unfit: false, clock_ms: 7, periodic: false };
        assert_eq!(sends(&s.out), vec![(false, vec![hello(), now]), (false, vec![as_frame(&vote)]), (false, vec![as_frame(&answer)])]);
    }

    /// Held frames wait for `flush_held`, which sends them in one send per
    /// class however many were held: control first, then bulk in order.
    #[test]
    fn held_frames_go_in_one_send_per_class_at_the_flush() {
        let mut p = Peers::new(NodeId(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        up(&mut p);
        let mut s = IoSink::new(Mono(5), 0, 20);
        let (a1, a2, r1, r2) = (raft(MessageType::MsgAppend, 1), raft(MessageType::MsgAppend, 2), raft(MessageType::MsgAppendResponse, 0), raft(MessageType::MsgAppendResponse, 0));
        assert_eq!(p.held_since(), None);
        assert!(p.hold_raft(NodeId(2), GroupId(1), &a1, &mut s));
        assert!(p.hold_raft(NodeId(2), GroupId(1), &r1, &mut s));
        let mut s = IoSink::new(Mono(9), 0, 30);
        assert!(p.hold_raft(NodeId(2), GroupId(1), &a2, &mut s));
        assert!(p.hold_raft(NodeId(2), GroupId(1), &r2, &mut s));
        assert!(s.out.is_empty(), "held: {:?}", s.out);
        assert_eq!(p.held_since(), Some(Mono(5)), "since the first held frame");
        p.flush_held(&mut s);
        assert_eq!(sends(&s.out), vec![(false, vec![as_frame(&r1), as_frame(&r2)]), (true, vec![as_frame(&a1), as_frame(&a2)])]);
        assert_eq!(p.held_since(), None);
        let mut s = IoSink::new(Mono(10), 0, 40);
        p.flush_held(&mut s);
        assert!(s.out.is_empty(), "nothing held: {:?}", s.out);
    }

    /// Held appends of many groups leave a buffer at a time, in order: in
    /// one buffer they would be lost together (`BULK_JOIN_MAX`).
    #[test]
    fn many_held_appends_leave_in_several_sends() {
        let mut p = Peers::new(NodeId(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        up(&mut p);
        let mut s = IoSink::new(Mono(5), 0, 20);
        for group in 0..40 {
            assert!(p.hold(NodeId(2), &PeerMsg::Raft { group: GroupId(group), msg: vec![0; 1 << 19] }, &mut s));
        }
        assert!(p.hold(NodeId(2), &PeerMsg::NotHere { stream: SK }, &mut s));
        p.flush_held(&mut s);
        let sizes: Vec<usize> = s.out.iter().map(|o| if let Output::SendBulk { data, .. } | Output::Send { data, .. } = o { data.len() } else { 0 }).collect();
        assert!(sizes.iter().all(|n| *n <= plinth_core::limits::SEND_QUEUE_MAX / 4), "{sizes:?}");
        let groups: Vec<u64> = sends(&s.out).into_iter().flat_map(|(_, f)| f).filter_map(|m| if let PeerMsg::Raft { group, .. } = m { Some(group.0) } else { None }).collect();
        assert_eq!(groups, (0..40).collect::<Vec<_>>());
        assert_eq!(sends(&s.out).iter().filter(|(bulk, _)| !bulk).count(), 1, "the control frame, once");
    }

    /// A bulk frame sent at once goes after the link's held bulk frames, so
    /// appends keep their order; a control frame sent at once goes alone.
    #[test]
    fn a_bulk_frame_sent_at_once_follows_the_held_bulk_frames() {
        let mut p = Peers::new(NodeId(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        up(&mut p);
        let mut s = IoSink::new(Mono(5), 0, 20);
        let (a1, a2, snap, hb) = (raft(MessageType::MsgAppend, 1), raft(MessageType::MsgAppend, 2), raft(MessageType::MsgSnapshot, 0), raft(MessageType::MsgHeartbeat, 0));
        assert!(p.hold_raft(NodeId(2), GroupId(1), &a1, &mut s));
        assert!(p.hold_raft(NodeId(2), GroupId(1), &a2, &mut s));
        assert!(p.send_raft(NodeId(2), GroupId(1), &hb, &mut s));
        assert!(p.send_raft(NodeId(2), GroupId(1), &snap, &mut s));
        assert_eq!(sends(&s.out), vec![(false, vec![as_frame(&hb)]), (true, vec![as_frame(&a1), as_frame(&a2), as_frame(&snap)])]);
        let mut s = IoSink::new(Mono(6), 0, 30);
        p.flush_held(&mut s);
        assert!(s.out.is_empty(), "sent already: {:?}", s.out);
    }

    /// A link that is not up queues a held frame as any frame, and sends it
    /// on connect; a link that went down before the flush drops its held
    /// frames (Raft sends them again).
    #[test]
    fn held_frames_of_a_link_that_is_down_queue_or_drop() {
        let mut p = Peers::new(NodeId(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        up(&mut p);
        let a1 = raft(MessageType::MsgAppend, 1);
        let mut s = IoSink::new(Mono(5), 0, 20);
        assert!(p.hold_raft(NodeId(2), GroupId(1), &a1, &mut s));
        assert_eq!(p.on_closed(ConnId(5), Mono(6)), Some(NodeId(2)));
        let mut s = IoSink::new(Mono(7), 0, 30);
        p.flush_held(&mut s);
        assert!(s.out.is_empty(), "dropped with the link: {:?}", s.out);
        assert!(p.hold_raft(NodeId(2), GroupId(1), &a1, &mut s));
        assert_eq!(p.held_since(), None, "queued, not held");
        assert!(p.pending_bytes() > 0);
    }

    /// Changing the address of an open link detaches and closes the old
    /// connection immediately, drops stale held frames, routes subsequent
    /// same-turn sends to the new address instead of the closing connection,
    /// and ignores the later `Closed` event for the old connection.
    #[test]
    fn set_addr_on_up_link_detaches_old_conn_and_connects_to_new_addr() {
        let mut p = Peers::new(NodeId(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        up(&mut p);
        let mut s = IoSink::new(Mono(100), 0, 20);
        assert!(p.hold_raft(NodeId(2), GroupId(1), &raft(MessageType::MsgAppend, 1), &mut s));
        s.out.clear();

        p.set_addr(NodeId(2), "b:2".into(), &mut s);
        assert_eq!(s.out, vec![Output::Close { conn: ConnId(5) }]);
        assert!(!p.is_up(NodeId(2)), "old conn must no longer be Up");
        assert!(!p.owns_conn(ConnId(5)), "old conn must be detached from by_conn");

        // Same-turn send before Input::Closed arrives must queue and dial the
        // new address, never emit Output::Send on the closed old connection.
        s.out.clear();
        assert!(p.send(NodeId(2), &hello(), &mut s));
        assert!(
            !s.out.iter().any(|o| matches!(o, Output::Send { conn, .. } | Output::SendBulk { conn, .. } if *conn == ConnId(5))),
            "must not send on closed old conn: {:?}",
            s.out
        );
        let t2 = match s.out.as_slice() {
            [Output::Connect { token, addr }] if addr == "b:2" => *token,
            other => panic!("expected Connect to b:2, got {other:?}"),
        };

        // Late Closed for the old connection is not a link failure.
        assert_eq!(p.on_closed(ConnId(5), Mono(100)), None);
        assert!(!p.is_down(NodeId(2)), "intentional address change must not back off");

        let mut s = IoSink::new(Mono(100), 0, 30);
        assert_eq!(p.on_connected(t2.seq, ConnId(6), &beat(), &mut s), Some(NodeId(2)));
        assert_eq!(sends(&s.out).len(), 2, "hello+beat and queued frame flushed on new conn");

        // Stale held frame from the closed old link must not flush onto the new conn.
        let mut s = IoSink::new(Mono(101), 0, 40);
        p.flush_held(&mut s);
        assert!(s.out.is_empty(), "old held frames must be dropped: {:?}", s.out);
    }

    /// Changing the address while a connect to the old address is in flight
    /// cancels the stale connect token, immediately dials the new address if
    /// frames wait, and rejects late completions or failures of the old token.
    #[test]
    fn set_addr_on_connecting_link_cancels_stale_connect_and_connects_to_new_addr() {
        let mut p = Peers::new(NodeId(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        let mut s = IoSink::new(Mono(0), 0, 0);
        p.set_addr(NodeId(2), "old:1".into(), &mut s);
        assert!(p.send(NodeId(2), &hello(), &mut s));
        let t1 = connect_token(&s.out);
        assert!(p.owns_token(t1.seq));

        s.out.clear();
        p.set_addr(NodeId(2), "new:2".into(), &mut s);
        assert!(!p.owns_token(t1.seq), "stale connect token must be cancelled");
        let t2 = match s.out.as_slice() {
            [Output::Connect { token, addr }] if addr == "new:2" => *token,
            other => panic!("expected immediate Connect to new:2, got {other:?}"),
        };
        assert!(p.owns_token(t2.seq));

        // Stale connect completing late must be closed and ignored.
        s.out.clear();
        assert_eq!(p.on_connected(t1.seq, ConnId(8), &beat(), &mut s), None);
        assert_eq!(s.out, vec![Output::Close { conn: ConnId(8) }]);
        assert!(!p.is_up(NodeId(2)));

        // Stale connect failing late on another peer must also be ignored.
        let mut s = IoSink::new(Mono(10), 0, 20);
        p.set_addr(NodeId(3), "old:3".into(), &mut s);
        assert!(p.send(NodeId(3), &hello(), &mut s));
        let old3 = connect_token(&s.out);
        s.out.clear();
        p.set_addr(NodeId(3), "new:3".into(), &mut s);
        assert_eq!(p.on_connect_failed(old3.seq, Mono(10)), None);
        assert!(!p.is_down(NodeId(3)));

        // New connect succeeds and flushes the queued frame.
        let mut s = IoSink::new(Mono(20), 0, 30);
        assert_eq!(p.on_connected(t2.seq, ConnId(9), &beat(), &mut s), Some(NodeId(2)));
        assert!(p.is_up(NodeId(2)));
        assert_eq!(sends(&s.out).len(), 2, "hello+beat and queued frame");
    }

    /// After `remove` (`ToEngine::PeerGone`) drops a departed same-DC peer,
    /// subsequent Raft/peer sends must not re-create an `addr: None` link or
    /// leak pending bytes; a returning peer named via `set_addr` works again.
    /// An unknown same-DC peer that never gets `set_addr` is also evicted by
    /// `close_idle` once its startup grace window passes.
    #[test]
    fn gone_same_dc_peer_does_not_recreate_addr_none_link_or_leak_queue() {
        let mut p = Peers::new(own(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        let mut s = IoSink::new(Mono(0), 0, 0);
        p.set_addr(own(3), "n3:1".into(), &mut s);
        assert!(p.send(own(3), &hello(), &mut s));
        let t = connect_token(&s.out);
        p.on_connected(t.seq, ConnId(5), &beat(), &mut s);

        // Peer leaves etcd (`ToEngine::PeerGone`).
        s.out.clear();
        p.remove(own(3), &mut s);
        assert_eq!(p.pending_bytes(), 0);
        assert!(p.describe().is_empty());

        // Continued Raft/peer traffic while the peer is still in Raft membership
        // must drop instead of re-creating an `addr: None` link and leaking up
        // to 16 MiB.
        let big = PeerMsg::Raft { group: GroupId(1), msg: vec![0; 1 << 20] };
        let vote = raft(MessageType::MsgRequestVote, 0);
        assert!(!p.send(own(3), &big, &mut s), "removed same-DC peer must not re-create an addr: None queue");
        assert!(!p.send_raft(own(3), GroupId(1), &vote, &mut s), "removed same-DC peer must drop Raft frames");
        assert!(!p.hold_raft(own(3), GroupId(1), &raft(MessageType::MsgAppend, 1), &mut s), "removed same-DC peer must drop held frames");
        assert_eq!(p.pending_bytes(), 0);
        assert!(p.describe().is_empty(), "must not re-create link entry: {:?}", p.describe());

        // If the peer later returns in etcd (`ToEngine::PeerAddr`), it connects again.
        s.out.clear();
        p.set_addr(own(3), "n3:2".into(), &mut s);
        assert!(p.send(own(3), &hello(), &mut s), "peer returning via set_addr must work again");
        assert_eq!(connect_token(&s.out).tag, tag::CONNECT);

        // Startup dead voter (never received `PeerAddr` or `PeerGone`): queues
        // briefly before `PeerAddr`, then is evicted by `close_idle` and stays dropped.
        let mut p2 = Peers::new(own(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        let mut s = IoSink::new(Mono(0), 0, 100);
        assert!(p2.send(own(4), &big, &mut s), "fresh same-DC peer queues during startup grace window");
        assert!(p2.pending_bytes() >= 1 << 20);
        let mut s = IoSink::new(Mono(1_000 * 1_000_000), 0, 110);
        p2.tick(&mut s);
        assert!(s.out.is_empty());
        p2.close_idle(&mut s);
        assert!(p2.pending_bytes() >= 1 << 20, "still inside startup grace window");
        let mut s = IoSink::new(Mono(10_000 * 1_000_000), 0, 120);
        p2.close_idle(&mut s);
        assert_eq!(p2.pending_bytes(), 0, "stale addr: None link must be evicted");
        assert!(p2.describe().is_empty());
        assert!(!p2.send(own(4), &big, &mut s), "evicted unknown same-DC peer must not re-leak");
        assert_eq!(p2.pending_bytes(), 0);
    }

    /// `Peers::on_closed` must clear `link.held` so pre-disconnect held
    /// `MsgAppend` and `Follow` frames are never sent onto a reconnected link
    /// after newer queued frames.
    #[test]
    fn on_closed_clears_held_frames_before_reconnect() {
        let mut p = Peers::new(NodeId(1), "me:1".into(), 8, PEER_PENDING_MAX, 60_000);
        up(&mut p);
        let a1 = RaftMessage { msg_type: MessageType::MsgAppend as i32, to: 2, from: 1, term: 3, index: 10, ..Default::default() };
        let a2 = RaftMessage { msg_type: MessageType::MsgAppend as i32, to: 2, from: 1, term: 3, index: 11, ..Default::default() };
        let a3 = RaftMessage { msg_type: MessageType::MsgAppend as i32, to: 2, from: 1, term: 3, index: 12, ..Default::default() };
        let f1 = PeerMsg::Follow { group: GroupId(1), term: 3, mode: plinth_core::config::FollowerApply::Full, durable: 10 };
        let f2 = PeerMsg::Follow { group: GroupId(1), term: 3, mode: plinth_core::config::FollowerApply::Full, durable: u64::MAX };

        // Hold older frames while ConnId(5) is up.
        let mut s = IoSink::new(Mono(5), 0, 20);
        assert!(p.hold_raft(NodeId(2), GroupId(1), &a1, &mut s));
        assert!(p.hold(NodeId(2), &f1, &mut s));
        assert!(s.out.is_empty(), "held while up");

        // Link closes before the replica flush timer fires.
        assert_eq!(p.on_closed(ConnId(5), Mono(6)), Some(NodeId(2)));

        // Newer frames arrive while down and queue in link.{control,bulk}.
        let mut s = IoSink::new(Mono(7), 0, 30);
        assert!(p.hold_raft(NodeId(2), GroupId(1), &a2, &mut s));
        assert!(p.hold(NodeId(2), &f2, &mut s));

        // Fast reconnect before flush_held flushes the newer queued frames.
        let mut s = IoSink::new(Mono(8), 0, 40);
        p.runs(NodeId(2), &mut s);
        let t = connect_token(&s.out);
        let mut s = IoSink::new(Mono(9), 0, 50);
        assert_eq!(p.on_connected(t.seq, ConnId(6), &beat(), &mut s), Some(NodeId(2)));
        let connected_frames: Vec<(bool, PeerMsg)> = sends(&s.out).into_iter().flat_map(|(bulk, f)| f.into_iter().map(move |m| (bulk, m))).collect();
        assert!(connected_frames.contains(&(false, f2)));
        assert!(connected_frames.contains(&(true, as_frame(&a2))));

        // Neither flush_held_to, flush_held, nor a subsequent bulk send may
        // emit the stale pre-disconnect held frames (a1, f1) onto ConnId(6).
        let mut s = IoSink::new(Mono(10), 0, 60);
        p.flush_held_to(NodeId(2), &mut s);
        assert!(s.out.is_empty(), "stale held frames leaked via flush_held_to: {:?}", sends(&s.out));
        p.flush_held(&mut s);
        assert!(s.out.is_empty(), "stale held frames leaked via flush_held: {:?}", sends(&s.out));
        assert!(p.send_raft(NodeId(2), GroupId(1), &a3, &mut s));
        assert_eq!(sends(&s.out), vec![(true, vec![as_frame(&a3)])], "only a3 must be sent, never stale a1");
    }

    /// A same-DC peer removed by `PeerGone` or evicted by `close_idle` after
    /// `NO_ADDR_TTL_NS` stays `is_down` until `set_addr` names it again; an
    /// evicted other-DC learned link does not become `is_down`.
    #[test]
    fn gone_same_dc_peer_stays_down_until_set_addr() {
        let mut p = Peers::new(own(1), "me:1".into(), 1, PEER_PENDING_MAX, 60_000);
        let mut s = IoSink::new(Mono(0), 0, 0);

        // 1. Same-DC peer fails connect -> is_down(true), then PeerGone -> remove()
        // must keep is_down(true) instead of flipping back to false.
        p.set_addr(own(2), "n2:1".into(), &mut s);
        assert!(p.send(own(2), &hello(), &mut s));
        let t = connect_token(&s.out);
        assert_eq!(p.on_connect_failed(t.seq, Mono(0)), Some(own(2)));
        assert!(p.is_down(own(2)), "failed connect marks peer down");
        p.remove(own(2), &mut s);
        assert!(p.is_down(own(2)), "PeerGone must keep peer down");

        // 2. PeerGone for a same-DC peer with no prior link also marks it down.
        p.remove(own(3), &mut s);
        assert!(p.is_down(own(3)), "PeerGone without prior link must mark peer down");

        // 3. Returning via set_addr clears the gone/down state.
        p.set_addr(own(2), "n2:2".into(), &mut s);
        assert!(!p.is_down(own(2)), "set_addr clears down state for returning peer");

        // 4. Address-less same-DC link evicted by close_idle after NO_ADDR_TTL_NS
        // also stays is_down until set_addr.
        let mut s = IoSink::new(Mono(0), 0, 100);
        assert!(p.send(own(4), &hello(), &mut s));
        assert!(!p.is_down(own(4)));
        let mut s = IoSink::new(Mono(NO_ADDR_TTL_NS), 0, 110);
        p.close_idle(&mut s);
        assert!(p.is_down(own(4)), "close_idle eviction of addr-less same-DC peer must mark it down");
        p.set_addr(own(4), "n4:1".into(), &mut s);
        assert!(!p.is_down(own(4)));

        // 5. Evicting a learned other-DC link for cap does not mark it down.
        let mut s = IoSink::new(Mono(NO_ADDR_TTL_NS), 0, 120);
        p.learn_addr(far(8), "far:8", &mut s);
        p.flushed();
        p.learn_addr(far(9), "far:9", &mut s);
        assert!(!p.has_addr(far(8)));
        assert!(!p.is_down(far(8)), "evicted remote-DC learned link must not be marked gone/down");
    }
}
