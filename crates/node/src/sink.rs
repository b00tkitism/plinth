//! What one `handle` call produces, collected before it is routed.
//!
//! Groups and their parts never touch connections directly: they push
//! Raft messages, peer frames, client replies and helper messages here, and
//! `Node` routes them once the call is done. This keeps borrows simple and
//! makes every subsystem testable on its own.

use plinth_core::cmd::ObjectRef;
use plinth_core::control::{Admin, AdminError, FromEngine, Uploaded};
use plinth_core::io::{ConnId, Output, Token};
use plinth_core::peer::PeerMsg;
use plinth_core::engine::{Engine, TimerId};
use plinth_core::{FastMap, GroupId, LogIndex, Mono, NodeId, StreamKey, StreamSeq};
use crate::stats::DiskBytes;
use raft::eraftpb::Message as RaftMessage;

/// A client request waiting for its reply.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct ClientRef {
    /// The client connection.
    pub conn: ConnId,
    /// The client's correlation id.
    pub id: u64,
}

/// Which send lane of a connection a frame takes. Between
/// engines one connection carries everything: control frames go out
/// before bulk frames the runtime has not handed to the kernel yet, so a
/// heartbeat or a vote never waits behind megabytes of appends.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Class {
    /// `Output::Send`: client replies, helper frames, small peer frames.
    Control,
    /// `Output::SendBulk`: peer frames that may wait, and may be dropped
    /// at the runtime's queue cap (the sender resends).
    Bulk,
}

/// First capacity of a connection's send buffer in one call: saves the
/// first regrowths of small replies. Kept small: a peer that stops reading
/// holds up to `SEND_QUEUE_MAX` of queued bytes (up to twice that between
/// engines: control bytes on top of full bulk), and capacity counts too.
const SEND_START_BYTES: usize = 256;

/// Sends of one call searched one after another: faster than a map while they
/// are few, as nearly always. A call that answers more connections (a new
/// leader's subscribers, one settle's replies) uses the map.
const SENDS_SCANNED: usize = 16;

/// Snapshot and log bytes taken in per settle by groups that load or are
/// behind (`IoSink::catch_up_left`): some milliseconds of work, so that the
/// ticks and heartbeats of the engine's other groups go out in between.
pub(crate) const CATCH_UP_BYTES: usize = 1 << 20;

/// A bulk send this large takes no more frames: the next one starts another.
/// The runtime drops a bulk buffer whole at its cap (`SEND_QUEUE_MAX`), so the
/// appends of many groups in one buffer would all be lost, every time again.
pub(crate) const BULK_JOIN_MAX: usize = 1 << 20;

/// Who gets the result of one proposed command.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Waiter {
    /// A client request, with the `now` of the input that decoded it
    /// (stage times and the write gate).
    Client(ClientRef, Mono),
    /// A client write prepared again after its first apply answered
    /// `Conflict` (G8 action priors, G5 revision counts read from the index
    /// went stale); a second `Conflict` goes to the client.
    Retry(ClientRef, Mono),
    /// An admin step; answered with `AdminDone`.
    Admin(Admin),
    /// An inbound delivery; checked against the stream's applied mark.
    Deliver {
        /// Stream.
        stream: StreamKey,
        /// Sequence.
        seq: StreamSeq,
    },
    /// A fired engine timer (`Pace::Tick`); clears its in-flight mark.
    Timer(TimerId),
    /// A `Slice` proposed by the leader's slice timer; `snapshot`: it
    /// closes the segment for a snapshot, taken when it applies.
    Slice {
        /// Begin the snapshot right after it applies.
        snapshot: bool,
    },
    /// A `Requeue`: the next part of the held entries follows it.
    /// `records`: it carries some read back from disk.
    Requeue { records: bool },
    /// A cursor invalidation proposed by the trim check.
    Invalidate(String),
    /// A `StreamEpoch::Rebase` of an inbound stream (`Inbound::rebased`).
    Rebase(StreamKey),
    /// A `StreamEpoch::Raise` of an inbound stream (`Inbound::raised`).
    Raise(StreamKey),
    /// Periodic sync: a `DeliveryAck` of an outbox stream, whose mark is
    /// named once its record is durable (`Outbox::wait_durable`).
    Recorded(StreamKey),
    /// Nobody waits (syncing on commit: delivery acks).
    Nobody,
}

/// Outputs of one `handle` call: the engine's peer frames and client
/// replies, and the IO, Raft and helper outputs (`IoSink`, which the
/// parts that only do IO take; a `&mut Sink<E>` passes as one).
pub(crate) struct Sink<E: Engine> {
    io: IoSink,
    /// Peer frames to send (outbox traffic).
    pub peer: Vec<(NodeId, PeerMsg<E::Item>)>,
    /// Client replies.
    pub replies: Vec<(ClientRef, E::Reply)>,
}

impl<E: Engine> Sink<E> {
    /// A sink whose ids continue after `seq`.
    pub fn new(now: Mono, wall_ms: u64, seq: u64) -> Self {
        Self { io: IoSink::new(now, wall_ms, seq), peer: Vec::new(), replies: Vec::new() }
    }

    /// Reuse this sink for the next call (its emptied vectors keep their
    /// capacity). Everything must have been taken out of it.
    pub fn reset(&mut self, now: Mono, wall_ms: u64, seq: u64) {
        self.io.reset(now, wall_ms, seq);
        self.peer.clear();
        self.replies.clear();
    }

    /// Bytes of the reusable vectors (capacities), for the RAM report.
    pub fn ram_bytes(&self) -> usize {
        use std::mem::size_of;
        self.io.ram_bytes()
            + self.peer.capacity() * size_of::<(NodeId, PeerMsg<E::Item>)>()
            + self.replies.capacity() * size_of::<(ClientRef, E::Reply)>()
    }
}

impl<E: Engine> std::ops::Deref for Sink<E> {
    type Target = IoSink;
    #[inline]
    fn deref(&self) -> &IoSink {
        &self.io
    }
}

impl<E: Engine> std::ops::DerefMut for Sink<E> {
    #[inline]
    fn deref_mut(&mut self) -> &mut IoSink {
        &mut self.io
    }
}

#[cfg(test)]
thread_local! {
    /// Bytes taken in from snapshots and the log (`IoSink::catch_up`).
    pub(crate) static CAUGHT_UP: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Sends looked at in searches (`IoSink::scan_sends`).
    static SCANNED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The IO, Raft and helper outputs of one `handle` call.
pub(crate) struct IoSink {
    /// Monotonic time of the input.
    pub now: Mono,
    /// Wall clock of the input (only for batch stamps).
    pub wall_ms: u64,
    /// IO outputs, executed by the runtime in order.
    pub out: Vec<Output>,
    /// Raft messages to send.
    pub raft: Vec<(GroupId, RaftMessage)>,
    /// Messages to the helper.
    pub helper: Vec<FromEngine>,
    /// Fetches asked for an object of another group (`fetch_for`): request
    /// -> the group that asked, which gets the `Fetched` reply.
    pub fetch_requesters: Vec<(u64, GroupId)>,
    /// Feed parts answered after their reads (`crate::feed`).
    pub feed_done: Vec<crate::feed::PartDone>,
    /// Groups whose writer landed a write holding a feed record: parked
    /// feed asks on them wake.
    pub feed_landed: Vec<GroupId>,
    /// Some subsystem stopped early to keep the loop short and wants to be
    /// called again soon (an immediate timer is set).
    pub wake: bool,
    /// A fatal error: log it and exit.
    pub fatal: Option<String>,
    /// A `Slice` was applied in this call: another group's waits for the
    /// next input (`Leader::apply_entry`).
    pub slice_applied: bool,
    /// Groups held up only by the one ordinary slice per input. The node
    /// takes them at the end of the settle and gives each a turn.
    pub waiting_slices: Vec<GroupId>,
    /// Bytes of snapshots and log the groups that load or are behind may
    /// still take in before the next settle (`CATCH_UP_BYTES`, for all of
    /// them together): with many at once, a turn stays short.
    pub catch_up_left: usize,
    seq: u64,
    /// Per connection and class, the index in `out` of its latest `Send`
    /// (or `SendBulk`), which later frames to it join (one buffer per
    /// connection and class per call, not one per frame). Kept up to date
    /// by `send_class_with`, `send_class_vec` and `close`. Searched from the
    /// start; past `SENDS_SCANNED` of them all are in `sends_map` instead.
    sends: Vec<(ConnId, Class, usize)>,
    sends_map: FastMap<(ConnId, Class), usize>,
    /// Bytes of file writes this call issued, by stage (the node adds
    /// them up and the log's own writes; `DiskBytes`).
    pub disk: DiskBytes,
}

impl IoSink {
    /// A sink whose ids continue after `seq`.
    pub fn new(now: Mono, wall_ms: u64, seq: u64) -> Self {
        Self {
            now,
            wall_ms,
            out: Vec::new(),
            raft: Vec::new(),
            helper: Vec::new(),
            fetch_requesters: Vec::new(),
            feed_done: Vec::new(),
            feed_landed: Vec::new(),
            wake: false,
            fatal: None,
            slice_applied: false,
            waiting_slices: Vec::new(),
            catch_up_left: CATCH_UP_BYTES,
            seq,
            sends: Vec::new(),
            sends_map: FastMap::default(),
            disk: DiskBytes::default(),
        }
    }

    /// Take `bytes` in from a snapshot or the log. A chunk may go past what
    /// is left: the next one then waits.
    pub fn catch_up(&mut self, bytes: usize) {
        self.catch_up_left = self.catch_up_left.saturating_sub(bytes.max(1));
        #[cfg(test)]
        CAUGHT_UP.set(CAUGHT_UP.get() + bytes);
    }

    /// Reuse this sink for the next call (its emptied vectors keep their
    /// capacity). Everything must have been taken out of it.
    pub fn reset(&mut self, now: Mono, wall_ms: u64, seq: u64) {
        self.now = now;
        self.wall_ms = wall_ms;
        self.seq = seq;
        self.wake = false;
        self.fatal = None;
        self.slice_applied = false;
        self.waiting_slices.clear();
        self.out.clear();
        self.raft.clear();
        self.helper.clear();
        self.fetch_requesters.clear();
        self.feed_done.clear();
        self.feed_landed.clear();
        self.sends.clear();
        self.sends_map.clear();
    }

    /// Bytes of the reusable vectors (capacities), for the RAM report.
    pub fn ram_bytes(&self) -> usize {
        use std::mem::size_of;
        self.out.capacity() * size_of::<Output>()
            + self.raft.capacity() * size_of::<(GroupId, RaftMessage)>()
            + self.helper.capacity() * size_of::<FromEngine>()
    }

    /// Append bytes for `conn` with `f`, as a control frame.
    pub fn send_with(&mut self, conn: ConnId, f: impl FnOnce(&mut Vec<u8>)) {
        self.send_room_with(conn, 0, f);
    }

    /// As `send_with`, for frames known to need at least `room` bytes:
    /// the buffer gets that room before `f` writes, so a large reply is
    /// written into one buffer of the pool instead of regrowing a small
    /// one many times (each regrowth a copy, and fresh pages to fault in).
    pub fn send_room_with(&mut self, conn: ConnId, room: usize, f: impl FnOnce(&mut Vec<u8>)) {
        self.send_class_room_with(conn, Class::Control, room, f);
    }

    /// Append bytes of `class` for `conn` with `f`: to the connection's
    /// latest send of that class in this call if there is one with room
    /// (`BULK_JOIN_MAX`), else to a new one. `f` must write whole frames.
    pub fn send_class_with(&mut self, conn: ConnId, class: Class, f: impl FnOnce(&mut Vec<u8>)) {
        self.send_class_room_with(conn, class, 0, f);
    }

    /// `send_class_with`, with `room` bytes made free first (`send_room_with`).
    pub(crate) fn send_class_room_with(&mut self, conn: ConnId, class: Class, room: usize, f: impl FnOnce(&mut Vec<u8>)) {
        if let Some(i) = self.latest_send(conn, class) {
            let joins = |data: &&mut Vec<u8>| class == Class::Control || data.len() < BULK_JOIN_MAX;
            if let Some(data) = self.out.get_mut(i).and_then(|o| send_data(o, conn, class)).filter(joins) {
                data.reserve(room);
                f(data);
                return;
            }
        }
        // From the pool: the runtime gives sent buffers back to it.
        let mut data = plinth_core::buf::take(SEND_START_BYTES.max(room));
        f(&mut data);
        self.push_send(conn, class, data);
    }

    /// Send `data` (whole frames of `class`) to `conn` as its own send (no
    /// copy); later frames of that class to `conn` join this one.
    pub fn send_class_vec(&mut self, conn: ConnId, class: Class, data: Vec<u8>) {
        if !data.is_empty() {
            self.push_send(conn, class, data);
        }
    }

    fn push_send(&mut self, conn: ConnId, class: Class, data: Vec<u8>) {
        self.out.push(match class {
            Class::Control => Output::Send { conn, data },
            Class::Bulk => Output::SendBulk { conn, data },
        });
        self.note_send(conn, class, self.out.len() - 1);
    }

    /// The index in `out` of `conn`'s latest send of `class`.
    fn latest_send(&self, conn: ConnId, class: Class) -> Option<usize> {
        if self.sends_map.is_empty() {
            self.scan_sends(conn, class).map(|at| self.sends[at].2)
        } else {
            self.sends_map.get(&(conn, class)).copied()
        }
    }

    /// The latest send of `class` to `conn` is `out[i]`.
    fn note_send(&mut self, conn: ConnId, class: Class, i: usize) {
        if !self.sends_map.is_empty() {
            self.sends_map.insert((conn, class), i);
            return;
        }
        match self.scan_sends(conn, class) {
            Some(at) => self.sends[at].2 = i,
            None => self.sends.push((conn, class, i)),
        }
        if self.sends.len() > SENDS_SCANNED {
            self.sends_map.extend(self.sends.drain(..).map(|(c, k, i)| ((c, k), i)));
        }
    }

    fn scan_sends(&self, conn: ConnId, class: Class) -> Option<usize> {
        #[cfg(test)]
        SCANNED.set(SCANNED.get() + self.sends.len());
        self.sends.iter().position(|(c, k, _)| *c == conn && *k == class)
    }

    /// Close `conn`; later sends to it in this call start a new `Send`.
    pub fn close(&mut self, conn: ConnId) {
        self.sends.retain(|(c, _, _)| *c != conn);
        for class in [Class::Control, Class::Bulk] {
            self.sends_map.remove(&(conn, class));
        }
        self.out.push(Output::Close { conn });
    }

    /// Last id handed out (the node stores it between calls).
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// An id no other call got, nor a call of the process before (tokens,
    /// read requests, fetches, read rounds).
    pub fn next_id(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    /// A fresh token for `tag` and `group`.
    pub fn token(&mut self, tag: u16, group: GroupId) -> Token {
        Token { tag, group: group.0, seq: self.next_id() }
    }

    /// Record a fatal error; the first one wins.
    pub fn fail(&mut self, why: String) {
        if self.fatal.is_none() {
            self.fatal = Some(why);
        }
    }

    /// Answer `admin` with `result` (an error: refused, never applies).
    pub fn admin_done(&mut self, admin: Admin, result: Result<(), String>) {
        self.helper.push(FromEngine::AdminDone { admin, result: result.map_err(AdminError::Refused) });
    }

    /// Answer `admin`, proposed to the log, as of unknown outcome:
    /// leadership was lost before it applied, and it may still apply.
    pub fn admin_unknown(&mut self, admin: Admin) {
        self.helper.push(FromEngine::AdminDone { admin, result: Err(AdminError::Unknown("leadership lost".into())) });
    }

    /// Ask the helper for a file; the node routes the `Fetched` answer
    /// back to `group` (it records every `Fetch` it forwards). `key` names
    /// the exact S3 object when known (imports).
    pub fn fetch(&mut self, group: GroupId, object: Uploaded, key: Option<ObjectRef>) -> u64 {
        let request = self.next_id();
        self.helper.push(FromEngine::Fetch { request, group, object, key });
        request
    }

    /// Ask the helper for an object that belongs to `owner` (its S3 key uses
    /// that group) on behalf of `requester`, which receives the reply (group
    /// 0: the engine, `Downloads`).
    pub fn fetch_for(&mut self, requester: GroupId, owner: GroupId, object: Uploaded, key: Option<ObjectRef>) -> u64 {
        let request = self.fetch(owner, object, key);
        if requester != owner {
            self.fetch_requesters.push((request, requester));
        }
        request
    }

    /// Ask the helper for `owner`'s first warm segment after `after`, for a
    /// reader whose last record is at `read` (`FromEngine::NextSegment`), on
    /// behalf of `requester`, which gets the answer.
    pub fn next_segment(&mut self, requester: GroupId, owner: GroupId, after: LogIndex, read: LogIndex, below: Option<LogIndex>) -> u64 {
        let request = self.next_id();
        self.helper.push(FromEngine::NextSegment { request, group: owner, after, read, below });
        if requester != owner {
            self.fetch_requesters.push((request, requester));
        }
        request
    }
}

/// The bytes of `o` if it is a send of `class` to `conn` (a recorded
/// index may be stale once `out` was emptied by its reader).
fn send_data(o: &mut Output, conn: ConnId, class: Class) -> Option<&mut Vec<u8>> {
    let (c, k, data) = match o {
        Output::Send { conn: c, data } => (*c, Class::Control, data),
        Output::SendBulk { conn: c, data } => (*c, Class::Bulk, data),
        _ => return None,
    };
    (c == conn && k == class).then_some(data)
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::limits::SEND_QUEUE_MAX;

    #[test]
    fn ids_are_unique_and_continue() {
        let mut s = IoSink::new(Mono(0), 0, 41);
        assert_eq!(s.next_id(), 42);
        let t = s.token(3, GroupId(7));
        assert_eq!(t, Token { tag: 3, group: 7, seq: 43 });
        assert_eq!(s.seq(), 43);
    }

    #[test]
    fn admin_answers_say_refused_or_unknown() {
        let mut s = IoSink::new(Mono(0), 0, 0);
        let admin = Admin::DropImport { group: GroupId(1), unit: plinth_core::MoveUnit::VShard(plinth_core::VShardId(2)), epoch: 1 };
        s.admin_done(admin.clone(), Ok(()));
        s.admin_done(admin.clone(), Err("no".into()));
        s.admin_unknown(admin.clone());
        let results: Vec<_> = s.helper.iter().filter_map(|m| if let FromEngine::AdminDone { result, .. } = m { Some(result.clone()) } else { None }).collect();
        assert_eq!(results, vec![Ok(()), Err(AdminError::Refused("no".into())), Err(AdminError::Unknown("leadership lost".into()))]);
    }

    fn sends(s: &IoSink) -> Vec<(u64, Vec<u8>)> {
        s.out.iter().filter_map(|o| if let Output::Send { conn, data } = o { Some((conn.0, data.clone())) } else { None }).collect()
    }

    /// One call that writes to very many connections: each has one send per
    /// class, its frames in order, and a frame does not search all the
    /// others. A closed connection starts a new send, as with few.
    #[test]
    fn a_call_that_writes_to_very_many_connections_does_not_search_them_all() {
        const CONNS: u64 = 20_000;
        let mut s = IoSink::new(Mono(0), 0, 0);
        SCANNED.set(0);
        for frame in [1u8, 2] {
            for conn in 0..CONNS {
                s.send_with(ConnId(conn), |d| d.push(frame));
                s.send_class_with(ConnId(conn), Class::Bulk, |d| d.push(10 + frame));
            }
        }
        assert!(SCANNED.get() <= 1_000, "{} sends looked at", SCANNED.get());
        assert_eq!(sends(&s), (0..CONNS).map(|c| (c, vec![1, 2])).collect::<Vec<_>>());
        assert_eq!(s.out.len() as u64, 2 * CONNS, "one bulk send each too");
        s.close(ConnId(7));
        s.send_with(ConnId(7), |d| d.push(3));
        s.send_class_with(ConnId(7), Class::Bulk, |d| d.push(13));
        let last = &s.out[s.out.len() - 3..];
        assert!(matches!(last, [Output::Close { .. }, Output::Send { data: a, .. }, Output::SendBulk { data: b, .. }] if *a == [3] && *b == [13]), "{last:?}");
        // The next call starts from nothing.
        s.reset(Mono(0), 0, 0);
        s.send_with(ConnId(8), |d| d.push(4));
        assert_eq!(sends(&s), vec![(8, vec![4])]);
    }

    #[test]
    fn frames_to_one_conn_join_its_latest_send_in_order() {
        let mut s = IoSink::new(Mono(0), 0, 0);
        s.send_with(ConnId(1), |b| b.push(1));
        s.send_with(ConnId(2), |b| b.push(9));
        s.send_with(ConnId(1), |b| b.push(2));
        assert_eq!(sends(&s), vec![(1, vec![1, 2]), (2, vec![9])]);
        // A whole buffer goes as its own Send; what follows joins it.
        s.send_class_vec(ConnId(1), Class::Control, vec![3]);
        s.send_with(ConnId(1), |b| b.push(4));
        assert_eq!(sends(&s), vec![(1, vec![1, 2]), (2, vec![9]), (1, vec![3, 4])]);
        s.send_class_vec(ConnId(1), Class::Control, vec![]);
        assert_eq!(s.out.len(), 3, "nothing to send");
    }

    #[test]
    fn a_new_send_takes_a_pooled_buffer() {
        let pooled = plinth_core::buf::take(SEND_START_BYTES);
        let at = pooled.as_ptr();
        plinth_core::buf::recycle(pooled);
        let mut s = IoSink::new(Mono(0), 0, 0);
        s.send_with(ConnId(1), |b| b.push(1));
        let Some(Output::Send { data, .. }) = s.out.first() else { panic!("no send") };
        assert_eq!((data.as_ptr(), data.capacity()), (at, SEND_START_BYTES));
    }

    /// A large reply of known size is written into one pooled buffer of
    /// its size: no regrowth from `SEND_START_BYTES`.
    #[test]
    fn a_send_with_room_takes_one_pooled_buffer_of_that_room() {
        let pooled = plinth_core::buf::take(370_000);
        let at = pooled.as_ptr();
        plinth_core::buf::recycle(pooled);
        let mut s = IoSink::new(Mono(0), 0, 0);
        s.send_room_with(ConnId(1), 370_000, |b| b.resize(370_000, 7));
        let Some(Output::Send { data, .. }) = s.out.first() else { panic!("no send") };
        assert_eq!((data.as_ptr(), data.capacity(), data.len()), (at, 512 << 10, 370_000));
        // Joining the connection's send of this call: room is made once
        // there too, before the frames are written.
        let mut s = IoSink::new(Mono(0), 0, 0);
        s.send_with(ConnId(1), |b| b.push(1));
        let mut moved = 0;
        s.send_room_with(ConnId(1), 100_000, |b| {
            let before = b.as_ptr();
            b.resize(100_001, 7);
            moved += usize::from(before != b.as_ptr());
        });
        assert_eq!((s.out.len(), moved), (1, 0));
    }

    /// Control and bulk frames to one connection join their own buffers
    /// (the runtime sends the control one first); bulk ones go out as
    /// `SendBulk`.
    #[test]
    fn each_class_joins_its_own_send() {
        let mut s = IoSink::new(Mono(0), 0, 0);
        s.send_class_with(ConnId(1), Class::Bulk, |b| b.push(1));
        s.send_with(ConnId(1), |b| b.push(2));
        s.send_class_with(ConnId(1), Class::Bulk, |b| b.push(3));
        s.send_with(ConnId(1), |b| b.push(4));
        assert_eq!(s.out, vec![
            Output::SendBulk { conn: ConnId(1), data: vec![1, 3] },
            Output::Send { conn: ConnId(1), data: vec![2, 4] },
        ]);
        // A whole bulk buffer starts a new bulk send; control frames keep
        // joining theirs.
        s.send_class_vec(ConnId(1), Class::Bulk, vec![5]);
        s.send_class_with(ConnId(1), Class::Bulk, |b| b.push(6));
        s.send_with(ConnId(1), |b| b.push(7));
        assert_eq!(s.out[1], Output::Send { conn: ConnId(1), data: vec![2, 4, 7] });
        assert_eq!(s.out[2], Output::SendBulk { conn: ConnId(1), data: vec![5, 6] });
        // A close ends joining for both classes.
        s.close(ConnId(1));
        s.send_class_with(ConnId(1), Class::Bulk, |b| b.push(8));
        assert_eq!(s.out[4], Output::SendBulk { conn: ConnId(1), data: vec![8] });
    }

    /// The runtime drops a bulk buffer whole once too much is unsent on its
    /// connection: many groups' appends of one turn must not be one buffer.
    #[test]
    fn many_large_bulk_frames_go_out_in_several_buffers() {
        let mut s = IoSink::new(Mono(0), 0, 0);
        for i in 0..20 {
            s.send_class_with(ConnId(1), Class::Bulk, |b| b.resize(b.len() + (1 << 20), i));
            s.send_class_with(ConnId(1), Class::Bulk, |b| b.push(i));
        }
        let bufs: Vec<&Vec<u8>> = s.out.iter().map(|o| if let Output::SendBulk { data, .. } = o { data } else { panic!("{o:?}") }).collect();
        assert!(bufs.iter().all(|b| b.len() <= SEND_QUEUE_MAX / 4), "{:?}", bufs.iter().map(|b| b.len()).collect::<Vec<_>>());
        let sent: Vec<u8> = bufs.into_iter().flatten().copied().collect();
        assert_eq!(sent.len(), 20 * ((1 << 20) + 1));
        assert!(sent.is_sorted(), "in order");
    }

    #[test]
    fn close_ends_joining_and_stale_indexes_are_not_used() {
        let mut s = IoSink::new(Mono(0), 0, 0);
        s.send_with(ConnId(1), |b| b.push(1));
        s.close(ConnId(1));
        s.send_with(ConnId(1), |b| b.push(2));
        assert_eq!(s.out, vec![
            Output::Send { conn: ConnId(1), data: vec![1] },
            Output::Close { conn: ConnId(1) },
            Output::Send { conn: ConnId(1), data: vec![2] },
        ]);
        // `out` emptied by its reader: the next frame starts a new Send.
        s.out.clear();
        s.out.push(Output::Close { conn: ConnId(7) });
        s.send_with(ConnId(1), |b| b.push(3));
        assert_eq!(s.out[1], Output::Send { conn: ConnId(1), data: vec![3] });
        s.reset(Mono(5), 6, 7);
        assert!(s.out.is_empty() && s.sends.is_empty());
        assert_eq!((s.now, s.wall_ms, s.seq()), (Mono(5), 6, 7));
    }

    #[test]
    fn first_fatal_wins() {
        let mut s = IoSink::new(Mono(0), 0, 0);
        s.fail("a".into());
        s.fail("b".into());
        assert_eq!(s.fatal.as_deref(), Some("a"));
    }

    #[test]
    fn fetch_goes_to_the_helper() {
        let mut s = IoSink::new(Mono(0), 0, 0);
        let object = Uploaded::Warm { index: plinth_core::LogIndex(5) };
        let r = s.fetch(GroupId(2), object.clone(), None);
        assert_eq!(s.helper, vec![FromEngine::Fetch { request: r, group: GroupId(2), object, key: None }]);
    }

    #[test]
    fn fetch_for_records_the_requester_only_when_it_differs() {
        let mut s = IoSink::new(Mono(0), 0, 0);
        let object = Uploaded::Warm { index: plinth_core::LogIndex(5) };
        let own = s.fetch_for(GroupId(2), GroupId(2), object.clone(), None);
        let other = s.fetch_for(GroupId(3), GroupId(1), object.clone(), None);
        assert_eq!(s.fetch_requesters, vec![(other, GroupId(3))]);
        assert!(matches!(s.helper[0], FromEngine::Fetch { request, group: GroupId(2), .. } if request == own));
        assert!(matches!(s.helper[1], FromEngine::Fetch { request, group: GroupId(1), .. } if request == other));
    }
}
