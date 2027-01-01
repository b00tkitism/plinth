//! Open connections and the partial frame each one has received.

use plinth_core::io::ConnId;
use plinth_core::limits::{CLIENT_FRAME_MAX, PEER_FRAME_MAX};
use plinth_core::{FastMap, NodeId};

/// What a connection is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    /// A client (the application).
    Client,
    /// Accepted from another engine; receive-only after `Hello`.
    PeerIn {
        /// Sender, once its `Hello` arrived.
        from: Option<NodeId>,
    },
    /// Our own link to another engine; send-only.
    PeerOut {
        /// The peer.
        to: NodeId,
    },
    /// The local helper process.
    Control,
}

/// One open connection.
pub(crate) struct Conn<R> {
    /// Purpose.
    pub kind: Kind,
    /// Bytes of a frame not complete yet (see `Node::received`).
    partial: Vec<u8>,
    /// Largest frame payload accepted.
    pub max_frame: usize,
    /// Client requests not yet answered (bounded by admission).
    pub inflight: usize,
    /// The client sent a `Hello` of the engine's wire version.
    pub greeted: bool,
    /// Replies of this `handle` call, sent at its end (`Conns::take_replies`).
    replies: Vec<(u64, R)>,
    /// Bytes those replies are known to need at least (`queue_reply`).
    reply_bytes: usize,
}

/// Every open connection of the process.
/// `R`: the engine's reply.
pub(crate) struct Conns<R> {
    /// Open connections by `slot_of` their id: the runtime's ids are slab
    /// slots (low 32 bits) with a generation above, so the table stays as
    /// small as the most connections open at once. A slot keeps its full
    /// id: an id of an earlier connection in a reused slot finds nothing.
    slots: Vec<Option<(ConnId, Conn<R>)>>,
    /// The helper's connection (one at a time: a new one replaces the old).
    control: Option<ConnId>,
    /// Each peer's latest incoming connection after `Hello` (one at a time:
    /// a new `Hello` replaces any earlier connection from the same peer).
    peer_in: FastMap<NodeId, ConnId>,
    /// Connections whose `replies` became non-empty in this call, in that
    /// order: a connection is listed when its first reply is queued, so
    /// only once until `take_replies`.
    replied: Vec<ConnId>,
}

impl<R> Conns<R> {
    /// No connections.
    pub fn new() -> Self {
        Self { slots: Vec::new(), control: None, peer_in: FastMap::default(), replied: Vec::new() }
    }

    /// Track a new connection.
    pub fn add(&mut self, conn: ConnId, kind: Kind) {
        let max = match kind {
            Kind::Client | Kind::Control => CLIENT_FRAME_MAX,
            Kind::PeerIn { .. } | Kind::PeerOut { .. } => PEER_FRAME_MAX,
        };
        if kind == Kind::Control {
            self.control = Some(conn);
        }
        let i = slot_of(conn);
        if self.slots.len() <= i {
            self.slots.resize_with(i + 1, || None);
        }
        if let Some(slot) = self.slots.get_mut(i) {
            *slot = Some((conn, Conn { kind, partial: Vec::new(), max_frame: max, inflight: 0, greeted: false, replies: Vec::new(), reply_bytes: 0 }));
        }
    }

    /// Forget a connection (its unsent replies too).
    pub fn remove(&mut self, conn: ConnId) -> Option<Conn<R>> {
        if self.control == Some(conn) {
            self.control = None;
        }
        let slot = self.slots.get_mut(slot_of(conn))?;
        if !slot.as_ref().is_some_and(|(id, _)| *id == conn) {
            return None;
        }
        let removed = slot.take().map(|(_, c)| c);
        if let Some(Conn { kind: Kind::PeerIn { from: Some(node) }, .. }) = &removed {
            if self.peer_in.get(node) == Some(&conn) {
                self.peer_in.remove(node);
            }
        }
        removed
    }

    /// Tag an accepted peer connection with `node` and return any older
    /// incoming connection from `node` that this `Hello` supersedes.
    pub fn set_peer_in(&mut self, conn: ConnId, node: NodeId) -> Option<ConnId> {
        let c = find_mut(&mut self.slots, conn)?;
        c.kind = Kind::PeerIn { from: Some(node) };
        self.peer_in.insert(node, conn).filter(|&old| old != conn)
    }

    /// The connection, if open.
    pub fn get(&self, conn: ConnId) -> Option<&Conn<R>> {
        match self.slots.get(slot_of(conn)) {
            Some(Some((id, c))) if *id == conn => Some(c),
            _ => None,
        }
    }

    /// The connection, if open.
    pub fn get_mut(&mut self, conn: ConnId) -> Option<&mut Conn<R>> {
        find_mut(&mut self.slots, conn)
    }

    /// Take the connection's partial frame bytes (to append new bytes to,
    /// or to parse) and its frame limit and kind. Give the buffer back with
    /// `put_partial`.
    pub fn take_partial(&mut self, conn: ConnId) -> Option<(Vec<u8>, usize, Kind)> {
        self.get_mut(conn).map(|c| (std::mem::take(&mut c.partial), c.max_frame, c.kind))
    }

    /// Keep `partial` (the start of the next frame) for the connection, if
    /// it is still open.
    pub fn put_partial(&mut self, conn: ConnId, partial: Vec<u8>) {
        if let Some(c) = self.get_mut(conn) {
            c.partial = partial;
        }
    }

    /// Bytes held for partial frames (capacities), for the RAM report.
    pub fn partial_bytes(&self) -> usize {
        self.open().map(|c| c.partial.capacity()).sum()
    }

    /// The control connection, if the helper is connected.
    pub fn control(&self) -> Option<ConnId> {
        self.control
    }

    /// Queue a reply for `conn` (dropped if it is closed); sent by
    /// `take_replies`. `room`: bytes its frame is known to need at least
    /// (0 if not known), to size the send buffer once.
    pub fn queue_reply(&mut self, conn: ConnId, id: u64, reply: R, room: usize) {
        let Some(c) = find_mut(&mut self.slots, conn) else { return };
        if c.replies.is_empty() {
            self.replied.push(conn);
        }
        c.replies.push((id, reply));
        c.reply_bytes = c.reply_bytes.saturating_add(room);
    }

    /// Hand the queued replies of each connection that is still open to
    /// `send`, with the room they are known to need, in the order the
    /// connections got their first reply.
    pub fn take_replies(&mut self, mut send: impl FnMut(ConnId, &mut Vec<(u64, R)>, usize)) {
        for conn in self.replied.drain(..) {
            let Some(c) = find_mut(&mut self.slots, conn) else { continue };
            // Empty if the id was listed again after a close and reopen.
            if !c.replies.is_empty() {
                send(conn, &mut c.replies, std::mem::take(&mut c.reply_bytes));
                c.replies.clear();
                // Keep small batches, but never pin a large burst on an idle socket.
                if c.replies.capacity().saturating_mul(std::mem::size_of::<(u64, R)>()) > 4096 {
                    c.replies = Vec::new();
                }
            }
        }
    }

    /// Room held for queued replies (in items), for the RAM report.
    pub fn reply_room(&self) -> usize {
        self.open().map(|c| c.replies.capacity()).sum()
    }

    /// Every open connection.
    fn open(&self) -> impl Iterator<Item = &Conn<R>> {
        self.slots.iter().flatten().map(|(_, c)| c)
    }
}

/// The table slot of `conn`: the low 32 bits of its id.
fn slot_of(conn: ConnId) -> usize {
    (conn.0 & u64::from(u32::MAX)) as usize
}

/// Connection `conn` in `slots`, if open.
fn find_mut<R>(slots: &mut [Option<(ConnId, Conn<R>)>], conn: ConnId) -> Option<&mut Conn<R>> {
    match slots.get_mut(slot_of(conn)) {
        Some(Some((id, c))) if *id == conn => Some(c),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::engine::CoreError;
    use plinth_kvtest::KvReply;

    type Conns = super::Conns<KvReply>;

    #[test]
    fn partial_bytes_are_kept_per_open_connection() {
        let mut c = Conns::new();
        c.add(ConnId(1), Kind::Client);
        let (buf, max, _) = c.take_partial(ConnId(1)).expect("open");
        assert!(buf.is_empty());
        assert_eq!(max, CLIENT_FRAME_MAX);
        c.put_partial(ConnId(1), b"abc".to_vec());
        assert!(c.partial_bytes() >= 3);
        assert_eq!(c.take_partial(ConnId(1)).map(|(b, _, _)| b), Some(b"abc".to_vec()));
        assert_eq!(c.take_partial(ConnId(9)), None);
        c.remove(ConnId(1));
        c.put_partial(ConnId(1), b"x".to_vec());
        assert_eq!(c.partial_bytes(), 0, "nothing kept for a closed connection");
    }

    #[test]
    fn finds_control() {
        let mut c = Conns::new();
        c.add(ConnId(1), Kind::Client);
        assert_eq!(c.control(), None);
        c.add(ConnId(2), Kind::Control);
        assert_eq!(c.control(), Some(ConnId(2)));
        c.remove(ConnId(1));
        assert_eq!(c.control(), Some(ConnId(2)), "another connection closing keeps it");
        c.remove(ConnId(2));
        assert_eq!(c.control(), None);
    }

    fn taken(c: &mut Conns) -> Vec<(u64, Vec<u64>)> {
        let mut out = Vec::new();
        c.take_replies(|conn, items, _| out.push((conn.0, items.iter().map(|(id, _)| *id).collect())));
        out
    }

    #[test]
    fn replies_go_out_once_per_connection_in_first_reply_order() {
        let mut c = Conns::new();
        for id in [1, 2, 3] {
            c.add(ConnId(id), Kind::Client);
        }
        c.queue_reply(ConnId(3), 10, KvReply::Err(CoreError::NotReady), 0);
        c.queue_reply(ConnId(1), 11, KvReply::Err(CoreError::NotReady), 0);
        c.queue_reply(ConnId(3), 12, KvReply::Err(CoreError::NotReady), 0);
        assert_eq!(c.replied.len(), 2, "a connection is listed once");
        assert!(c.reply_room() >= 3);
        assert_eq!(taken(&mut c), vec![(3, vec![10, 12]), (1, vec![11])]);
        assert!(taken(&mut c).is_empty(), "nothing is sent twice");
        assert!(c.reply_room() >= 3, "small batches reuse their allocation");
        // The next call lists the connection again.
        c.queue_reply(ConnId(1), 13, KvReply::Err(CoreError::NotReady), 0);
        assert_eq!(taken(&mut c), vec![(1, vec![13])]);
    }

    #[test]
    fn an_old_id_of_a_reused_slot_finds_nothing() {
        let mut c = Conns::new();
        let (old, new) = (ConnId((1 << 32) | 3), ConnId((2 << 32) | 3));
        c.add(old, Kind::Client);
        c.remove(old);
        c.add(new, Kind::Client);
        assert!(c.get(old).is_none() && c.get_mut(old).is_none() && c.take_partial(old).is_none());
        assert!(c.remove(old).is_none(), "the new connection stays");
        c.queue_reply(old, 10, KvReply::Err(CoreError::NotReady), 0);
        assert!(taken(&mut c).is_empty());
        assert_eq!(c.get(new).map(|n| n.kind), Some(Kind::Client));
        assert!(c.remove(new).is_some());
        assert!(c.get(new).is_none() && c.remove(new).is_none());
        assert_eq!((c.partial_bytes(), c.reply_room()), (0, 0));
    }

    #[test]
    fn closed_connections_get_no_replies() {
        let mut c = Conns::new();
        c.add(ConnId(1), Kind::Client);
        c.add(ConnId(2), Kind::Client);
        c.queue_reply(ConnId(1), 10, KvReply::Err(CoreError::NotReady), 0);
        c.queue_reply(ConnId(2), 11, KvReply::Err(CoreError::NotReady), 0);
        c.remove(ConnId(1));
        c.queue_reply(ConnId(1), 12, KvReply::Err(CoreError::NotReady), 0);
        assert_eq!(taken(&mut c), vec![(2, vec![11])]);
        // Closed and opened again under the same id within one call: listed
        // twice, sent once.
        c.queue_reply(ConnId(2), 13, KvReply::Err(CoreError::NotReady), 0);
        c.remove(ConnId(2));
        c.add(ConnId(2), Kind::Client);
        c.queue_reply(ConnId(2), 14, KvReply::Err(CoreError::NotReady), 0);
        assert_eq!(c.replied.len(), 2);
        assert_eq!(taken(&mut c), vec![(2, vec![14])]);
    }

    #[test]
    fn the_room_replies_need_is_summed_per_connection_and_taken_with_them() {
        let mut c = Conns::new();
        c.add(ConnId(1), Kind::Client);
        c.add(ConnId(2), Kind::Client);
        c.queue_reply(ConnId(1), 10, KvReply::Err(CoreError::NotReady), 300_000);
        c.queue_reply(ConnId(2), 11, KvReply::Err(CoreError::NotReady), 0);
        c.queue_reply(ConnId(1), 12, KvReply::Err(CoreError::NotReady), 1_000);
        let mut rooms = Vec::new();
        c.take_replies(|conn, _, room| rooms.push((conn.0, room)));
        assert_eq!(rooms, vec![(1, 301_000), (2, 0)]);
        // Taken: the next call's replies start from nothing.
        c.queue_reply(ConnId(1), 13, KvReply::Err(CoreError::NotReady), 5);
        rooms.clear();
        c.take_replies(|conn, _, room| rooms.push((conn.0, room)));
        assert_eq!(rooms, vec![(1, 5)]);
    }

    #[test]
    fn set_peer_in_replaces_earlier_connection_from_same_peer() {
        let mut c = Conns::new();
        c.add(ConnId(1), Kind::PeerIn { from: None });
        c.add(ConnId(2), Kind::PeerIn { from: None });
        assert_eq!(c.set_peer_in(ConnId(1), NodeId(5)), None);
        assert_eq!(c.set_peer_in(ConnId(2), NodeId(5)), Some(ConnId(1)));
        // Removing the replaced old connection keeps the newer mapping.
        c.remove(ConnId(1));
        c.add(ConnId(3), Kind::PeerIn { from: None });
        assert_eq!(c.set_peer_in(ConnId(3), NodeId(5)), Some(ConnId(2)));
        // Removing the current connection clears the mapping.
        c.remove(ConnId(3));
        c.add(ConnId(4), Kind::PeerIn { from: None });
        assert_eq!(c.set_peer_in(ConnId(4), NodeId(5)), None);
    }
}
