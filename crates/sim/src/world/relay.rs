//! The feed relay of a run (`SimConfig::relay`): one
//! `plinth_feedrelay::Relay` between the feed readers and the nodes,
//! driven as its process drives it.
//!
//! - **Readers** ask it in process, on one connection per reader and group
//!   (`consumer_conn`), and get its answers at once.
//! - **Nodes**: its `Read` and `Info` asks go to the engines framed as a
//!   client's, on a connection per node and lane (tail, back, slow, info). A
//!   connection that closes takes the node's others with it, and the
//!   relay is told `NodeLost`; so is an ask to a node that is down, a few
//!   ms later (a refused connect).
//! - **S3**: `Fetch` and `List` are answered from the world's S3 a few ms
//!   later, under the keys the helpers upload to; now and then with an
//!   error, or never.
//! - **Cluster view**: the groups, their voters and restores, sent again
//!   whenever they change (checked at every tick).
//!
//! Checks (violations):
//! - **one reader per group**: a node holds at most three feed asks (the
//!   relay's tail, back and slow asks), whatever the number of readers;
//! - **the stored bound**: whenever a leader's `FeedInfo` says S3 holds
//!   every segment of the history named at or below `stored`, every such
//!   segment on that leader's disk that holds a record of the history is
//!   in S3 with the same bytes.

use std::collections::{BTreeMap, VecDeque};

use plinth_core::control::Uploaded;
use plinth_core::feed::{FeedFrom, FeedMark, FeedPos};
use plinth_core::io::{ConnId, Input, Listener};
use plinth_core::limits::CLIENT_FRAME_MAX;
use plinth_core::request::CoreRequest;
use plinth_core::{GroupId, LogIndex, NodeId};
use plinth_feedrelay::{Answer, Config, GroupView, In, Lane, Out, Relay, Upstream, REPLY_MAX};
use plinth_state::feed::FeedHistory;
use plinth_wire::{frame_into, ClientFrame, FeedInfoAnswer, FrameReader};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;

use super::{End, Event, Retry, SimEngine, SimMachine, World};
use crate::helper::object_key;
use crate::history::Violation;

const MS: u64 = 1_000_000;
/// Readers through the relay.
pub(crate) const READERS: usize = 3;
/// The relay's clock ticks this often.
const TICK_MS: u64 = 100;
/// After a relay connection to a node closes, the node may still hold
/// that connection's ask this long (its close is on the way).
const CLOSE_SETTLE_MS: u64 = 1_000;

/// Which of the relay's connections to a node.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Link {
    Tail(u32),
    Back,
    Slow,
    Info,
}

impl Link {
    fn of(lane: Lane) -> Self {
        match lane {
            Lane::Tail(k) => Link::Tail(k),
            Lane::Back => Link::Back,
            Lane::Slow => Link::Slow,
        }
    }
}

/// The relay and its connections.
pub(crate) struct SimRelay {
    relay: Relay,
    rng: ChaCha8Rng,
    /// Open connections: (node, link) -> conn, and back.
    conns: BTreeMap<(usize, Link), u64>,
    owners: BTreeMap<u64, (usize, Link)>,
    frames: BTreeMap<u64, FrameReader>,
    /// Asks in flight: id -> (node, an info ask).
    asks: BTreeMap<u64, (usize, bool)>,
    /// When a relay connection to each node last closed.
    closed_at: BTreeMap<usize, u64>,
    view: Vec<GroupView>,
    /// Most feed asks one node held at a tick.
    pub(crate) peak_node_asks: usize,
    /// Infos whose stored bound was checked.
    pub(crate) bounds_checked: u64,
    violations: Vec<Violation>,
}

/// The relay connection of reader `reader` for group `g`: the reader in
/// the top 16 bits, then the group's DC in 16 and its number in 32 (sim
/// readers and group numbers stay far below those).
pub(crate) fn consumer_conn(reader: usize, g: GroupId) -> u64 {
    let dc = g.dc().map_or(0, |d| u64::from(d.0));
    assert!(reader < 1 << 16 && g.number() < 1 << 32, "sim reader {reader} or group {g:?} out of the conn id's range");
    ((reader as u64) << 48) | (dc << 32) | g.number()
}

fn consumer_of(conn: u64) -> (usize, GroupId) {
    ((conn >> 48) as usize, GroupId((((conn >> 32) & 0xFFFF) << GroupId::DC_SHIFT) | (conn & 0xFFFF_FFFF)))
}

/// One upstream frame on the wire.
type Frame<E> = ClientFrame<<E as SimEngine>::Request, <E as SimEngine>::Reply, ()>;

impl<M: SimMachine, E: SimEngine> World<M, E> {
    /// Start the relay with the cluster's groups, and its clock.
    pub(crate) fn relay_start(&mut self) {
        let seed = self.cfg.seed ^ 0x7e1a_7e1a_7e1a_7e1a;
        self.relay = Some(SimRelay {
            relay: Relay::new(Config::default()),
            rng: ChaCha8Rng::seed_from_u64(seed),
            conns: BTreeMap::new(),
            owners: BTreeMap::new(),
            frames: BTreeMap::new(),
            asks: BTreeMap::new(),
            closed_at: BTreeMap::new(),
            view: Vec::new(),
            peak_node_asks: 0,
            bounds_checked: 0,
            violations: Vec::new(),
        });
        self.relay_view();
        self.schedule_in(TICK_MS * MS, Event::RelayTick);
    }

    /// A reader's ask, on its connection `conn`.
    pub(crate) fn relay_ask(&mut self, conn: u64, id: u64, from: Vec<FeedFrom>, wait_ms: u32, max_bytes: u32) {
        self.relay_in(In::Ask { conn, id, from, wait_ms, max_bytes });
    }

    /// The clock ticks: waits end, the view is sent if it changed, and the
    /// nodes' feed asks are counted.
    pub(crate) fn relay_tick(&mut self) {
        if self.relay.is_none() {
            return;
        }
        self.relay_view();
        self.relay_in(In::Tick);
        self.relay_count_asks();
        self.schedule_in(TICK_MS * MS, Event::RelayTick);
    }

    /// The groups as the cluster view names them: every group with its
    /// voters, and every group restored as another.
    fn relay_view(&mut self) {
        let mut ids: Vec<GroupId> = self.groups.keys().chain(self.restored.keys()).copied().collect();
        ids.sort_unstable();
        ids.dedup();
        let view: Vec<GroupView> = ids
            .into_iter()
            .map(|group| GroupView {
                group,
                voters: self.groups.get(&group).map(|v| v.iter().map(|i| self.node_id(*i)).collect()).unwrap_or_default(),
                restored_as: self.restored.get(&group).copied(),
            })
            .collect();
        let Some(sr) = self.relay.as_mut() else { return };
        if sr.view != view {
            sr.view = view.clone();
            self.relay_in(In::Groups(view));
        }
    }

    /// One node holds at most the relay's tail, back and slow asks, once the
    /// closes of its old connections have arrived.
    fn relay_count_asks(&mut self) {
        let now = self.now;
        let counts: Vec<(usize, usize)> =
            self.nodes.iter().enumerate().filter_map(|(i, n)| n.machine.as_ref().map(|m| (i, m.debug_feed_asks()))).collect();
        let Some(sr) = self.relay.as_mut() else { return };
        for (i, n) in counts {
            let settled = sr.closed_at.get(&i).is_none_or(|t| now.saturating_sub(*t) >= CLOSE_SETTLE_MS * MS);
            if !settled {
                continue;
            }
            sr.peak_node_asks = sr.peak_node_asks.max(n);
            if n > 3 {
                sr.violations.push(Violation(format!("feed relay: node {} holds {n} feed asks (at most its tail, back and slow asks)", i + 1)));
            }
        }
    }

    /// Hand the relay one input, and carry out what it asks.
    pub(crate) fn relay_in(&mut self, input: In) {
        let now_ms = self.now / MS;
        let mut queue = VecDeque::from([input]);
        let mut out = Vec::new();
        while let Some(input) = queue.pop_front() {
            let Some(sr) = self.relay.as_mut() else { return };
            sr.relay.handle(input, now_ms, &mut out);
            for o in out.drain(..) {
                match o {
                    Out::Answer { conn, id, answer } => self.relay_answer(conn, id, answer),
                    Out::Read { ask, node, lane, from, wait_ms } => {
                        let request = CoreRequest::ReadFeed { from, wait_ms, max_bytes: REPLY_MAX as u32 };
                        self.relay_send(ask, node, Link::of(lane), request);
                    }
                    Out::Info { ask, node, groups } => self.relay_send(ask, node, Link::Info, CoreRequest::FeedInfo { groups }),
                    // Its process keeps no copy here.
                    Out::Fetch { req, ask: false, .. } => queue.push_back(In::Fetched { req, asked: false, result: Ok(None) }),
                    Out::Fetch { req, ask: true, owner, seg, offset, len } => {
                        let key = self.relay_key(owner, seg);
                        let cut = |b: &Vec<u8>| b[(offset as usize).min(b.len())..(offset as usize).saturating_add(len as usize).min(b.len())].to_vec();
                        let found = self.s3.get(&key).map(cut);
                        self.relay_s3(found, |result| In::Fetched { req, asked: true, result });
                    }
                    Out::List { req, owner, after, below } => {
                        let found = self.relay_list(owner, after, below);
                        self.relay_s3(found, |result| In::Listed { req, result });
                    }
                }
            }
        }
    }

    /// S3's answer to the relay: what it `found`, now and then an error, and
    /// now and then none at all.
    fn relay_s3<T>(&mut self, found: T, input: impl FnOnce(Result<T, String>) -> In) {
        let Some(sr) = self.relay.as_mut() else { return };
        match sr.rng.gen_range(0..100) {
            0..=4 => self.relay_later(input(Err("away".into()))),
            5..=6 => {}
            _ => self.relay_later(input(Ok(found))),
        }
    }

    /// An S3 answer or a refused connect, a few ms later.
    fn relay_later(&mut self, input: In) {
        let Some(sr) = self.relay.as_mut() else { return };
        let delay = sr.rng.gen_range(1..10) * MS;
        self.schedule_in(delay, Event::RelayIn(Box::new(input)));
    }

    /// The S3 key of `owner`'s warm segment `seg`, in its DC's S3.
    fn relay_key(&self, owner: GroupId, seg: LogIndex) -> String {
        object_key::<E>(owner, &Uploaded::Warm { index: seg }, 0)
    }

    /// The first warm segment of `owner` in S3 after `after` and below
    /// `below`.
    fn relay_list(&self, owner: GroupId, after: LogIndex, below: LogIndex) -> Option<LogIndex> {
        let start = self.relay_key(owner, after);
        let prefix = &start[..start.len() - 20];
        let counts = |x: LogIndex| x > after && x < below;
        self.s3.range(start.clone()..).take_while(|(k, _)| k.starts_with(prefix)).filter_map(|(k, _)| k[prefix.len()..].parse().ok().map(LogIndex)).find(|x| counts(*x))
    }

    /// The relay's answer to a reader.
    fn relay_answer(&mut self, conn: u64, id: u64, answer: Answer) {
        let (reader, g) = consumer_of(conn);
        let current = self.feeds.get(reader).and_then(|r| r.groups_asking(g)) == Some((conn, id));
        if !current {
            return;
        }
        let reply = match answer {
            Answer::Feed(a) => Ok(a),
            Answer::Retry => Err(Retry::After(20)),
        };
        self.feed_reply(reader, g, None, reply);
    }

    /// Send an ask to node `node` on `link`, opening the connection if
    /// needed; a node that is down is lost.
    fn relay_send(&mut self, ask: u64, node: NodeId, link: Link, request: CoreRequest) {
        let Some(i) = self.node_index(node).filter(|i| self.node_up(*i)) else {
            return self.relay_later(In::NodeLost { node });
        };
        let Some(request) = E::core_request(request) else { return };
        let conn = self.relay_conn(i, link);
        let mut bytes = Vec::new();
        frame_into(&plinth_wire::to_bytes(&Frame::<E>::Request { id: ask, request }), &mut bytes);
        if let Some(sr) = self.relay.as_mut() {
            sr.asks.insert(ask, (i, link == Link::Info));
        }
        self.send(conn, bytes);
    }

    fn relay_conn(&mut self, i: usize, link: Link) -> u64 {
        if let Some(conn) = self.relay.as_ref().and_then(|sr| sr.conns.get(&(i, link))) {
            if self.links.get(conn).is_some_and(|l| l.open) {
                return *conn;
            }
        }
        let (mine, theirs) = self.new_link(End::Relay, End::Node(i));
        let at = self.now + self.net_delay(i);
        self.input_at(i, at, Input::Accepted { conn: ConnId(theirs), listener: Listener::Client });
        self.set_next_at(mine, at);
        self.set_next_at(theirs, at);
        if let Some(sr) = self.relay.as_mut() {
            sr.conns.insert((i, link), mine);
            sr.owners.insert(mine, (i, link));
            sr.frames.insert(mine, FrameReader::new(CLIENT_FRAME_MAX));
        }
        mine
    }

    /// Bytes (or a close) on one of the relay's connections.
    pub(crate) fn relay_net(&mut self, conn: u64, data: Option<Vec<u8>>) {
        let Some(sr) = self.relay.as_mut() else { return };
        let Some(&(i, _)) = sr.owners.get(&conn) else { return };
        let Some(data) = data else { return self.relay_lost(i) };
        let mut replies = Vec::new();
        if let Some(frames) = sr.frames.get_mut(&conn) {
            frames.push(&data);
            while let Ok(Some(p)) = frames.next_payload() {
                match plinth_wire::from_bytes::<Frame<E>>(p) {
                    Ok(ClientFrame::Reply { id, reply }) => replies.push((id, reply)),
                    // As the shell: a leader's replies of one turn to a
                    // connection come in one frame.
                    Ok(ClientFrame::ReplyBatch { items }) => replies.extend(items),
                    // Pushes are not the relay's (its shell drops them too).
                    Ok(_) => {}
                    Err(e) => {
                        sr.violations.push(Violation(format!("feed relay: bad frame from node {}: {e:?}", i + 1)));
                        break;
                    }
                }
            }
        }
        for (id, reply) in replies {
            let Some((_, info)) = self.relay.as_mut().and_then(|sr| sr.asks.remove(&id)) else { continue };
            let input = if info {
                let result = E::feed_info_answer(reply).map_err(|_| Upstream::Retry);
                if let Ok(answer) = &result {
                    self.relay_check_stored(i, answer);
                }
                In::Info { ask: id, result }
            } else {
                In::Read { ask: id, result: E::feed_answer(reply).map_err(|_| Upstream::Retry) }
            };
            self.relay_in(input);
        }
    }

    /// A connection to node `i` went: the others go with it, and the
    /// relay forgets the node's asks.
    fn relay_lost(&mut self, i: usize) {
        let now = self.now;
        let Some(sr) = self.relay.as_mut() else { return };
        let gone: Vec<u64> = sr.owners.iter().filter(|(_, (n, _))| *n == i).map(|(c, _)| *c).collect();
        for c in &gone {
            sr.owners.remove(c);
            sr.frames.remove(c);
        }
        sr.conns.retain(|(n, _), _| *n != i);
        sr.asks.retain(|_, (n, _)| *n != i);
        sr.closed_at.insert(i, now);
        for c in gone {
            self.close(c);
        }
        self.relay_in(In::NodeLost { node: self.node_id(i) });
    }

    /// The stored bound of every info in `answer`, from node `i`: each
    /// segment on its disk named at or below `stored` that holds a record
    /// of the history is in S3, with the same bytes. Not judged: an object
    /// S3 lost, and a file damaged on the node.
    fn relay_check_stored(&mut self, i: usize, answer: &FeedInfoAnswer) {
        let mut found = Vec::new();
        let mut checked = 0;
        for info in answer.0.iter().filter(|f| f.stored.0 > 0) {
            let Ok(history) = FeedHistory::from_parts(info.terms.clone(), info.restored.clone()) else { continue };
            checked += 1;
            let held = |m: FeedMark| history.term_at(m.index) == Some(m.term);
            let dir = format!("warm/{}", info.group.0);
            let names = self.nodes[i].disk.list(&dir).unwrap_or_default();
            for name in names {
                let Some(seg) = name.strip_suffix(".seg").and_then(|d| d.parse().ok()).map(LogIndex) else { continue };
                if seg > info.stored {
                    continue;
                }
                let path = format!("{dir}/{name}");
                let Some(local) = self.nodes[i].disk.read_path(&path) else { continue };
                // As a reader that lacks nothing before it.
                let pos = FeedPos { group: info.group, seg, offset: 0, last: FeedMark { index: LogIndex(u64::MAX), term: 0 } };
                if plinth_node::scan(&local, 0, pos, None, usize::MAX, &held).records.is_empty() {
                    continue;
                }
                match self.s3.get(&self.relay_key(info.group, seg)) {
                    Some(s3) if *s3 == local || !self.is_whole(&path, &local) => {}
                    None if self.lost.contains(&path) => {}
                    Some(_) => found.push(format!("feed relay: group {} stored {:?} from node {}: S3's segment {seg:?} is not the leader's (another history's)", info.group.0, info.stored, i + 1)),
                    None => found.push(format!("feed relay: group {} stored {:?} from node {}: segment {seg:?} of the history is not in S3", info.group.0, info.stored, i + 1)),
                }
            }
        }
        if let Some(sr) = self.relay.as_mut() {
            sr.bounds_checked += checked;
            sr.violations.extend(found.into_iter().map(Violation));
        }
    }

    /// The relay's violations, with a note of its counters.
    pub(crate) fn relay_result(&mut self) -> Vec<Violation> {
        let Some(sr) = self.relay.take() else { return Vec::new() };
        self.note(format!("feed relay: {:?}, peak node asks {}, stored bounds checked {}", sr.relay.stats(), sr.peak_node_asks, sr.bounds_checked));
        sr.violations
    }
}
