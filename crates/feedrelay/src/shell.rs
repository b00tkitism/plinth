//! The relay's process: a tokio shell around `Relay`.
//!
//! - **Consumers** connect to `listen` and speak the engine's client
//!   framing (`ClientFrame`), requests alone or batched. A `ReadFeed`
//!   goes to the relay; any other request is answered "retry later" (the
//!   relay serves only the feed). A frame only an engine sends closes the
//!   consumer's connection.
//! - **Leaders** are reached at their engines' client addresses from the
//!   cluster view, on a connection per engine and lane, and one for info
//!   asks. Their replies come alone or batched; any
//!   other frame closes the connection. A connection that fails is
//!   `NodeLost`.
//! - **S3**: a segment is downloaded whole into `cache_dir` once, and its
//!   windows are read from that file, whether S3 answers or not; at most
//!   `files_max` are kept (those read to their end go first, then the
//!   oldest). Closed segments never change, so a kept file stays good while
//!   the process runs. A new process starts with none: files of an earlier
//!   one are removed (nothing counts them, and a power loss may have damaged
//!   them).
//!
//! One task owns the `Relay`; the others send it events.

use crate::{Answer, Config, GroupView, In, Lane, Out, Relay, Upstream};
use plinth_core::request::{ClientRequest, CoreRequest, CoreRequestRef};
use plinth_core::{DcId, GroupId, LogIndex, NodeId};
use plinth_directory::ClusterView;
use plinth_helper::files::{object_key, object_prefix, parse_object_key, Kind};
use plinth_helper::store::ObjectStore;
use plinth_wire::{frame_into, from_bytes, to_bytes, ClientFrame, FeedAnswer, FeedInfoAnswer, FrameReader, Wire};
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, watch, Mutex, Semaphore};

/// How an engine's requests and replies carry the feed: its reply arms
/// for `ReadFeed` and `FeedInfo`, and its "retry later".
pub trait FeedCodec: Send + Sync + 'static {
    /// The engine's client requests.
    type Request: Wire + ClientRequest + Send + 'static;
    /// Its replies.
    type Reply: Wire + Send + 'static;
    /// Its pushes (never sent by the relay; part of the framing's type).
    type Push: Wire + Send + 'static;
    /// The reply carrying a `ReadFeed` answer.
    fn feed_reply(answer: FeedAnswer) -> Self::Reply;
    /// "Retry later".
    fn retry_reply() -> Self::Reply;
    /// A `ReadFeed` answer out of a reply (`Err`: "retry later" or not ready).
    fn feed_answer(reply: Self::Reply) -> Result<FeedAnswer, Upstream>;
    /// A `FeedInfo` answer out of a reply.
    fn info_answer(reply: Self::Reply) -> Result<FeedInfoAnswer, Upstream>;
}

/// The kv test engine's framing (`plinth_kvtest`), the binary's.
pub struct KvCodec;

impl FeedCodec for KvCodec {
    type Request = plinth_kvtest::KvRequest;
    type Reply = plinth_kvtest::KvReply;
    type Push = ();

    fn feed_reply((chunks, not_leader, rewound): FeedAnswer) -> plinth_kvtest::KvReply {
        plinth_kvtest::KvReply::Feed { chunks, not_leader, rewound }
    }

    fn retry_reply() -> plinth_kvtest::KvReply {
        plinth_kvtest::KvReply::Err(plinth_core::engine::CoreError::RetryLater { ms: 100 })
    }

    fn feed_answer(reply: plinth_kvtest::KvReply) -> Result<FeedAnswer, Upstream> {
        match reply {
            plinth_kvtest::KvReply::Feed { chunks, not_leader, rewound } => Ok((chunks, not_leader, rewound)),
            _ => Err(Upstream::Retry),
        }
    }

    fn info_answer(reply: plinth_kvtest::KvReply) -> Result<FeedInfoAnswer, Upstream> {
        match reply {
            plinth_kvtest::KvReply::FeedInfo { infos, not_leader } => Ok((infos, not_leader)),
            _ => Err(Upstream::Retry),
        }
    }
}

/// The process's settings.
#[derive(Clone, Debug)]
pub struct ShellConfig {
    /// Where consumers connect.
    pub listen: String,
    /// This DC (its S3 holds the segments).
    pub dc: DcId,
    /// The relay's own settings.
    pub relay: Config,
    /// Where downloaded segments are kept.
    pub cache_dir: PathBuf,
    /// Most segments kept there.
    pub files_max: usize,
}

/// Bounded central event queue feeding the `Relay` event loop.
const EVENT_QUEUE_MAX: usize = 4_096;
/// Bounded outbound request queue per upstream engine link.
const UPSTREAM_QUEUE_FRAMES: usize = 64;
/// Most outbound reply frames queued for one consumer before it is cut as slow.
const CONSUMER_QUEUE_FRAMES: usize = 64;
/// Most outbound reply bytes queued for one consumer before it is cut as slow.
const CONSUMER_QUEUE_BYTES: usize = plinth_core::limits::SEND_QUEUE_MAX;
/// Quarter of the soft FD limit reserved for consumer connections, leaving the
/// rest for upstream engine links, S3 connections, and cached segment files.
const CONSUMER_FD_SHARE: u64 = 4;
/// How long an unacknowledged answer to a consumer may stall before the kernel
/// ends the connection. Longer than `DEAD_LINK` so a live, busy consumer
/// reading a large answer is not cut prematurely, while a dead or blackholed
/// consumer cannot hold a socket and send buffer indefinitely.
const CONSUMER_USER_TIMEOUT: Duration = Duration::from_secs(30);

type Frame<C> = ClientFrame<<C as FeedCodec>::Request, <C as FeedCodec>::Reply, <C as FeedCodec>::Push>;
type UpstreamWriter = mpsc::Sender<Vec<u8>>;

/// Bounded outbound reply channel for one consumer connection. Dropping it
/// signals `pipe` to abort any blocked socket write immediately.
struct ConsumerWriter {
    tx: mpsc::Sender<Vec<u8>>,
    queued: Arc<AtomicUsize>,
    _alive: oneshot::Sender<()>,
}

impl ConsumerWriter {
    /// Enqueue `bytes` without blocking; returns `Err(())` if the consumer's
    /// outbound frame or byte limit would be exceeded or the socket closed.
    fn try_send(&self, bytes: Vec<u8>) -> Result<(), ()> {
        let len = bytes.len();
        let prev = self.queued.fetch_add(len, Ordering::Relaxed);
        if prev.saturating_add(len) > CONSUMER_QUEUE_BYTES || self.tx.try_send(bytes).is_err() {
            self.queued.fetch_sub(len, Ordering::Relaxed);
            return Err(());
        }
        Ok(())
    }
}

fn consumer_channel() -> (ConsumerWriter, mpsc::Receiver<Vec<u8>>, Arc<AtomicUsize>, oneshot::Receiver<()>) {
    let (tx, rx) = mpsc::channel(CONSUMER_QUEUE_FRAMES);
    let queued = Arc::new(AtomicUsize::new(0));
    let (alive, cancel) = oneshot::channel();
    (ConsumerWriter { tx, queued: queued.clone(), _alive: alive }, rx, queued, cancel)
}

/// Soft `RLIMIT_NOFILE` of this process (from `/proc/self/limits`, fallback 1024).
fn soft_fd_limit() -> u64 {
    std::fs::read_to_string("/proc/self/limits")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("Max open files"))
                .and_then(|l| l["Max open files".len()..].split_whitespace().next())
                .and_then(|v| if v == "unlimited" { Some(1 << 20) } else { v.parse::<u64>().ok() })
        })
        .unwrap_or(1_024)
}

/// Most concurrent consumer connections allowed: at most `asks_max` and at
/// most `fd_soft / CONSUMER_FD_SHARE` (at least 1).
fn consumer_conns_max(asks_max: usize, fd_soft: u64) -> usize {
    let by_fd = usize::try_from((fd_soft / CONSUMER_FD_SHARE).max(1)).unwrap_or(usize::MAX);
    asks_max.max(1).min(by_fd)
}

/// An upstream connection: the node, and the lane (`None`: info asks).
type Link = (NodeId, Option<Lane>);

/// The open upstream connections, each tagged with a monotonic id so a stale
/// `Ev::Lost` from an earlier connection cannot drop a newer one.
#[derive(Default)]
struct Links {
    open: HashMap<Link, (u64, UpstreamWriter)>,
    next: u64,
}

impl Links {
    /// Send `bytes` on `link` if its current connection is still open and has
    /// room; returns `bytes` back if a new connection is needed.
    fn try_send(&self, link: &Link, bytes: Vec<u8>) -> Result<(), Vec<u8>> {
        match self.open.get(link) {
            Some((_, w)) => w.try_send(bytes).map_err(|e| e.into_inner()),
            None => Err(bytes),
        }
    }

    /// Replace `link` with a new connection id and bounded channel holding `bytes`.
    fn open(&mut self, link: Link, bytes: Vec<u8>) -> (u64, mpsc::Receiver<Vec<u8>>) {
        self.next += 1;
        let cid = self.next;
        let (w, r) = mpsc::channel(UPSTREAM_QUEUE_FRAMES);
        let _ = w.try_send(bytes);
        self.open.insert(link, (cid, w));
        (cid, r)
    }

    /// Drop every open connection to `node`.
    fn drop_node(&mut self, node: NodeId) {
        self.open.retain(|(n, _), _| *n != node);
    }

    /// Drop every open connection to `link.0` if `link`'s current connection is
    /// `cid`; true if it was.
    fn lost(&mut self, link: &Link, cid: u64) -> bool {
        if self.open.get(link).is_some_and(|(cur, _)| *cur == cid) {
            self.drop_node(link.0);
            return true;
        }
        false
    }
}

enum Ev<C: FeedCodec> {
    Conn(u64, ConsumerWriter),
    /// A consumer's request: its connection, the request's id, the request.
    Ask(u64, u64, C::Request),
    Closed(u64),
    Reply(Link, u64, C::Reply),
    Lost(Link, u64),
    Done(In),
}

/// Run the relay until its event channel closes or the view ends.
pub async fn run<C: FeedCodec, S: ObjectStore>(cfg: ShellConfig, mut view: watch::Receiver<Arc<ClusterView>>, store: Arc<S>) -> Result<(), String> {
    if view.has_changed().is_err() {
        return Err("cluster view closed".into());
    }
    cfg.dc.check()?;
    plinth_helper::raise_fd_limit();
    let listener = TcpListener::bind(&cfg.listen).await.map_err(|e| format!("listen {}: {e}", cfg.listen))?;
    empty_cache(&cfg.cache_dir).map_err(|e| format!("{}: {e}", cfg.cache_dir.display()))?;
    let (tx, mut rx) = mpsc::channel::<Ev<C>>(EVENT_QUEUE_MAX);
    let cap = consumer_conns_max(cfg.relay.asks_max, soft_fd_limit());
    tokio::spawn(accept::<C>(listener, tx.clone(), cap));
    let start = Instant::now();
    let mut relay = Relay::new(cfg.relay.clone());
    let mut consumers: HashMap<u64, ConsumerWriter> = HashMap::new();
    let mut links = Links::default();
    let files = Arc::new(Kept::default());
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    let mut out = Vec::new();
    let mut pending_in: VecDeque<In> = VecDeque::new();
    let mut clients: Arc<ClusterView> = view.borrow().clone();
    relay.handle(In::Groups(groups_of(&clients)), 0, &mut out);
    loop {
        let input = if let Some(i) = pending_in.pop_front() {
            i
        } else {
            tokio::select! {
                ev = rx.recv() => match ev {
                    None => return Ok(()),
                    Some(Ev::Conn(c, w)) => { consumers.insert(c, w); continue; }
                    Some(Ev::Closed(c)) => { consumers.remove(&c); In::Closed { conn: c } }
                    Some(Ev::Ask(c, id, request)) => match consumer_ask::<C>(c, id, request, &mut consumers, &mut pending_in) { Some(i) => i, None => continue },
                    Some(Ev::Reply(link, id, reply)) => match link.1 {
                        None => In::Info { ask: id, result: C::info_answer(reply) },
                        Some(_) => In::Read { ask: id, result: C::feed_answer(reply) },
                    },
                    Some(Ev::Lost(link, cid)) => {
                        if !links.lost(&link, cid) {
                            continue;
                        }
                        In::NodeLost { node: link.0 }
                    }
                    Some(Ev::Done(i)) => i,
                },
                changed = view.changed() => {
                    if changed.is_err() { return Err("cluster view closed".into()); }
                    clients = view.borrow_and_update().clone();
                    if clients.groups.is_empty() {
                        eprintln!("plinth-feedrelay: etcd names no group: this DC has none yet, or its helpers use another etcd");
                    }
                    In::Groups(groups_of(&clients))
                }
                _ = tick.tick() => In::Tick,
            }
        };
        relay.handle(input, start.elapsed().as_millis() as u64, &mut out);
        for o in out.drain(..) {
            match o {
                Out::Answer { conn, id, answer } => {
                    let reply = match answer {
                        Answer::Feed(a) => C::feed_reply(a),
                        Answer::Retry => C::retry_reply(),
                    };
                    send_consumer(conn, framed::<C>(&ClientFrame::Reply { id, reply }), &mut consumers, &mut pending_in);
                }
                Out::Read { ask, node, lane, from, wait_ms } => {
                    if node_loss_pending(&pending_in, node) {
                        continue;
                    }
                    let req = C::Request::from(CoreRequest::ReadFeed { from, wait_ms, max_bytes: crate::relay::REPLY_MAX as u32 });
                    if let Some(lost) = send_up::<C>((node, Some(lane)), ask, req, &clients, &mut links, &tx) {
                        pending_in.push_back(lost);
                    }
                }
                Out::Info { ask, node, groups } => {
                    if node_loss_pending(&pending_in, node) {
                        continue;
                    }
                    if let Some(lost) = send_up::<C>((node, None), ask, C::Request::from(CoreRequest::FeedInfo { groups }), &clients, &mut links, &tx) {
                        pending_in.push_back(lost);
                    }
                }
                Out::Fetch { req, ask, owner, seg, offset, len } => {
                    let (store, tx, files, max) = (store.clone(), tx.clone(), files.clone(), cfg.files_max);
                    let key = object_key(owner, Kind::Warm, seg);
                    let path = segment_file(&cfg.cache_dir, owner, seg);
                    tokio::spawn(async move {
                        let (asked, result) = fetch(store.as_ref(), &key, path, (offset, len), ask, &files, max).await;
                        let _ = tx.send(Ev::Done(In::Fetched { req, asked, result })).await;
                    });
                }
                Out::List { req, owner, after, below } => {
                    let (store, tx) = (store.clone(), tx.clone());
                    tokio::spawn(async move {
                        let result = list(store.as_ref(), owner, after, below).await;
                        let _ = tx.send(Ev::Done(In::Listed { req, result })).await;
                    });
                }
            }
        }
    }
}

/// The groups of a cluster view, as the relay wants them.
pub fn groups_of(view: &ClusterView) -> Vec<GroupView> {
    view.groups.iter().map(|(g, m)| GroupView { group: *g, voters: m.voters.clone(), restored_as: m.restored }).collect()
}

fn framed<C: FeedCodec>(f: &Frame<C>) -> Vec<u8> {
    let mut out = Vec::new();
    frame_into(&to_bytes(f), &mut out);
    out
}

/// Send `bytes` to consumer `conn`, disconnecting it immediately if its
/// bounded outbound queue is full or closed.
fn send_consumer(conn: u64, bytes: Vec<u8>, consumers: &mut HashMap<u64, ConsumerWriter>, pending_in: &mut VecDeque<In>) {
    if let Some(w) = consumers.get(&conn) {
        if w.try_send(bytes).is_err() {
            consumers.remove(&conn);
            pending_in.push_back(In::Closed { conn });
        }
    }
}

/// A consumer's request: its `ReadFeed`, or "retry later" to anything else.
fn consumer_ask<C: FeedCodec>(
    conn: u64,
    id: u64,
    request: C::Request,
    consumers: &mut HashMap<u64, ConsumerWriter>,
    pending_in: &mut VecDeque<In>,
) -> Option<In> {
    if !consumers.contains_key(&conn) {
        return None;
    }
    if let Some(CoreRequestRef::ReadFeed { from, wait_ms, max_bytes }) = request.core() {
        return Some(In::Ask { conn, id, from: from.to_vec(), wait_ms, max_bytes });
    }
    send_consumer(conn, framed::<C>(&ClientFrame::Reply { id, reply: C::retry_reply() }), consumers, pending_in);
    None
}

/// How long a dead host goes unnoticed: a connection to one, and a connect,
/// ends within about this.
const DEAD_LINK: Duration = Duration::from_secs(3);

/// Make the kernel end an idle connection whose other host is gone. A host
/// that loses power, or its network, closes nothing: the relay would wait
/// at a dead leader for ever and tell consumers they are at the end. A live
/// host answers the probes, however slow its process is.
fn end_if_dead(sock: &TcpStream) -> std::io::Result<()> {
    // Small frames must not wait for Nagle.
    sock.set_nodelay(true)?;
    let second = Duration::from_secs(1);
    socket2::SockRef::from(sock).set_tcp_keepalive(&socket2::TcpKeepalive::new().with_time(second).with_interval(second).with_retries(2))
}

/// Configure a consumer socket: keepalive + nodelay, plus `TCP_USER_TIMEOUT`
/// so a dead or blackholed consumer with unacknowledged reply bytes cannot
/// hold a socket indefinitely.
fn prepare_consumer(sock: &TcpStream) -> std::io::Result<()> {
    end_if_dead(sock)?;
    socket2::SockRef::from(sock).set_tcp_user_timeout(Some(CONSUMER_USER_TIMEOUT))
}

/// Connect to an engine.
async fn connect(addr: &str) -> std::io::Result<TcpStream> {
    let sock = tokio::time::timeout(DEAD_LINK, TcpStream::connect(addr)).await.map_err(|_| std::io::ErrorKind::TimedOut)??;
    end_if_dead(&sock)?;
    // The probes stop while an ask is unacknowledged. Upstream links use the
    // short `DEAD_LINK` timeout; consumer sockets use `CONSUMER_USER_TIMEOUT`.
    socket2::SockRef::from(&sock).set_tcp_user_timeout(Some(DEAD_LINK))?;
    Ok(sock)
}

async fn accept<C: FeedCodec>(listener: TcpListener, tx: mpsc::Sender<Ev<C>>, consumers_max: usize) {
    let slots = Arc::new(Semaphore::new(consumers_max.max(1)));
    let mut next = 0u64;
    loop {
        let sock = match listener.accept().await {
            Ok((sock, _)) => sock,
            // No file descriptor left, or the peer is gone already.
            Err(e) => {
                eprintln!("plinth-feedrelay: accept: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let Ok(permit) = slots.clone().try_acquire_owned() else {
            drop(sock);
            continue;
        };
        if prepare_consumer(&sock).is_err() {
            continue;
        }
        next += 1;
        let conn = next;
        let (w, r, queued, cancel) = consumer_channel();
        if tx.send(Ev::Conn(conn, w)).await.is_err() {
            return;
        }
        let tx = tx.clone();
        tokio::spawn(async move {
            let _permit = permit;
            pipe::<C, _>(sock, r, Some(queued), Some(cancel), |f| {
                let tx = tx.clone();
                async move {
                    match f {
                        ClientFrame::Request { id, request } => tx.send(Ev::Ask(conn, id, request)).await.is_ok(),
                        // Each request of a batch is taken like a lone one.
                        ClientFrame::RequestBatch { items } => {
                            for (id, request) in items {
                                if tx.send(Ev::Ask(conn, id, request)).await.is_err() {
                                    return false;
                                }
                            }
                            true
                        }
                        // Replies and pushes come from engines, never from a
                        // consumer: its connection is closed, as an engine would.
                        ClientFrame::Reply { .. } | ClientFrame::ReplyBatch { .. } | ClientFrame::Pushed { .. } | ClientFrame::Ended { .. } | ClientFrame::Started { .. } => false,
                    }
                }
            })
            .await;
            let _ = tx.send(Ev::Closed(conn)).await;
        });
    }
}

/// Write what comes on `out` to `sock`, and hand each frame read to
/// `got`, until either side ends.
async fn pipe<C: FeedCodec, F: std::future::Future<Output = bool>>(
    sock: TcpStream,
    mut out: mpsc::Receiver<Vec<u8>>,
    queued: Option<Arc<AtomicUsize>>,
    mut cancel: Option<oneshot::Receiver<()>>,
    mut got: impl FnMut(Frame<C>) -> F,
) {
    let (mut rd, mut wr) = sock.into_split();
    let mut writer = tokio::spawn(async move {
        while let Some(bytes) = out.recv().await {
            let len = bytes.len();
            let ok = match cancel.as_mut() {
                Some(c) => tokio::select! {
                    biased;
                    _ = c => false,
                    r = wr.write_all(&bytes) => r.is_ok(),
                },
                None => wr.write_all(&bytes).await.is_ok(),
            };
            if let Some(q) = &queued {
                q.fetch_sub(len, Ordering::Relaxed);
            }
            if !ok {
                return;
            }
        }
        let _ = wr.shutdown().await;
    });
    let mut frames = FrameReader::new(plinth_core::limits::CLIENT_FRAME_MAX);
    let mut buf = vec![0u8; 64 << 10];
    'read: loop {
        let n = tokio::select! {
            r = rd.read(&mut buf) => match r {
                Ok(0) | Err(_) => break,
                Ok(n) => n,
            },
            _ = &mut writer => break,
        };
        frames.push(&buf[..n]);
        loop {
            let f = match frames.next_payload() {
                Ok(Some(p)) => match from_bytes::<Frame<C>>(p) {
                    Ok(f) => f,
                    Err(_) => break 'read,
                },
                Ok(None) => break,
                Err(_) => break 'read,
            };
            let ok = tokio::select! {
                ok = got(f) => ok,
                _ = &mut writer => false,
            };
            if !ok {
                break 'read;
            }
        }
    }
    writer.abort();
}

/// True if `In::NodeLost { node }` is already queued for `Relay`.
fn node_loss_pending(pending_in: &VecDeque<In>, node: NodeId) -> bool {
    pending_in.iter().any(|i| matches!(i, In::NodeLost { node: n } if *n == node))
}

/// Send a request on an upstream link, connecting it first if needed.
/// Returns `Some(In::NodeLost { .. })` when the link cannot be used so the
/// event loop handles it directly without self-sending to bounded `tx`.
fn send_up<C: FeedCodec>(link: Link, id: u64, request: C::Request, view: &ClusterView, links: &mut Links, tx: &mpsc::Sender<Ev<C>>) -> Option<In> {
    let bytes = framed::<C>(&ClientFrame::Request { id, request });
    let Err(bytes) = links.try_send(&link, bytes) else { return None };
    if links.open.contains_key(&link) {
        // The previous connection ended (or filled) before its `Ev::Lost` was
        // processed: drop every link to this node and report `NodeLost` so
        // `Relay` drops asks sent on it instead of overwriting the entry and
        // swallowing the stale loss.
        links.drop_node(link.0);
        return Some(In::NodeLost { node: link.0 });
    }
    let Some(addr) = view.clients.get(&link.0).cloned() else {
        links.drop_node(link.0);
        return Some(In::NodeLost { node: link.0 });
    };
    let (cid, r) = links.open(link, bytes);
    let tx = tx.clone();
    tokio::spawn(async move {
        if let Ok(sock) = connect(&addr).await {
            pipe::<C, _>(sock, r, None, None, |f| {
                let tx = tx.clone();
                async move {
                    match f {
                        ClientFrame::Reply { id, reply } => tx.send(Ev::Reply(link, id, reply)).await.is_ok(),
                        // A leader sends the replies of one turn to a connection in
                        // one frame: an answer replaced on a lane, and the new
                        // ask's "retry later" or its answer, may come together.
                        ClientFrame::ReplyBatch { items } => {
                            for (id, reply) in items {
                                if tx.send(Ev::Reply(link, id, reply)).await.is_err() {
                                    return false;
                                }
                            }
                            true
                        }
                        // A leader never asks, and the relay subscribes to nothing:
                        // anything else closes the link (its asks go again on a
                        // new one).
                        ClientFrame::Request { .. } | ClientFrame::RequestBatch { .. } | ClientFrame::Pushed { .. } | ClientFrame::Ended { .. } | ClientFrame::Started { .. } => false,
                    }
                }
            })
            .await;
        }
        let _ = tx.send(Ev::Lost(link, cid)).await;
    });
    None
}

/// Where `owner`'s segment `seg` is kept.
fn segment_file(dir: &Path, owner: GroupId, seg: LogIndex) -> PathBuf {
    dir.join(format!("{}-{:020}.seg", owner.0, seg.0))
}

/// True if `name` is a `segment_file`'s, or its download's (`.part`).
fn is_segment_file(name: &str) -> bool {
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let stem = name.strip_suffix(".seg").or_else(|| name.strip_suffix(".part"));
    stem.and_then(|s| s.split_once('-')).is_some_and(|(owner, seg)| digits(owner) && seg.len() == 20 && digits(seg))
}

/// Make the cache directory, without the segments of an earlier process.
fn empty_cache(dir: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_name().to_str().is_some_and(is_segment_file) {
            std::fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

/// The downloaded segments: the copies kept, oldest first, each with whether it
/// was read to its end, and a lock per segment being downloaded.
#[derive(Default)]
struct Kept {
    files: Mutex<VecDeque<(PathBuf, bool)>>,
    loading: Mutex<HashMap<PathBuf, Arc<Mutex<()>>>>,
}

/// `len` bytes at `offset` of a segment (fewer at its end), from its copy
/// at `path`, downloaded first if not kept and `ask`; `None` if S3 has no such
/// object, or was not to be asked. And whether S3 was asked. Fetches of one
/// segment download it once: the others wait for that download and read its
/// copy.
async fn fetch<S: ObjectStore>(store: &S, key: &str, path: PathBuf, window: (u64, u32), ask: bool, kept: &Kept, max: usize) -> (bool, Result<Option<Vec<u8>>, String>) {
    // A kept copy is read whatever S3 does.
    match kept.read(&path, window).await {
        Ok(None) if ask => {}
        got => return (false, got),
    }
    let gate = kept.loading.lock().await.entry(path.clone()).or_default().clone();
    let result = {
        let _one = gate.lock().await;
        match kept.read(&path, window).await {
            Ok(None) => (true, download(store, key, &path, window, kept, max).await),
            // The one before downloaded it.
            got => (false, got),
        }
    };
    let mut loading = kept.loading.lock().await;
    // Nobody else holds or waits for the lock: forget it.
    if Arc::strong_count(&gate) == 2 {
        loading.remove(&path);
    }
    result
}

/// Download a segment to `path` and read `window` of it.
async fn download<S: ObjectStore>(store: &S, key: &str, path: &Path, window: (u64, u32), kept: &Kept, max: usize) -> Result<Option<Vec<u8>>, String> {
    let tmp = path.with_extension("part");
    let got = match store.get_to_file(key, &tmp).await {
        Ok(Some(got)) if got.meta_crc.is_some_and(|c| c != got.crc) => Err("checksum mismatch".to_string()),
        Ok(Some(_)) => Ok(()),
        Ok(None) => return Ok(None),
        Err(e) => Err(e.to_string()),
    };
    if let Err(e) = got {
        // Perhaps partly written.
        let _ = tokio::fs::remove_file(&tmp).await;
        return Err(format!("{key}: {e}"));
    }
    tokio::fs::rename(&tmp, path).await.map_err(|e| format!("{}: {e}", path.display()))?;
    kept.add(path, max).await;
    kept.read(path, window).await
}

impl Kept {
    /// Keep the copy at `path`, and at most `max` of them. One that was read to
    /// its end goes first: the large segment of a busy group takes many reads,
    /// while those of quiet groups come and go beside it.
    async fn add(&self, path: &Path, max: usize) {
        let mut files = self.files.lock().await;
        while files.len() >= max.max(1) {
            let at = files.iter().position(|(_, read)| *read).unwrap_or(0);
            if let Some((old, _)) = files.remove(at) {
                let _ = tokio::fs::remove_file(old).await;
            }
        }
        files.push_back((path.to_path_buf(), false));
    }

    /// [`read_copy`], and a note if that was the end of it.
    async fn read(&self, path: &Path, window: (u64, u32)) -> Result<Option<Vec<u8>>, String> {
        let Some((bytes, to_end)) = read_copy(path, window).await? else { return Ok(None) };
        if to_end {
            for (_, read) in self.files.lock().await.iter_mut().filter(|(p, _)| p == path) {
                *read = true;
            }
        }
        Ok(Some(bytes))
    }
}

/// `len` bytes at `offset` of the copy at `path` (fewer at its end), and whether
/// its end is among them, or `None` if none is kept. (A copy has its name only
/// once it is whole.)
async fn read_copy(path: &Path, (offset, len): (u64, u32)) -> Result<Option<(Vec<u8>, bool)>, String> {
    let mut f = match tokio::fs::File::open(path).await {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("{}: {e}", path.display())),
    };
    let size = f.metadata().await.map_err(|e| e.to_string())?.len();
    let from = offset.min(size);
    let mut out = vec![0u8; u64::from(len).min(size - from) as usize];
    f.seek(std::io::SeekFrom::Start(from)).await.map_err(|e| e.to_string())?;
    f.read_exact(&mut out).await.map_err(|e| e.to_string())?;
    let to_end = from + out.len() as u64 == size;
    Ok(Some((out, to_end)))
}

/// The first warm segment of `owner` in S3 after `after` and below `below`.
async fn list<S: ObjectStore>(store: &S, owner: GroupId, after: LogIndex, below: LogIndex) -> Result<Option<LogIndex>, String> {
    let prefix = object_prefix(owner, Kind::Warm);
    let start = object_key(owner, Kind::Warm, after);
    let keys = store.list(&prefix, Some(&start), 1).await.map_err(|e| format!("listing {prefix}: {e}"))?;
    Ok(keys.first().and_then(|k| parse_object_key(&prefix, k)).filter(|s| *s < below))
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_helper::store::{Downloaded, MemStore, ObjectMeta, StoreError};

    /// `fetch` that may ask the store: what it read.
    async fn read<S: ObjectStore>(store: &S, key: &str, path: PathBuf, window: (u64, u32), kept: &Kept, max: usize) -> Result<Option<Vec<u8>>, String> {
        fetch(store, key, path, window, true, kept, max).await.1
    }

    #[tokio::test]
    async fn segments_are_listed_below_the_bound_and_read_in_windows_from_a_kept_copy() {
        let s = MemStore::new(DcId(1));
        let g = GroupId(4);
        for i in [3u64, 9, 20] {
            s.insert(&object_key(g, Kind::Warm, LogIndex(i)), (0..100u8).collect());
        }
        let l = |after, below| list(&s, g, LogIndex(after), LogIndex(below));
        assert_eq!(l(0, 100).await, Ok(Some(LogIndex(3))));
        assert_eq!(l(3, 100).await, Ok(Some(LogIndex(9))));
        assert_eq!(l(9, 20).await, Ok(None), "below is exclusive");
        let dir = std::env::temp_dir().join(format!("feedrelay-shell-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let files = Kept::default();
        let key = |i| object_key(g, Kind::Warm, LogIndex(i));
        let at = |i: u64| dir.join(format!("{i}.seg"));
        assert_eq!(read(&s, &key(3), at(3), (10, 5), &files, 1).await, Ok(Some(vec![10, 11, 12, 13, 14])));
        assert_eq!(read(&s, &key(3), at(3), (98, 5), &files, 1).await, Ok(Some(vec![98, 99])), "fewer at the end");
        assert_eq!(read(&s, &key(3), at(3), (200, 5), &files, 1).await, Ok(Some(vec![])));
        assert_eq!(read(&s, &key(7), at(7), (0, 5), &files, 1).await, Ok(None), "no such object");
        assert_eq!(read(&s, &key(9), at(9), (0, 1), &files, 1).await, Ok(Some(vec![0])));
        assert!(!at(3).exists() && at(9).exists(), "the oldest copy goes past files_max");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The large segment of a busy group is read window by window while those of
    /// quiet groups come and go: it is not downloaded again for each.
    #[tokio::test]
    async fn a_copy_still_being_read_outlasts_those_read_to_their_end() {
        let s = MemStore::new(DcId(1));
        let dir = std::env::temp_dir().join(format!("feedrelay-kept-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let key = |i| object_key(GroupId(4), Kind::Warm, LogIndex(i));
        let at = |i: u64| dir.join(format!("{i}.seg"));
        for i in 1..=5 {
            s.insert(&key(i), vec![7; 100]);
        }
        let kept = Kept::default();
        read(&s, &key(1), at(1), (0, 10), &kept, 2).await.unwrap();
        for i in [2, 3, 4] {
            read(&s, &key(i), at(i), (0, 100), &kept, 2).await.unwrap();
            assert!(at(1).exists() && at(i).exists() && !at(i - 1).exists() | (i == 2), "segment {i}");
        }
        // Once it is read to its end too, the oldest goes.
        read(&s, &key(1), at(1), (90, 10), &kept, 2).await.unwrap();
        read(&s, &key(5), at(5), (0, 10), &kept, 2).await.unwrap();
        assert!(!at(1).exists() && at(4).exists() && at(5).exists());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// What an earlier process downloaded is gone once the relay runs, a cut
    /// download too; files that are not the relay's stay.
    #[tokio::test]
    async fn downloads_of_an_earlier_process_are_removed_at_start() {
        let dir = std::env::temp_dir().join(format!("feedrelay-old-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let old = [segment_file(&dir, GroupId(4), LogIndex(3)), segment_file(&dir, GroupId(4), LogIndex(9)).with_extension("part")];
        let others = [dir.join("notes.txt"), dir.join("other.seg")];
        for f in old.iter().chain(&others) {
            std::fs::write(f, b"x").unwrap();
        }
        let cfg = ShellConfig { listen: "127.0.0.1:0".into(), dc: DcId(1), relay: Config::default(), cache_dir: dir.clone(), files_max: 1 };
        let (_view, view) = watch::channel(Arc::default());
        let relay = tokio::spawn(run::<KvCodec, _>(cfg, view, Arc::new(MemStore::new(DcId(1)))));
        let deadline = Instant::now() + Duration::from_secs(10);
        while old.iter().any(|f| f.exists()) {
            assert!(Instant::now() < deadline, "old downloads are kept");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(others.iter().all(|f| f.exists()));
        relay.abort();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A store whose downloads break off.
    struct CutStore;

    impl ObjectStore for CutStore {
        fn dc(&self) -> DcId {
            DcId(1)
        }

        async fn put_file(&self, _: &str, _: &Path, _: u64, _: u32, _: bool) -> Result<(), StoreError> {
            unreachable!("only read from")
        }

        async fn head(&self, _: &str) -> Result<Option<ObjectMeta>, StoreError> {
            unreachable!("only downloaded from")
        }

        async fn get_to_file(&self, _: &str, path: &Path) -> Result<Option<Downloaded>, StoreError> {
            std::fs::write(path, b"part of it").unwrap();
            Err(StoreError("cut".into()))
        }

        async fn list(&self, _: &str, _: Option<&str>, _: usize) -> Result<Vec<String>, StoreError> {
            unreachable!("only downloaded from")
        }

        async fn delete(&self, _: &str) -> Result<(), StoreError> {
            unreachable!("only read from")
        }
    }

    /// A download that fails, or whose bytes are not what was uploaded,
    /// leaves nothing on the disk.
    #[tokio::test]
    async fn a_failed_download_leaves_no_file() {
        let dir = std::env::temp_dir().join(format!("feedrelay-failed-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = segment_file(&dir, GroupId(4), LogIndex(3));
        assert!(read(&CutStore, "k", path.clone(), (0, 5), &Kept::default(), 4).await.is_err());
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0, "cut");
        let s = MemStore::new(DcId(1));
        let upload = dir.join("upload");
        std::fs::write(&upload, b"bytes").unwrap();
        s.put_file("k", &upload, 5, 0, false).await.unwrap();
        std::fs::remove_file(&upload).unwrap();
        assert!(read(&s, "k", path, (0, 5), &Kept::default(), 4).await.is_err(), "not the checksum uploaded");
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A store that takes a download and never answers.
    struct HungStore;

    impl ObjectStore for HungStore {
        fn dc(&self) -> DcId {
            DcId(1)
        }

        async fn put_file(&self, _: &str, _: &Path, _: u64, _: u32, _: bool) -> Result<(), StoreError> {
            unreachable!("only read from")
        }

        async fn head(&self, _: &str) -> Result<Option<ObjectMeta>, StoreError> {
            unreachable!("only downloaded from")
        }

        async fn get_to_file(&self, _: &str, _: &Path) -> Result<Option<Downloaded>, StoreError> {
            std::future::pending().await
        }

        async fn list(&self, _: &str, _: Option<&str>, _: usize) -> Result<Vec<String>, StoreError> {
            unreachable!("only downloaded from")
        }

        async fn delete(&self, _: &str) -> Result<(), StoreError> {
            unreachable!("only read from")
        }
    }

    /// A kept copy is read without the store, and the read says so; one that
    /// may not ask the store finds nothing at once, also while a download of
    /// the segment hangs.
    #[tokio::test]
    async fn a_read_says_whether_the_store_was_asked_and_a_kept_copy_needs_none() {
        let dir = std::env::temp_dir().join(format!("feedrelay-asked-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let s = MemStore::new(DcId(1));
        s.insert("k", b"bytes".to_vec());
        let kept = Kept::default();
        let path = |i| segment_file(&dir, GroupId(4), LogIndex(i));
        let bytes = || Ok(Some(b"byt".to_vec()));
        assert_eq!(fetch(&s, "k", path(3), (0, 3), false, &kept, 4).await, (false, Ok(None)), "not to be asked");
        assert_eq!(fetch(&s, "k", path(3), (0, 3), true, &kept, 4).await, (true, bytes()));
        assert_eq!(fetch(&s, "no such key", path(5), (0, 3), true, &kept, 4).await, (true, Ok(None)));
        for ask in [true, false] {
            assert_eq!(fetch(&HungStore, "k", path(3), (0, 3), ask, &kept, 4).await, (false, bytes()), "kept");
        }
        let hung = fetch(&HungStore, "k", path(9), (0, 3), true, &kept, 4);
        let other = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            fetch(&HungStore, "k", path(9), (0, 3), false, &kept, 4).await
        };
        tokio::select! {
            _ = hung => panic!("the store answered"),
            got = other => assert_eq!(got, (false, Ok(None))),
        }
        // A copy that cannot be read says nothing of the store either.
        std::fs::create_dir(path(7)).unwrap();
        let (asked, got) = fetch(&s, "k", path(7), (0, 3), true, &kept, 4).await;
        assert!(!asked && got.is_err(), "{got:?}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn red_fetches_of_one_segment_at_once_download_it_once() {
        let s = MemStore::new(DcId(1));
        let key = object_key(GroupId(4), Kind::Warm, LogIndex(3));
        s.insert(&key, (0..100u8).collect());
        let dir = std::env::temp_dir().join(format!("feedrelay-once-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let kept = Kept::default();
        let path = dir.join("3.seg");
        let reads = (0..8u64).map(|i| read(&s, &key, path.clone(), (i, 2), &kept, 4));
        let got = futures_join(reads).await;
        for (i, r) in got.into_iter().enumerate() {
            assert_eq!(r, Ok(Some(vec![i as u8, i as u8 + 1])));
        }
        assert_eq!(kept.files.lock().await.len(), 1, "one copy, downloaded once");
        assert!(kept.loading.lock().await.is_empty(), "no lock kept after the downloads");
        assert!(!path.with_extension("part").exists());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    type KvFrame = Frame<KvCodec>;

    /// Read one frame from `sock`.
    async fn read_frame(sock: &mut TcpStream, frames: &mut FrameReader) -> Option<KvFrame> {
        let mut buf = vec![0u8; 64 << 10];
        loop {
            if let Ok(Some(p)) = frames.next_payload() {
                return from_bytes(p).ok();
            }
            let n = sock.read(&mut buf).await.ok().filter(|n| *n > 0)?;
            frames.push(&buf[..n]);
        }
    }

    /// How the test leader answers.
    #[derive(Clone, Copy, PartialEq)]
    enum Answers {
        /// Each reply in a `Reply` frame.
        Alone,
        /// Each reply in a `ReplyBatch` frame.
        Batched,
        /// An `Ended` frame first on each connection (the relay
        /// subscribes to nothing: never asked for).
        EndedFirst,
    }

    /// A leader of group 4 with nothing written: its info, and every
    /// position at its end. Counts its connections and the ones the relay
    /// closed; drops every one when `cut` says so.
    async fn leader(listener: TcpListener, accepted: Arc<std::sync::atomic::AtomicUsize>, closed: Arc<std::sync::atomic::AtomicUsize>, cut: watch::Receiver<u32>, answers: Answers) {
        use plinth_core::feed::FeedInfo;
        use plinth_kvtest::{KvReply, KvRequest};
        loop {
            let Ok((mut sock, _)) = listener.accept().await else { return };
            accepted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mut cut = cut.clone();
            cut.borrow_and_update();
            let closed = closed.clone();
            tokio::spawn(async move {
                let mut frames = FrameReader::new(plinth_core::limits::CLIENT_FRAME_MAX);
                if answers == Answers::EndedFirst && sock.write_all(&framed::<KvCodec>(&ClientFrame::Ended { groups: vec![(GroupId(4), None)] })).await.is_err() {
                    return;
                }
                loop {
                    let f = tokio::select! {
                        f = read_frame(&mut sock, &mut frames) => f,
                        _ = cut.changed() => return,
                    };
                    let Some(f) = f else {
                        closed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        return;
                    };
                    let ClientFrame::Request { id, request: KvRequest::Core(request) } = f else { return };
                    let reply = match request {
                        CoreRequest::FeedInfo { groups } => KvReply::FeedInfo { infos: groups.iter().map(|g| FeedInfo { group: *g, term: 1, ..FeedInfo::default() }).collect(), not_leader: vec![] },
                        CoreRequest::ReadFeed { from, .. } => KvReply::Feed {
                            chunks: from.iter().map(|f| plinth_core::feed::FeedChunk { group: f.pos.group, records: plinth_core::feed::FeedRecords::new(), next: f.pos, at_end: true }).collect(),
                            not_leader: vec![],
                            rewound: vec![],
                        },
                        _ => return,
                    };
                    let frame = if answers == Answers::Batched { ClientFrame::ReplyBatch { items: vec![(id, reply)] } } else { ClientFrame::Reply { id, reply } };
                    if sock.write_all(&framed::<KvCodec>(&frame)).await.is_err() {
                        return;
                    }
                }
            });
        }
    }

    /// A host that dies says nothing: a connection to it, or one from it,
    /// must end by itself, and a connect must not wait for the kernel's two
    /// minutes.
    #[tokio::test]
    async fn a_dead_host_is_noticed() {
        let up = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sock = connect(&up.local_addr().unwrap().to_string()).await.unwrap();
        let s = socket2::SockRef::from(&sock);
        assert_eq!(s.tcp_user_timeout().unwrap(), Some(DEAD_LINK));
        assert!(s.keepalive().unwrap() && sock.nodelay().unwrap());
        assert_eq!((s.tcp_keepalive_time().unwrap(), s.tcp_keepalive_interval().unwrap(), s.tcp_keepalive_retries().unwrap()), (Duration::from_secs(1), Duration::from_secs(1), 2));
        // A full accept queue drops new connects, as a dead host does.
        let full = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
        full.bind(&"127.0.0.1:0".parse::<std::net::SocketAddr>().unwrap().into()).unwrap();
        full.listen(0).unwrap();
        let addr = full.local_addr().unwrap().as_socket().unwrap().to_string();
        let mut waiting = Vec::new();
        for _ in 0..4 {
            let addr = addr.clone();
            waiting.push(tokio::spawn(async move { TcpStream::connect(addr).await }));
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        let late = tokio::time::timeout(2 * DEAD_LINK, connect(&addr)).await.expect("a connect that never ends");
        assert_eq!(late.unwrap_err().kind(), std::io::ErrorKind::TimedOut);
    }

    /// A consumer that is alive but does not read for longer than
    /// `DEAD_LINK`, an answer larger than its window on the way, keeps its
    /// connection and gets the whole answer.
    #[tokio::test]
    async fn a_busy_consumer_gets_its_whole_answer() {
        use plinth_core::feed::{FeedBytes, FeedChunk, FeedPos, FeedRecords};
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let (tx, mut rx) = mpsc::channel::<Ev<KvCodec>>(64);
        tokio::spawn(accept::<KvCodec>(l, tx, 16));
        let mut consumer = TcpStream::connect(addr).await.unwrap();
        let Some(Ev::Conn(_, w)) = rx.recv().await else { panic!("no connection") };
        let pos = FeedPos::start(GroupId(4));
        let mut records = FeedRecords::new();
        records.push(&FeedBytes::new(vec![7u8; 4 << 20]), 0..4 << 20, pos);
        let chunk = FeedChunk { group: GroupId(4), records, next: pos, at_end: false };
        let reply = plinth_kvtest::KvReply::Feed { chunks: vec![chunk], not_leader: vec![], rewound: vec![] };
        w.try_send(framed::<KvCodec>(&ClientFrame::Reply { id: 1, reply })).unwrap();
        let busy = DEAD_LINK + Duration::from_secs(2);
        assert!(tokio::time::timeout(busy, rx.recv()).await.is_err(), "the relay gave the consumer up");
        let mut frames = FrameReader::new(plinth_core::limits::CLIENT_FRAME_MAX);
        let mut buf = vec![0u8; 64 << 10];
        while frames.next_payload().unwrap().is_none() {
            let n = consumer.read(&mut buf).await.expect("the connection holds");
            assert!(n > 0, "the answer was cut");
            frames.push(&buf[..n]);
        }
    }

    #[tokio::test]
    async fn the_process_serves_consumers_through_a_leader_it_reconnects_to() {
        use plinth_core::feed::{FeedFrom, FeedPos};
        use plinth_directory::keys::GroupMembers;
        use plinth_kvtest::{KvReply, KvRequest};
        let g = GroupId(4);
        let up = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut view = ClusterView::default();
        view.groups.insert(g, GroupMembers { voters: vec![NodeId(1)], learners: vec![], restored: None });
        view.clients.insert(NodeId(1), up.local_addr().unwrap().to_string());
        let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (cut_tx, cut_rx) = watch::channel(0u32);
        tokio::spawn(leader(up, accepted.clone(), Arc::default(), cut_rx, Answers::Alone));
        let listen = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().to_string();
        let dir = std::env::temp_dir().join(format!("feedrelay-run-{}", std::process::id()));
        let cfg = ShellConfig { listen: listen.clone(), dc: DcId(1), relay: Config::default(), cache_dir: dir.clone(), files_max: 4 };
        let (_view_tx, view_rx) = watch::channel(Arc::new(view));
        let relay = tokio::spawn(run::<KvCodec, _>(cfg, view_rx, Arc::new(plinth_helper::store::MemStore::new(DcId(1)))));
        let mut consumer = loop {
            match TcpStream::connect(&listen).await {
                Ok(c) => break c,
                Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        };
        let mut frames = FrameReader::new(plinth_core::limits::CLIENT_FRAME_MAX);
        let read_feed = KvRequest::Core(CoreRequest::ReadFeed { from: vec![FeedFrom { pos: FeedPos::start(g), checkpoints: vec![] }], wait_ms: 0, max_bytes: 1 << 20 });
        for round in 0..2u64 {
            consumer.write_all(&framed::<KvCodec>(&ClientFrame::Request { id: round, request: read_feed.clone() })).await.unwrap();
            let Some(ClientFrame::Reply { id, reply: KvReply::Feed { chunks, .. } }) = read_frame(&mut consumer, &mut frames).await else { panic!("round {round}: no feed answer") };
            assert_eq!(id, round);
            assert!(chunks[0].at_end && chunks[0].next == FeedPos::start(g), "{chunks:?}");
            // The leader's connections go: the next ask connects again.
            cut_tx.send(round as u32 + 1).unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(accepted.load(std::sync::atomic::Ordering::SeqCst) >= 3, "the info and back lanes, then again after the cut");
        // Anything but a feed read is answered "retry later".
        let other = KvRequest::Core(CoreRequest::FeedInfo { groups: vec![g] });
        consumer.write_all(&framed::<KvCodec>(&ClientFrame::Request { id: 9, request: other })).await.unwrap();
        let Some(ClientFrame::Reply { id: 9, reply: KvReply::Err(_) }) = read_frame(&mut consumer, &mut frames).await else { panic!("not retry") };
        relay.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A relay process in front of one test leader of group 4.
    struct Bench {
        consumer: TcpStream,
        frames: FrameReader,
        relay: tokio::task::JoinHandle<Result<(), String>>,
        dir: PathBuf,
        /// Leader connections the relay closed.
        closed: Arc<std::sync::atomic::AtomicUsize>,
        _cut: watch::Sender<u32>,
        _view: watch::Sender<Arc<ClusterView>>,
    }

    impl Bench {
        async fn start(name: &str, answers: Answers) -> Bench {
            use plinth_directory::keys::GroupMembers;
            let up = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut view = ClusterView::default();
            view.groups.insert(GroupId(4), GroupMembers { voters: vec![NodeId(1)], learners: vec![], restored: None });
            view.clients.insert(NodeId(1), up.local_addr().unwrap().to_string());
            let closed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let (cut, cut_rx) = watch::channel(0u32);
            tokio::spawn(leader(up, Arc::default(), closed.clone(), cut_rx, answers));
            let listen = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().to_string();
            let dir = std::env::temp_dir().join(format!("feedrelay-{name}-{}", std::process::id()));
            let cfg = ShellConfig { listen: listen.clone(), dc: DcId(1), relay: Config::default(), cache_dir: dir.clone(), files_max: 4 };
            let (view_tx, view_rx) = watch::channel(Arc::new(view));
            let relay = tokio::spawn(run::<KvCodec, _>(cfg, view_rx, Arc::new(plinth_helper::store::MemStore::new(DcId(1)))));
            let consumer = loop {
                match TcpStream::connect(&listen).await {
                    Ok(c) => break c,
                    Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
                }
            };
            let frames = FrameReader::new(plinth_core::limits::CLIENT_FRAME_MAX);
            Bench { consumer, frames, relay, dir, closed, _cut: cut, _view: view_tx }
        }

        async fn send(&mut self, frame: &KvFrame) {
            self.consumer.write_all(&framed::<KvCodec>(frame)).await.unwrap();
        }

        /// The next frame to the consumer (`None`: the relay closed it);
        /// fails the test after 10 s.
        async fn next(&mut self) -> Option<KvFrame> {
            tokio::time::timeout(Duration::from_secs(10), read_frame(&mut self.consumer, &mut self.frames)).await.expect("the relay answers or closes in time")
        }

        fn stop(self) {
            self.relay.abort();
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    /// A feed read of group 4 from its start.
    fn read_feed() -> plinth_kvtest::KvRequest {
        use plinth_core::feed::{FeedFrom, FeedPos};
        plinth_kvtest::KvRequest::Core(CoreRequest::ReadFeed { from: vec![FeedFrom { pos: FeedPos::start(GroupId(4)), checkpoints: vec![] }], wait_ms: 0, max_bytes: 1 << 20 })
    }

    /// Is `f` the answer to `id`: group 4 at its start, at its end?
    fn is_feed_answer(f: &Option<KvFrame>, want: u64) -> bool {
        use plinth_core::feed::FeedPos;
        matches!(f, Some(ClientFrame::Reply { id, reply: plinth_kvtest::KvReply::Feed { chunks, .. } })
            if *id == want && chunks[0].at_end && chunks[0].next == FeedPos::start(GroupId(4)))
    }

    /// Replies a leader batches into one frame are each taken: the
    /// consumer is answered (it waited forever when they were dropped).
    #[tokio::test]
    async fn a_leaders_batched_replies_are_taken() {
        let mut b = Bench::start("batch", Answers::Batched).await;
        b.send(&ClientFrame::Request { id: 1, request: read_feed() }).await;
        let answer = b.next().await;
        assert!(is_feed_answer(&answer, 1), "{answer:?}");
        b.stop();
    }

    /// Each request of a consumer's batch is taken like a lone one: feed
    /// reads answered, anything else "retry later" (the whole batch was
    /// dropped unanswered before).
    #[tokio::test]
    async fn a_consumers_batched_requests_are_each_answered() {
        use plinth_kvtest::{KvReply, KvRequest};
        let mut b = Bench::start("reqbatch", Answers::Alone).await;
        let other = KvRequest::Core(CoreRequest::FeedInfo { groups: vec![GroupId(4)] });
        b.send(&ClientFrame::RequestBatch { items: vec![(1, read_feed()), (2, other), (3, read_feed())] }).await;
        let mut got = Vec::new();
        for _ in 0..3 {
            got.push(b.next().await);
        }
        let id_of = |f: &Option<KvFrame>| if let Some(ClientFrame::Reply { id, .. }) = f { *id } else { u64::MAX };
        got.sort_by_key(id_of);
        // The third request took the first's place, perhaps before it was
        // known that the group is at its end.
        assert!(matches!(&got[0], Some(ClientFrame::Reply { id: 1, reply: KvReply::Feed { chunks, .. } }) if chunks[0].next == plinth_core::feed::FeedPos::start(GroupId(4))), "{:?}", got[0]);
        assert!(matches!(got[1], Some(ClientFrame::Reply { id: 2, reply: KvReply::Err(_) })), "{:?}", got[1]);
        assert!(is_feed_answer(&got[2], 3), "{:?}", got[2]);
        b.stop();
    }

    /// A consumer sending what only an engine sends (a reply, a push)
    /// loses its connection, as an engine's client would.
    #[tokio::test]
    async fn a_consumer_sending_engine_frames_is_cut() {
        use plinth_kvtest::KvReply;
        let frames: [KvFrame; 4] = [
            ClientFrame::Reply { id: 1, reply: KvReply::Done { version: 0 } },
            ClientFrame::ReplyBatch { items: vec![(1, KvReply::Done { version: 0 })] },
            ClientFrame::Pushed { next: 1, events: vec![()] },
            ClientFrame::Ended { groups: vec![(GroupId(4), None)] },
        ];
        for (i, frame) in frames.iter().enumerate() {
            let mut b = Bench::start(&format!("cut{i}"), Answers::Alone).await;
            b.send(frame).await;
            let next = b.next().await;
            assert!(next.is_none(), "frame {i}: not cut, got {next:?}");
            b.stop();
        }
    }

    /// A leader sending what it was never asked for (the end of a
    /// subscription: the relay subscribes to nothing) has that connection
    /// closed.
    #[tokio::test]
    async fn a_leader_sending_unasked_frames_is_cut() {
        let mut b = Bench::start("unasked", Answers::EndedFirst).await;
        b.send(&ClientFrame::Request { id: 1, request: read_feed() }).await;
        let deadline = Instant::now() + Duration::from_secs(10);
        while b.closed.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            assert!(Instant::now() < deadline, "the relay kept a leader's connection that sent an unasked frame");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        b.stop();
    }

    /// Dropping a link's writer must close the socket and end `pipe` instead
    /// of leaking the read task and open TCP connection while the peer is idle.
    #[tokio::test]
    async fn dropping_the_writer_ends_pipe_and_closes_the_socket() {
        let up = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sock = TcpStream::connect(up.local_addr().unwrap()).await.unwrap();
        let (mut peer, _) = up.accept().await.unwrap();
        let (w, r) = mpsc::channel(4);
        let task = tokio::spawn(async move { pipe::<KvCodec, _>(sock, r, None, None, |_| async { true }).await });
        drop(w);
        tokio::time::timeout(Duration::from_secs(2), task).await.expect("pipe did not exit after its writer dropped").unwrap();
        let mut b = [0u8; 1];
        let n = tokio::time::timeout(Duration::from_secs(2), peer.read(&mut b)).await.expect("peer saw no close").unwrap();
        assert_eq!(n, 0);
    }

    /// A stale `Ev::Lost` from an earlier connection must not drop a newer
    /// reconnected link or report `NodeLost`, while the current link's loss
    /// does; a node missing from the cluster view drops any dead link and
    /// reports `NodeLost` once.
    #[tokio::test]
    async fn stale_lost_event_keeps_the_reconnected_link() {
        let up = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut view = ClusterView::default();
        view.clients.insert(NodeId(1), up.local_addr().unwrap().to_string());
        let link: Link = (NodeId(1), Some(Lane::Back));
        let mut links = Links::default();
        let (tx, _rx) = mpsc::channel::<Ev<KvCodec>>(16);
        // First connection opens as cid1, then dies (its receiver drops).
        let (cid1, r1) = links.open(link, vec![1]);
        drop(r1);
        // First `send_up` sees the dead entry, removes it, and reports `NodeLost`.
        let lost = send_up::<KvCodec>(link, 2, read_feed(), &view, &mut links, &tx);
        assert!(matches!(lost, Some(In::NodeLost { node }) if node == NodeId(1)));
        assert!(!links.open.contains_key(&link));
        // Next `send_up` opens cid2 before the delayed `Ev::Lost(link, cid1)` is processed.
        assert!(send_up::<KvCodec>(link, 3, read_feed(), &view, &mut links, &tx).is_none());
        let (_peer, _) = tokio::time::timeout(Duration::from_secs(2), up.accept()).await.expect("reconnected").unwrap();
        // Stale loss from cid1 is ignored and leaves the new link open.
        assert!(!links.lost(&link, cid1));
        assert!(links.try_send(&link, vec![]).is_ok(), "reconnected link was dropped");
        // Current link's loss removes it and reports NodeLost.
        let cid2 = links.open[&link].0;
        assert_ne!(cid2, cid1);
        assert!(links.lost(&link, cid2));
        assert!(!links.open.contains_key(&link));
        // Missing address in cluster view reports NodeLost directly.
        view.clients.clear();
        let (tx2, _rx2) = mpsc::channel::<Ev<KvCodec>>(16);
        let lost = send_up::<KvCodec>(link, 4, read_feed(), &view, &mut links, &tx2);
        assert!(matches!(lost, Some(In::NodeLost { node }) if node == NodeId(1)));
    }

    /// Replacing a dead link in `send_up` (whose receiver dropped before its
    /// `Ev::Lost` was processed) must report `In::NodeLost` instead of silently
    /// overwriting the link and letting the stale `Ev::Lost` be dropped, which
    /// leaves replaced `Lane::Tail` asks orphaned in `Relay::upstream` until
    /// `Relay::tick` falsely resets the healthy leader `FEED_WAIT_MS_MAX + HUNG_MS`
    /// later.
    #[tokio::test]
    async fn dead_link_in_send_up_reports_node_lost_and_clears_replaced_tail_ask() {
        use plinth_core::feed::{FeedChunk, FeedFrom, FeedInfo, FeedPos, FeedRecords, FEED_WAIT_MS_MAX};
        use plinth_kvtest::KvRequest;
        let up = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (g1, g2, n1, n2) = (GroupId(1), GroupId(2), NodeId(1), NodeId(2));
        let mut view = ClusterView::default();
        view.clients.insert(n1, up.local_addr().unwrap().to_string());
        let mut relay = Relay::new(Config::default());
        let mut out = Vec::new();
        relay.handle(
            In::Groups(vec![
                GroupView { group: g1, voters: vec![n1, n2], restored_as: None },
                GroupView { group: g2, voters: vec![n1, n2], restored_as: None },
            ]),
            0,
            &mut out,
        );
        let drive_to_tail = |relay: &mut Relay, mut queue: Vec<Out>| -> (u64, Vec<FeedFrom>) {
            let mut tail = None;
            while !queue.is_empty() {
                let mut next = Vec::new();
                for o in queue {
                    let input = match o {
                        Out::Info { ask, groups, .. } => {
                            let infos = groups.into_iter().map(|g| FeedInfo { group: g, term: 1, ..FeedInfo::default() }).collect();
                            In::Info { ask, result: Ok((infos, vec![])) }
                        }
                        Out::List { req, .. } => In::Listed { req, result: Ok(None) },
                        Out::Read { ask, lane: Lane::Back, from, .. } => {
                            let chunks = from.into_iter().map(|f| FeedChunk { group: f.pos.group, records: FeedRecords::new(), next: f.pos, at_end: true }).collect();
                            In::Read { ask, result: Ok((chunks, vec![], vec![])) }
                        }
                        Out::Read { ask, lane: Lane::Tail(0), from, .. } => {
                            tail = Some((ask, from));
                            continue;
                        }
                        other => panic!("unexpected output: {other:?}"),
                    };
                    relay.handle(input, 0, &mut next);
                }
                queue = next;
            }
            tail.expect("tail ask")
        };
        let ask_from = |g| vec![FeedFrom { pos: FeedPos::start(g), checkpoints: vec![] }];
        // Park ask1 on Lane::Tail(0) for g1.
        relay.handle(In::Ask { conn: 1, id: 1, from: ask_from(g1), wait_ms: FEED_WAIT_MS_MAX, max_bytes: 1 << 20 }, 0, &mut out);
        let (ask1, _) = drive_to_tail(&mut relay, std::mem::take(&mut out));
        let link: Link = (n1, Some(Lane::Tail(0)));
        let mut links = Links::default();
        let (tx, mut rx) = mpsc::channel::<Ev<KvCodec>>(16);
        // cid1 carries ask1, then dies before Ev::Lost(link, cid1) is processed.
        let (cid1, r1) = links.open(link, vec![1]);
        drop(r1);
        // Adding g2 replaces ask1 with ask2 on Lane::Tail(0) while ask1 stays in Relay::upstream.
        relay.handle(In::Ask { conn: 2, id: 1, from: ask_from(g2), wait_ms: FEED_WAIT_MS_MAX, max_bytes: 1 << 20 }, 0, &mut out);
        let (ask2, from2) = drive_to_tail(&mut relay, std::mem::take(&mut out));
        assert_ne!(ask2, ask1);
        let req2 = KvRequest::Core(CoreRequest::ReadFeed { from: from2, wait_ms: FEED_WAIT_MS_MAX, max_bytes: 1 << 20 });
        let immediate = send_up::<KvCodec>(link, ask2, req2, &view, &mut links, &tx);
        // Process the immediate return from send_up, pending Ev::Lost(link, cid1), and any Ev::Done.
        let mut lost_reported = false;
        if let Some(input) = immediate {
            if matches!(input, In::NodeLost { node } if node == n1) {
                lost_reported = true;
            }
            relay.handle(input, 10, &mut out);
        }
        if links.lost(&link, cid1) {
            lost_reported = true;
            relay.handle(In::NodeLost { node: n1 }, 10, &mut out);
        }
        while let Ok(ev) = rx.try_recv() {
            if let Ev::Done(input) = ev {
                if matches!(input, In::NodeLost { node } if node == n1) {
                    lost_reported = true;
                }
                relay.handle(input, 10, &mut out);
            }
        }
        assert!(lost_reported, "dead link replacement in send_up must report In::NodeLost");
        let resets_after_loss = relay.stats().resets;
        // Advancing past FEED_WAIT_MS_MAX + HUNG_MS must not trigger a delayed
        // reset from an orphaned ask1.
        out.clear();
        relay.handle(In::Tick, u64::from(FEED_WAIT_MS_MAX) + crate::relay::HUNG_MS + 100, &mut out);
        assert_eq!(relay.stats().resets, resets_after_loss, "orphaned ask1 triggered a delayed reset");
    }

    /// The relay must cap concurrent consumer connections instead of accepting
    /// sockets without bound, and release slots when existing consumers close.
    #[tokio::test]
    async fn consumer_connection_cap_rejects_excess_connections() {
        use plinth_kvtest::{KvReply, KvRequest};
        let listen = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().to_string();
        let dir = std::env::temp_dir().join(format!("feedrelay-cap-{}", std::process::id()));
        let cfg = ShellConfig {
            listen: listen.clone(),
            dc: DcId(1),
            relay: Config { asks_max: 4, ..Config::default() },
            cache_dir: dir.clone(),
            files_max: 4,
        };
        let (_view_tx, view_rx) = watch::channel(Arc::default());
        let relay = tokio::spawn(run::<KvCodec, _>(cfg, view_rx, Arc::new(MemStore::new(DcId(1)))));
        let first = loop {
            match TcpStream::connect(&listen).await {
                Ok(c) => break c,
                Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        };
        let mut kept = vec![first];
        for _ in 0..3 {
            kept.push(TcpStream::connect(&listen).await.unwrap());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        // Excess connections beyond the cap must be closed promptly.
        for i in 0..4 {
            let mut extra = TcpStream::connect(&listen).await.unwrap();
            let mut b = [0u8; 1];
            let closed = tokio::time::timeout(Duration::from_secs(1), extra.read(&mut b)).await;
            assert!(
                matches!(closed, Ok(Ok(0)) | Ok(Err(_))),
                "excess consumer {i} was not rejected: {closed:?}"
            );
        }
        // Dropping one held connection frees a slot for a new consumer.
        kept.pop();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut replacement = TcpStream::connect(&listen).await.unwrap();
        let other = KvRequest::Core(CoreRequest::FeedInfo { groups: vec![GroupId(4)] });
        replacement.write_all(&framed::<KvCodec>(&ClientFrame::Request { id: 1, request: other })).await.unwrap();
        let mut frames = FrameReader::new(plinth_core::limits::CLIENT_FRAME_MAX);
        let got = tokio::time::timeout(Duration::from_secs(2), read_frame(&mut replacement, &mut frames)).await.expect("answered");
        assert!(matches!(got, Some(ClientFrame::Reply { id: 1, reply: KvReply::Err(_) })), "{got:?}");
        relay.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A consumer that stops reading while pipelining large cached replies
    /// must be disconnected instead of growing an unbounded outbound queue,
    /// without deadlocking or stalling healthy consumers.
    #[tokio::test]
    async fn slow_consumer_is_disconnected_instead_of_queuing_unbounded_replies() {
        use plinth_core::feed::{FeedChunk, FeedFrom, FeedInfo, FeedItem, FeedMark, FeedPos, FeedRecord};
        use plinth_directory::keys::GroupMembers;
        use plinth_kvtest::{KvReply, KvRequest};
        let g = GroupId(4);
        let up = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut view = ClusterView::default();
        view.groups.insert(g, GroupMembers { voters: vec![NodeId(1)], learners: vec![], restored: None });
        view.clients.insert(NodeId(1), up.local_addr().unwrap().to_string());
        let next_pos = FeedPos { group: g, seg: LogIndex(1), offset: 1, last: FeedMark { index: LogIndex(1), term: 1 } };
        let records = plinth_wire::feed_records(&[FeedRecord {
            mark: FeedMark { index: LogIndex(1), term: 1 },
            closing: false,
            after: next_pos,
            items: vec![FeedItem { bytes: vec![7u8; 900 << 10], attached: vec![] }],
        }]);
        let leader_task = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = up.accept().await else { return };
                let records = records.clone();
                tokio::spawn(async move {
                    let mut frames = FrameReader::new(plinth_core::limits::CLIENT_FRAME_MAX);
                    while let Some(f) = read_frame(&mut sock, &mut frames).await {
                        let ClientFrame::Request { id, request: KvRequest::Core(request) } = f else { return };
                        let reply = match request {
                            CoreRequest::FeedInfo { groups } => KvReply::FeedInfo {
                                infos: groups.iter().map(|g| FeedInfo { group: *g, term: 1, applied: LogIndex(10), terms: vec![(LogIndex(1), 1)], ..FeedInfo::default() }).collect(),
                                not_leader: vec![],
                            },
                            CoreRequest::ReadFeed { from, .. } => {
                                let chunks = from
                                    .iter()
                                    .map(|f| FeedChunk { group: f.pos.group, records: records.clone(), next: next_pos, at_end: false })
                                    .collect();
                                KvReply::Feed { chunks, not_leader: vec![], rewound: vec![] }
                            }
                            _ => return,
                        };
                        if sock.write_all(&framed::<KvCodec>(&ClientFrame::Reply { id, reply })).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        let listen = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().to_string();
        let dir = std::env::temp_dir().join(format!("feedrelay-slow-{}", std::process::id()));
        let cfg = ShellConfig { listen: listen.clone(), dc: DcId(1), relay: Config::default(), cache_dir: dir.clone(), files_max: 4 };
        let (_view_tx, view_rx) = watch::channel(Arc::new(view));
        let relay = tokio::spawn(run::<KvCodec, _>(cfg, view_rx, Arc::new(MemStore::new(DcId(1)))));
        let mut healthy = loop {
            match TcpStream::connect(&listen).await {
                Ok(c) => break c,
                Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        };
        let req = KvRequest::Core(CoreRequest::ReadFeed {
            from: vec![FeedFrom { pos: FeedPos::start(g), checkpoints: vec![] }],
            wait_ms: 0,
            max_bytes: 2 << 20,
        });
        // Warm the relay cache with the 1 MiB chunk.
        healthy.write_all(&framed::<KvCodec>(&ClientFrame::Request { id: 1, request: req.clone() })).await.unwrap();
        let mut hframes = FrameReader::new(plinth_core::limits::CLIENT_FRAME_MAX);
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(5), read_frame(&mut healthy, &mut hframes)).await,
            Ok(Some(ClientFrame::Reply { id: 1, reply: KvReply::Feed { .. } }))
        ));
        // Slow consumer shrinks its receive buffer, pipelines 64 cached 1 MiB
        // requests (64 MiB of replies), and stops reading.
        let mut slow = TcpStream::connect(&listen).await.unwrap();
        let _ = socket2::SockRef::from(&slow).set_recv_buffer_size(8192);
        const BATCH: usize = 64;
        let items: Vec<(u64, KvRequest)> = (1..=BATCH as u64).map(|id| (id, req.clone())).collect();
        slow.write_all(&framed::<KvCodec>(&ClientFrame::RequestBatch { items })).await.unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        // Healthy consumer stays responsive.
        healthy.write_all(&framed::<KvCodec>(&ClientFrame::Request { id: 2, request: req })).await.unwrap();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(5), read_frame(&mut healthy, &mut hframes)).await,
            Ok(Some(ClientFrame::Reply { id: 2, reply: KvReply::Feed { .. } }))
        ));
        // Slow consumer must have been disconnected before all 64 replies were queued.
        let mut received = 0usize;
        let mut sframes = FrameReader::new(plinth_core::limits::CLIENT_FRAME_MAX);
        while received < BATCH {
            match tokio::time::timeout(Duration::from_secs(5), read_frame(&mut slow, &mut sframes)).await {
                Ok(Some(_)) => received += 1,
                Ok(None) => break,
                Err(_) => panic!("timed out waiting for slow consumer EOF after {received} replies"),
            }
        }
        assert!(received < BATCH, "slow consumer received all {received} replies instead of being disconnected");
        relay.abort();
        leader_task.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Running the shell with an already-closed cluster view channel must
    /// return an error without wiping `cache_dir`.
    #[tokio::test]
    async fn closed_cluster_view_returns_error_without_wiping_cache_dir() {
        let dir = std::env::temp_dir().join(format!("feedrelay-closed-view-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let seg = segment_file(&dir, GroupId(4), LogIndex(3));
        std::fs::write(&seg, b"keep").unwrap();
        let (view_tx, view_rx) = watch::channel(Arc::default());
        drop(view_tx);
        let cfg = ShellConfig { listen: "127.0.0.1:0".into(), dc: DcId(1), relay: Config::default(), cache_dir: dir.clone(), files_max: 4 };
        let res = run::<KvCodec, _>(cfg, view_rx, Arc::new(MemStore::new(DcId(1)))).await;
        let kept = seg.exists();
        let _ = std::fs::remove_dir_all(&dir);
        assert!(res.is_err(), "closed cluster view must return Err, got {res:?}");
        assert!(kept, "cache_dir must not be wiped before rejecting a closed view");
    }

    /// Consumer sockets must enable `TCP_USER_TIMEOUT` (longer than
    /// `DEAD_LINK` so busy consumers are not cut prematurely, while blackholed
    /// consumers are reaped).
    #[tokio::test]
    async fn consumer_socket_enables_tcp_user_timeout() {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let _client = TcpStream::connect(addr).await.unwrap();
        let (sock, _) = l.accept().await.unwrap();
        prepare_consumer(&sock).unwrap();
        let s = socket2::SockRef::from(&sock);
        assert_eq!(s.tcp_user_timeout().unwrap(), Some(CONSUMER_USER_TIMEOUT));
        assert!(s.keepalive().unwrap() && sock.nodelay().unwrap());
    }

    /// Losing one upstream lane to a node emits `In::NodeLost { node }` for the
    /// whole node, so `Links::lost` and `send_up` must drop every sibling lane
    /// for that node (leaving other nodes untouched) so delayed idle-lane
    /// timeouts cannot spuriously reset a healthy reconnected leader.
    #[tokio::test]
    async fn losing_one_lane_drops_all_sibling_lanes_for_that_node() {
        let up = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (n1, n2) = (NodeId(1), NodeId(2));
        let mut view = ClusterView::default();
        view.clients.insert(n1, up.local_addr().unwrap().to_string());
        let mut links = Links::default();
        let (tx, _rx) = mpsc::channel::<Ev<KvCodec>>(16);

        let info: Link = (n1, None);
        let back: Link = (n1, Some(Lane::Back));
        let slow: Link = (n1, Some(Lane::Slow));
        let tail: Link = (n1, Some(Lane::Tail(0)));
        let other: Link = (n2, Some(Lane::Back));

        let (_cid_info, mut r_info) = links.open(info, vec![1]);
        let (cid_back, _r_back) = links.open(back, vec![2]);
        let (cid_slow, mut r_slow) = links.open(slow, vec![3]);
        let (_cid_tail, mut r_tail) = links.open(tail, vec![4]);
        let (_cid_other, _r_other) = links.open(other, vec![5]);

        // Losing `Back` must drop every lane for `n1` while keeping `n2` open.
        assert!(links.lost(&back, cid_back));
        for l in [info, back, slow, tail] {
            assert!(!links.open.contains_key(&l), "sibling lane {l:?} remained open after NodeLost");
        }
        assert!(links.open.contains_key(&other), "unrelated node link must stay open");
        for (name, r) in [("info", &mut r_info), ("slow", &mut r_slow), ("tail", &mut r_tail)] {
            assert!(r.try_recv().is_ok());
            assert_eq!(r.try_recv(), Err(mpsc::error::TryRecvError::Disconnected), "{name} writer was not dropped");
        }

        // Reconnect `Back` on `n1`; a delayed timeout from the pre-loss `Slow`
        // lane must NOT match `links.lost` or drop the healthy reconnected link.
        assert!(send_up::<KvCodec>(back, 1, read_feed(), &view, &mut links, &tx).is_none());
        let (_peer, _) = tokio::time::timeout(Duration::from_secs(2), up.accept()).await.expect("reconnected").unwrap();
        assert!(!links.lost(&slow, cid_slow), "delayed sibling Ev::Lost must not trigger a second NodeLost");
        assert!(links.open.contains_key(&back), "reconnected lane was dropped by delayed sibling loss");

        // When `send_up` hits a dead lane on `n1`, it must also drop all sibling
        // lanes of `n1` while keeping `n2` open.
        let (_cid_info2, _r_info2) = links.open(info, vec![1]);
        let (_cid_tail2, _r_tail2) = links.open(tail, vec![2]);
        let (_cid_back2, r_back2) = links.open(back, vec![3]);
        drop(r_back2);
        let lost = send_up::<KvCodec>(back, 2, read_feed(), &view, &mut links, &tx);
        assert!(matches!(lost, Some(In::NodeLost { node }) if node == n1));
        for l in [info, back, tail] {
            assert!(!links.open.contains_key(&l), "send_up NodeLost left sibling lane {l:?} open");
        }
        assert!(links.open.contains_key(&other), "unrelated node link must stay open after send_up NodeLost");
    }

    /// End-to-end check on `run`: when one upstream lane (`Back`) disconnects,
    /// the relay must promptly close its sibling (`Info`) TCP socket to that
    /// same engine rather than leaving it open until keepalive timeout.
    #[tokio::test]
    async fn shell_closes_sibling_upstream_sockets_when_one_lane_disconnects() {
        use plinth_core::feed::{FeedChunk, FeedInfo, FeedRecords};
        use plinth_directory::keys::GroupMembers;
        use plinth_kvtest::{KvReply, KvRequest};

        let g = GroupId(4);
        let up = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut view = ClusterView::default();
        view.groups.insert(g, GroupMembers { voters: vec![NodeId(1)], learners: vec![], restored: None });
        view.clients.insert(NodeId(1), up.local_addr().unwrap().to_string());

        let (drop_back_tx, drop_back_rx) = oneshot::channel::<()>();
        let (info_closed_tx, info_closed_rx) = oneshot::channel::<()>();
        let drop_back_rx = Arc::new(Mutex::new(Some(drop_back_rx)));
        let info_closed_tx = Arc::new(Mutex::new(Some(info_closed_tx)));

        let leader_task = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = up.accept().await else { return };
                let drop_back_rx = drop_back_rx.clone();
                let info_closed_tx = info_closed_tx.clone();
                tokio::spawn(async move {
                    let mut frames = FrameReader::new(plinth_core::limits::CLIENT_FRAME_MAX);
                    let Some(first) = read_frame(&mut sock, &mut frames).await else { return };
                    let ClientFrame::Request { id, request: KvRequest::Core(req) } = first else { return };
                    match req {
                        CoreRequest::FeedInfo { groups } => {
                            let reply = KvReply::FeedInfo {
                                infos: groups.iter().map(|g| FeedInfo { group: *g, term: 1, ..FeedInfo::default() }).collect(),
                                not_leader: vec![],
                            };
                            if sock.write_all(&framed::<KvCodec>(&ClientFrame::Reply { id, reply })).await.is_err() {
                                return;
                            }
                            // Keep this sibling Info socket open and notify when the relay closes it.
                            while read_frame(&mut sock, &mut frames).await.is_some() {}
                            if let Some(tx) = info_closed_tx.lock().await.take() {
                                let _ = tx.send(());
                            }
                        }
                        CoreRequest::ReadFeed { from, .. } => {
                            let reply = KvReply::Feed {
                                chunks: from
                                    .iter()
                                    .map(|f| FeedChunk { group: f.pos.group, records: FeedRecords::new(), next: f.pos, at_end: true })
                                    .collect(),
                                not_leader: vec![],
                                rewound: vec![],
                            };
                            if sock.write_all(&framed::<KvCodec>(&ClientFrame::Reply { id, reply })).await.is_err() {
                                return;
                            }
                            // Wait for the test to trigger a single-lane disconnect on Back.
                            if let Some(rx) = drop_back_rx.lock().await.take() {
                                let _ = rx.await;
                            }
                        }
                        _ => {}
                    }
                });
            }
        });

        let listen = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().to_string();
        let dir = std::env::temp_dir().join(format!("feedrelay-sibling-{}", std::process::id()));
        let cfg = ShellConfig { listen: listen.clone(), dc: DcId(1), relay: Config::default(), cache_dir: dir.clone(), files_max: 4 };
        let (_view_tx, view_rx) = watch::channel(Arc::new(view));
        let relay = tokio::spawn(run::<KvCodec, _>(cfg, view_rx, Arc::new(MemStore::new(DcId(1)))));

        let mut consumer = loop {
            match TcpStream::connect(&listen).await {
                Ok(c) => break c,
                Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        };
        let mut frames = FrameReader::new(plinth_core::limits::CLIENT_FRAME_MAX);
        consumer.write_all(&framed::<KvCodec>(&ClientFrame::Request { id: 1, request: read_feed() })).await.unwrap();
        let answer = tokio::time::timeout(Duration::from_secs(5), read_frame(&mut consumer, &mut frames))
            .await
            .expect("feed answer");
        assert!(is_feed_answer(&answer, 1), "{answer:?}");

        // Close ONLY the Back socket; the relay must promptly close the sibling Info socket.
        drop_back_tx.send(()).unwrap();
        let closed = tokio::time::timeout(Duration::from_secs(2), info_closed_rx).await;
        relay.abort();
        leader_task.abort();
        let _ = std::fs::remove_dir_all(&dir);
        assert!(closed.is_ok(), "relay left sibling Info socket open after Back lane disconnected");
    }

    /// Run the futures at once on this task, results in order.
    async fn futures_join<F: std::future::Future>(fs: impl Iterator<Item = F>) -> Vec<F::Output> {
        let mut set = Vec::new();
        for f in fs {
            set.push(Box::pin(f));
        }
        let mut out: Vec<Option<F::Output>> = set.iter().map(|_| None).collect();
        std::future::poll_fn(|cx| {
            for (f, o) in set.iter_mut().zip(out.iter_mut()).filter(|(_, o)| o.is_none()) {
                if let std::task::Poll::Ready(v) = f.as_mut().poll(cx) {
                    *o = Some(v);
                }
            }
            if out.iter().all(Option::is_some) { std::task::Poll::Ready(()) } else { std::task::Poll::Pending }
        })
        .await;
        out.into_iter().map(|o| o.expect("done")).collect()
    }
}
