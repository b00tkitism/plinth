//! The relay's process: a tokio shell around `Relay`.
//!
//! - **Consumers** connect to `listen` and speak the engine's client
//!   framing (`ClientFrame`). A `ReadFeed` goes to the relay; any other
//!   request is answered "retry later" (the relay serves only the feed).
//! - **Leaders** are reached at their engines' client addresses from the
//!   cluster view, on three connections per engine: the tail lane, the
//!   back lane and info asks. A connection that fails is `NodeLost`.
//! - **S3**: a segment is downloaded whole into `cache_dir` once, and its
//!   windows are read from that file; at most `files_max` are kept (the
//!   oldest go). Closed segments never change, so a kept file stays good.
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
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch, Mutex};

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

type Frame<C> = ClientFrame<<C as FeedCodec>::Request, <C as FeedCodec>::Reply, <C as FeedCodec>::Push>;
type Writer = mpsc::UnboundedSender<Vec<u8>>;

/// An upstream connection: the node, and the lane (`None`: info asks).
type Link = (NodeId, Option<Lane>);

enum Ev<C: FeedCodec> {
    Conn(u64, Writer),
    Frame(u64, Frame<C>),
    Closed(u64),
    Reply(Link, u64, C::Reply),
    Lost(Link),
    Done(In),
}

/// Run the relay until its event channel closes or the view ends.
pub async fn run<C: FeedCodec, S: ObjectStore>(cfg: ShellConfig, mut view: watch::Receiver<Arc<ClusterView>>, store: Arc<S>) -> Result<(), String> {
    let listener = TcpListener::bind(&cfg.listen).await.map_err(|e| format!("listen {}: {e}", cfg.listen))?;
    std::fs::create_dir_all(&cfg.cache_dir).map_err(|e| format!("{}: {e}", cfg.cache_dir.display()))?;
    let (tx, mut rx) = mpsc::unbounded_channel::<Ev<C>>();
    tokio::spawn(accept::<C>(listener, tx.clone()));
    let start = Instant::now();
    let mut relay = Relay::new(cfg.relay.clone());
    let mut consumers: HashMap<u64, Writer> = HashMap::new();
    let mut links: HashMap<Link, Writer> = HashMap::new();
    let files = Arc::new(Mutex::new(VecDeque::<PathBuf>::new()));
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    let mut out = Vec::new();
    let mut clients: Arc<ClusterView> = view.borrow().clone();
    relay.handle(In::Groups(groups_of(&clients)), 0, &mut out);
    loop {
        let input = tokio::select! {
            ev = rx.recv() => match ev {
                None => return Ok(()),
                Some(Ev::Conn(c, w)) => { consumers.insert(c, w); continue; }
                Some(Ev::Closed(c)) => { consumers.remove(&c); In::Closed { conn: c } }
                Some(Ev::Frame(c, f)) => match consumer_ask::<C>(c, f, &consumers) { Some(i) => i, None => continue },
                Some(Ev::Reply(link, id, reply)) => match link.1 {
                    None => In::Info { ask: id, result: C::info_answer(reply) },
                    Some(_) => In::Read { ask: id, result: C::feed_answer(reply) },
                },
                Some(Ev::Lost(link)) => { links.remove(&link); In::NodeLost { node: link.0 } }
                Some(Ev::Done(i)) => i,
            },
            changed = view.changed() => {
                if changed.is_err() { return Ok(()); }
                clients = view.borrow_and_update().clone();
                In::Groups(groups_of(&clients))
            }
            _ = tick.tick() => In::Tick,
        };
        relay.handle(input, start.elapsed().as_millis() as u64, &mut out);
        for o in out.drain(..) {
            match o {
                Out::Answer { conn, id, answer } => {
                    let reply = match answer {
                        Answer::Feed(a) => C::feed_reply(a),
                        Answer::Retry => C::retry_reply(),
                    };
                    if let Some(w) = consumers.get(&conn) {
                        let _ = w.send(framed::<C>(&ClientFrame::Reply { id, reply }));
                    }
                }
                Out::Read { ask, node, lane, from, wait_ms } => {
                    let req = C::Request::from(CoreRequest::ReadFeed { from, wait_ms, max_bytes: crate::relay::REPLY_MAX as u32 });
                    send_up::<C>((node, Some(lane)), ask, req, &clients, &mut links, &tx);
                }
                Out::Info { ask, node, groups } => {
                    send_up::<C>((node, None), ask, C::Request::from(CoreRequest::FeedInfo { groups }), &clients, &mut links, &tx);
                }
                Out::Fetch { req, owner, seg, offset, len } => {
                    let (store, tx, files, max) = (store.clone(), tx.clone(), files.clone(), cfg.files_max);
                    let key = object_key(cfg.dc, owner, Kind::Warm, seg);
                    let path = cfg.cache_dir.join(format!("{}-{:020}.seg", owner.0, seg.0));
                    tokio::spawn(async move {
                        let result = fetch(store.as_ref(), &key, path, (offset, len), &files, max).await;
                        let _ = tx.send(Ev::Done(In::Fetched { req, result }));
                    });
                }
                Out::List { req, owner, after, inclusive, below } => {
                    let (store, tx, dc) = (store.clone(), tx.clone(), cfg.dc);
                    tokio::spawn(async move {
                        let result = list(store.as_ref(), dc, owner, (after, inclusive), below).await;
                        let _ = tx.send(Ev::Done(In::Listed { req, result }));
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

/// A consumer's frame: its `ReadFeed`, or "retry later" to anything else.
fn consumer_ask<C: FeedCodec>(conn: u64, f: Frame<C>, consumers: &HashMap<u64, Writer>) -> Option<In> {
    let ClientFrame::Request { id, request } = f else { return None };
    if let Some(CoreRequestRef::ReadFeed { from, wait_ms, max_bytes }) = request.core() {
        return Some(In::Ask { conn, id, from: from.to_vec(), wait_ms, max_bytes });
    }
    if let Some(w) = consumers.get(&conn) {
        let _ = w.send(framed::<C>(&ClientFrame::Reply { id, reply: C::retry_reply() }));
    }
    None
}

async fn accept<C: FeedCodec>(listener: TcpListener, tx: mpsc::UnboundedSender<Ev<C>>) {
    let mut next = 0u64;
    while let Ok((sock, _)) = listener.accept().await {
        next += 1;
        let conn = next;
        let (w, r) = mpsc::unbounded_channel();
        if tx.send(Ev::Conn(conn, w)).is_err() {
            return;
        }
        let tx = tx.clone();
        tokio::spawn(async move {
            pipe::<C>(sock, r, |f| tx.send(Ev::Frame(conn, f)).is_ok()).await;
            let _ = tx.send(Ev::Closed(conn));
        });
    }
}

/// Write what comes on `out` to `sock`, and hand each frame read to
/// `got`, until either side ends.
async fn pipe<C: FeedCodec>(sock: TcpStream, mut out: mpsc::UnboundedReceiver<Vec<u8>>, mut got: impl FnMut(Frame<C>) -> bool) {
    let (mut rd, mut wr) = sock.into_split();
    let writer = tokio::spawn(async move {
        while let Some(bytes) = out.recv().await {
            if wr.write_all(&bytes).await.is_err() {
                return;
            }
        }
    });
    let mut frames = FrameReader::new(plinth_core::limits::CLIENT_FRAME_MAX);
    let mut buf = vec![0u8; 64 << 10];
    'read: loop {
        let n = match rd.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        frames.push(&buf[..n]);
        loop {
            match frames.next_payload() {
                Ok(Some(p)) => match from_bytes::<Frame<C>>(p) {
                    Ok(f) => {
                        if !got(f) {
                            break 'read;
                        }
                    }
                    Err(_) => break 'read,
                },
                Ok(None) => break,
                Err(_) => break 'read,
            }
        }
    }
    writer.abort();
}

/// Send a request on an upstream link, connecting it first if needed.
fn send_up<C: FeedCodec>(link: Link, id: u64, request: C::Request, view: &ClusterView, links: &mut HashMap<Link, Writer>, tx: &mpsc::UnboundedSender<Ev<C>>) {
    let bytes = framed::<C>(&ClientFrame::Request { id, request });
    if let Some(w) = links.get(&link) {
        if w.send(bytes.clone()).is_ok() {
            return;
        }
    }
    let Some(addr) = view.clients.get(&link.0).cloned() else {
        let _ = tx.send(Ev::Lost(link));
        return;
    };
    let (w, r) = mpsc::unbounded_channel();
    let _ = w.send(bytes);
    links.insert(link, w);
    let tx = tx.clone();
    tokio::spawn(async move {
        if let Ok(sock) = TcpStream::connect(&addr).await {
            pipe::<C>(sock, r, |f| match f {
                ClientFrame::Reply { id, reply } => tx.send(Ev::Reply(link, id, reply)).is_ok(),
                _ => true,
            })
            .await;
        }
        let _ = tx.send(Ev::Lost(link));
    });
}

/// `len` bytes at `offset` of a segment (fewer at its end), from its copy
/// at `path`, downloaded first if not kept; `None` if S3 has no such
/// object.
async fn fetch<S: ObjectStore>(store: &S, key: &str, path: PathBuf, (offset, len): (u64, u32), files: &Mutex<VecDeque<PathBuf>>, max: usize) -> Result<Option<Vec<u8>>, String> {
    if tokio::fs::metadata(&path).await.is_err() {
        let tmp = path.with_extension("part");
        let Some(got) = store.get_to_file(key, &tmp).await.map_err(|e| format!("{key}: {e}"))? else { return Ok(None) };
        if got.meta_crc.is_some_and(|c| c != got.crc) {
            let _ = tokio::fs::remove_file(&tmp).await;
            return Err(format!("{key}: checksum mismatch"));
        }
        tokio::fs::rename(&tmp, &path).await.map_err(|e| format!("{}: {e}", path.display()))?;
        let mut kept = files.lock().await;
        kept.push_back(path.clone());
        while kept.len() > max {
            if let Some(old) = kept.pop_front() {
                let _ = tokio::fs::remove_file(old).await;
            }
        }
    }
    let mut f = tokio::fs::File::open(&path).await.map_err(|e| format!("{}: {e}", path.display()))?;
    let size = f.metadata().await.map_err(|e| e.to_string())?.len();
    let from = offset.min(size);
    let mut out = vec![0u8; u64::from(len).min(size - from) as usize];
    f.seek(std::io::SeekFrom::Start(from)).await.map_err(|e| e.to_string())?;
    f.read_exact(&mut out).await.map_err(|e| e.to_string())?;
    Ok(Some(out))
}

/// The first warm segment of `owner` in S3 after `after` (or at it, with
/// `inclusive`), below `below`.
async fn list<S: ObjectStore>(store: &S, dc: DcId, owner: GroupId, (after, inclusive): (LogIndex, bool), below: LogIndex) -> Result<Option<LogIndex>, String> {
    let prefix = object_prefix(dc, owner, Kind::Warm);
    let start = match (inclusive, after.0.checked_sub(1)) {
        (true, Some(before)) => Some(object_key(dc, owner, Kind::Warm, LogIndex(before))),
        (true, None) => None,
        (false, _) => Some(object_key(dc, owner, Kind::Warm, after)),
    };
    let keys = store.list(&prefix, start.as_deref(), 1).await.map_err(|e| format!("listing {prefix}: {e}"))?;
    Ok(keys.first().and_then(|k| parse_object_key(&prefix, k)).filter(|s| *s < below))
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_helper::store::MemStore;

    #[tokio::test]
    async fn segments_are_listed_below_the_bound_and_read_in_windows_from_a_kept_copy() {
        let s = MemStore::new(DcId(1));
        let g = GroupId(4);
        for i in [3u64, 9, 20] {
            s.insert(&object_key(DcId(1), g, Kind::Warm, LogIndex(i)), (0..100u8).collect());
        }
        let l = |after, inclusive, below| list(&s, DcId(1), g, (LogIndex(after), inclusive), LogIndex(below));
        assert_eq!(l(0, false, 100).await, Ok(Some(LogIndex(3))));
        assert_eq!(l(3, false, 100).await, Ok(Some(LogIndex(9))));
        assert_eq!(l(9, true, 100).await, Ok(Some(LogIndex(9))), "at it");
        assert_eq!(l(0, true, 100).await, Ok(Some(LogIndex(3))));
        assert_eq!(l(9, false, 20).await, Ok(None), "below is exclusive");
        let dir = std::env::temp_dir().join(format!("feedrelay-shell-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let files = Mutex::new(VecDeque::new());
        let key = |i| object_key(DcId(1), g, Kind::Warm, LogIndex(i));
        let at = |i: u64| dir.join(format!("{i}.seg"));
        assert_eq!(fetch(&s, &key(3), at(3), (10, 5), &files, 1).await, Ok(Some(vec![10, 11, 12, 13, 14])));
        assert_eq!(fetch(&s, &key(3), at(3), (98, 5), &files, 1).await, Ok(Some(vec![98, 99])), "fewer at the end");
        assert_eq!(fetch(&s, &key(3), at(3), (200, 5), &files, 1).await, Ok(Some(vec![])));
        assert_eq!(fetch(&s, &key(7), at(7), (0, 5), &files, 1).await, Ok(None), "no such object");
        assert_eq!(fetch(&s, &key(9), at(9), (0, 1), &files, 1).await, Ok(Some(vec![0])));
        assert!(!at(3).exists() && at(9).exists(), "the oldest copy goes past files_max");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
