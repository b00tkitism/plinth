//! The view against servers of a fake etcd, which can fall silent, lose
//! their majority, forget old changes or go back in time.

use super::*;
use bytes::Bytes;
use std::sync::Mutex;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

const CHECK: Duration = Duration::from_millis(100);

/// What the servers of one fake etcd share.
#[derive(Default)]
struct Store {
    revision: i64,
    /// Every change: (its revision, key, value or deleted).
    log: Vec<(i64, String, Option<String>)>,
    /// Changes up to this revision are gone from the log.
    compacted: i64,
    /// Reads of all keys answered.
    full_reads: usize,
}

impl Store {
    fn now(&self) -> BTreeMap<String, (i64, String)> {
        let mut out = BTreeMap::new();
        for (rev, key, value) in &self.log {
            match value {
                Some(v) => out.insert(key.clone(), (*rev, v.clone())),
                None => out.remove(key),
            };
        }
        out
    }
}

#[derive(Clone, Copy, Default, PartialEq)]
enum Mood {
    #[default]
    Well,
    /// Connected, and answers nothing.
    Silent,
    /// Cut off from the others: it keeps its watches open, hears of no
    /// change and cannot answer a read.
    Alone,
}

#[derive(Clone, Default)]
struct Server {
    store: Arc<Mutex<Store>>,
    mood: Arc<Mutex<Mood>>,
    changed: Arc<Notify>,
    addr: String,
}

/// Two servers of one etcd.
async fn etcd() -> [Server; 2] {
    let store = Arc::new(Mutex::new(Store { revision: 1, ..Store::default() }));
    let changed = Arc::new(Notify::new());
    let mut out = [Server::default(), Server::default()];
    for s in &mut out {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        *s = Server { store: store.clone(), changed: changed.clone(), addr: listener.local_addr().expect("addr").to_string(), ..Server::default() };
        let s = s.clone();
        tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                tokio::spawn(s.clone().connection(tcp));
            }
        });
    }
    out
}

impl Server {
    fn set(&self, mood: Mood) {
        *self.mood.lock().expect("lock") = mood;
    }

    fn mood(&self) -> Mood {
        *self.mood.lock().expect("lock")
    }

    fn write(&self, key: &str, value: Option<&str>) {
        let mut s = self.store.lock().expect("lock");
        s.revision += 1;
        let rev = s.revision;
        s.log.push((rev, format!("/plinth/{key}"), value.map(str::to_string)));
        drop(s);
        self.changed.notify_waiters();
    }

    fn full_reads(&self) -> usize {
        self.store.lock().expect("lock").full_reads
    }

    async fn connection(self, tcp: TcpStream) {
        let Ok(mut h2) = h2::server::handshake(tcp).await else { return };
        while let Some(Ok((request, respond))) = h2.accept().await {
            tokio::spawn(self.clone().call(request, respond));
        }
    }

    async fn call(self, request: http::Request<h2::RecvStream>, mut respond: h2::server::SendResponse<Bytes>) {
        let watch = request.uri().path().ends_with("/Watch");
        let mut body = request.into_body();
        let asked = body.data().await.and_then(Result::ok).unwrap_or_default().slice(5..);
        let head = http::Response::builder().header("content-type", "application/grpc").body(()).expect("head");
        if watch {
            if self.mood() == Mood::Silent {
                return std::future::pending().await;
            }
            let mut send = respond.send_response(head, false).expect("head sent");
            let from = number(field(&asked, 1).unwrap_or_default(), 3) as i64;
            return self.watch(from, &mut send).await;
        }
        if self.mood() != Mood::Well {
            return std::future::pending().await;
        }
        let mut send = respond.send_response(head, false).expect("head sent");
        let mut answer = Vec::new();
        {
            let mut s = self.store.lock().expect("lock");
            put_bytes(&mut answer, 1, &header(s.revision));
            if number(&asked, 9) == 0 {
                s.full_reads += 1;
                for (key, (rev, value)) in s.now() {
                    put_bytes(&mut answer, 2, &key_value(&key, rev, Some(&value)));
                }
            }
        }
        let _ = send.send_data(framed(&answer), false);
        let mut end = http::HeaderMap::new();
        end.insert("grpc-status", http::HeaderValue::from_static("0"));
        let _ = send.send_trailers(end);
    }

    /// One watch: the changes from revision `next` on.
    async fn watch(self, mut next: i64, send: &mut h2::SendStream<Bytes>) {
        let compacted = self.store.lock().expect("lock").compacted;
        let mut created = Vec::new();
        put_number(&mut created, 3, 1);
        let _ = send.send_data(framed(&created), false);
        if next <= compacted {
            let mut cancelled = Vec::new();
            put_number(&mut cancelled, 4, 1);
            put_number(&mut cancelled, 5, compacted as u64);
            let _ = send.send_data(framed(&cancelled), false);
        }
        loop {
            let changed = self.changed.notified();
            let mut events = Vec::new();
            if self.mood() == Mood::Well {
                let s = self.store.lock().expect("lock");
                for (rev, key, value) in s.log.iter().filter(|(rev, ..)| *rev >= next) {
                    let mut event = Vec::new();
                    put_number(&mut event, 1, u64::from(value.is_none()));
                    put_bytes(&mut event, 2, &key_value(key, *rev, value.as_deref()));
                    put_bytes(&mut events, 11, &event);
                }
                next = s.revision + 1;
            }
            if !events.is_empty() && send.send_data(framed(&events), false).is_err() {
                return;
            }
            changed.await;
        }
    }
}

// ----- etcd's messages, by hand -------------------------------------------

fn varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn put_number(out: &mut Vec<u8>, field: u64, v: u64) {
    varint(out, field << 3);
    varint(out, v);
}

fn put_bytes(out: &mut Vec<u8>, field: u64, v: &[u8]) {
    varint(out, field << 3 | 2);
    varint(out, v.len() as u64);
    out.extend_from_slice(v);
}

fn header(revision: i64) -> Vec<u8> {
    let mut out = Vec::new();
    put_number(&mut out, 3, revision as u64);
    out
}

fn key_value(key: &str, rev: i64, value: Option<&str>) -> Vec<u8> {
    let mut out = Vec::new();
    put_bytes(&mut out, 1, key.as_bytes());
    put_number(&mut out, 3, rev as u64);
    if let Some(v) = value {
        put_number(&mut out, 4, 1);
        put_bytes(&mut out, 5, v.as_bytes());
    }
    out
}

fn framed(message: &[u8]) -> Bytes {
    let mut out = vec![0];
    out.extend_from_slice(&(message.len() as u32).to_be_bytes());
    out.extend_from_slice(message);
    out.into()
}

/// The fields of `message`: (number, its value if a number, its bytes).
fn fields(mut message: &[u8]) -> Vec<(u64, u64, &[u8])> {
    fn take(m: &mut &[u8]) -> u64 {
        let (mut v, mut shift) = (0, 0);
        while let Some((b, rest)) = m.split_first() {
            *m = rest;
            v |= u64::from(b & 0x7f) << shift;
            shift += 7;
            if b & 0x80 == 0 {
                break;
            }
        }
        v
    }
    let mut out = Vec::new();
    while !message.is_empty() {
        let tag = take(&mut message);
        let v = take(&mut message);
        let bytes = if tag & 7 == 2 { message.split_off(..v as usize).expect("whole") } else { &[] };
        out.push((tag >> 3, v, bytes));
    }
    out
}

fn field(message: &[u8], want: u64) -> Option<&[u8]> {
    fields(message).into_iter().find(|(n, ..)| *n == want).map(|(_, _, b)| b)
}

fn number(message: &[u8], want: u64) -> u64 {
    fields(message).into_iter().find(|(n, ..)| *n == want).map_or(0, |(_, v, _)| v)
}

// ----- tests --------------------------------------------------------------

/// A view of `servers` that starts at the first.
fn view_of(servers: &[Server]) -> watch::Receiver<Arc<ClusterView>> {
    let (tx, rx) = watch::channel(Arc::new(ClusterView::default()));
    let endpoints: Vec<String> = servers.iter().map(|s| s.addr.clone()).collect();
    tokio::spawn(async move { keep(&endpoints, 0, &EtcdKeys::default(), Duration::from_millis(20), CHECK, &tx).await });
    rx
}

/// Wait until engine `n`'s address in the view is `want`.
async fn address(view: &mut watch::Receiver<Arc<ClusterView>>, n: u64, want: Option<&str>) {
    let is = |v: &Arc<ClusterView>| v.clients.get(&NodeId(n)).map(String::as_str) == want;
    let seen = tokio::time::timeout(Duration::from_secs(10), view.wait_for(is)).await.is_ok();
    assert!(seen, "engine {n} never became {want:?}: {:?}", view.borrow().clients);
}

#[tokio::test]
async fn a_view_reads_what_is_there_and_follows_every_change() {
    let [a, _] = etcd().await;
    a.write("clients/1", Some("one"));
    let mut view = view_of(std::slice::from_ref(&a));
    address(&mut view, 1, Some("one")).await;
    a.write("clients/2", Some("two"));
    address(&mut view, 2, Some("two")).await;
    a.write("clients/1", None);
    address(&mut view, 1, None).await;
    // Quiet for many checks: the same watch goes on.
    tokio::time::sleep(CHECK * 5).await;
    a.write("clients/3", Some("three"));
    address(&mut view, 3, Some("three")).await;
    assert_eq!(a.full_reads(), 1);
}

/// The server the view watched lost its power: nothing told the watch, and
/// the view stayed as it was for ever.
#[tokio::test]
async fn a_server_that_falls_silent_is_left_for_the_next() {
    for mood in [Mood::Silent, Mood::Alone] {
        let [a, b] = etcd().await;
        a.write("clients/1", Some("old"));
        let mut view = view_of(&[a.clone(), b.clone()]);
        address(&mut view, 1, Some("old")).await;
        a.set(mood);
        b.write("clients/1", Some("new"));
        b.write("clients/2", Some("two"));
        address(&mut view, 1, Some("new")).await;
        address(&mut view, 2, Some("two")).await;
        // It went on where it was: nothing was read again.
        assert_eq!(b.full_reads(), 1);
    }
}

#[tokio::test]
async fn a_view_that_missed_forgotten_changes_reads_everything_again() {
    let [a, b] = etcd().await;
    a.write("clients/1", Some("old"));
    a.write("clients/2", Some("two"));
    let mut view = view_of(&[a.clone(), b.clone()]);
    address(&mut view, 2, Some("two")).await;
    a.set(Mood::Silent);
    b.write("clients/2", None);
    b.write("clients/1", Some("new"));
    {
        let mut s = b.store.lock().expect("lock");
        s.compacted = s.revision;
    }
    address(&mut view, 1, Some("new")).await;
    address(&mut view, 2, None).await;
    assert_eq!(b.full_reads(), 2);
}

#[tokio::test]
async fn a_store_put_back_from_a_backup_is_read_again() {
    let [a, _] = etcd().await;
    for i in 0..5 {
        a.write("clients/1", Some(&format!("new {i}")));
    }
    let mut view = view_of(std::slice::from_ref(&a));
    address(&mut view, 1, Some("new 4")).await;
    {
        let mut s = a.store.lock().expect("lock");
        s.log.truncate(1);
        s.revision = 2;
    }
    address(&mut view, 1, Some("new 0")).await;
}

#[tokio::test]
async fn a_view_nobody_reads_ends() {
    let [a, _] = etcd().await;
    let (tx, rx) = watch::channel(Arc::new(ClusterView::default()));
    let task = tokio::spawn(async move { keep(&[a.addr], 0, &EtcdKeys::default(), Duration::from_millis(20), CHECK, &tx).await });
    drop(rx);
    assert!(tokio::time::timeout(Duration::from_secs(10), task).await.is_ok());
}

/// Every call of `connect_etcd`'s client ends, also at a server that
/// takes it and says nothing.
#[tokio::test(start_paused = true)]
async fn a_call_to_a_silent_server_ends() {
    let [a, _] = etcd().await;
    a.set(Mood::Silent);
    let mut client = connect_etcd(&[a.addr]).await.expect("no call yet");
    let call = tokio::time::timeout(Duration::from_secs(60), client.get("k", None)).await;
    assert!(call.is_ok_and(|r| r.is_err()));
}
