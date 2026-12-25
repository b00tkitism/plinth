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
    cluster_id: u64,
    revision: i64,
    /// Every change: (its revision, key, value or deleted).
    log: Vec<(i64, String, Option<String>)>,
    /// Changes up to this revision are gone from the log.
    compacted: i64,
    /// Reads of all keys begun.
    full_reads: usize,
    /// Watches opened on this store.
    watches: usize,
    /// Bytes of the largest answer.
    largest: usize,
    /// Written once the next page that is not the last is answered.
    between: Vec<(String, Option<String>)>,
    /// The changes up to then are forgotten with it.
    forget: bool,
    /// Cluster id switched to once the next non-last page is answered.
    switch_cluster: Option<u64>,
}

impl Store {
    /// The keys as of revision `at`.
    fn as_of(&self, at: i64) -> BTreeMap<String, (i64, String)> {
        let mut out = BTreeMap::new();
        for (rev, key, value) in self.log.iter().take_while(|(rev, ..)| *rev <= at) {
            match value {
                Some(v) => out.insert(key.clone(), (*rev, v.clone())),
                None => out.remove(key),
            };
        }
        out
    }

    fn write(&mut self, key: &str, value: Option<&str>) {
        self.revision += 1;
        self.log.push((self.revision, format!("/plinth/{key}"), value.map(str::to_string)));
    }

    /// The answer to a read: the keys from `key` to before `range_end`, at most
    /// `limit` of them, as of a revision. `None` if that is compacted.
    fn range(&mut self, asked: &[u8]) -> Option<Vec<u8>> {
        let mut answer = Vec::new();
        put_bytes(&mut answer, 1, &header(self.cluster_id, self.revision));
        if number(asked, 9) != 0 {
            return Some(answer);
        }
        let (at, limit) = (number(asked, 4) as i64, number(asked, 3) as usize);
        if at != 0 && at < self.compacted {
            return None;
        }
        let bound = |n| String::from_utf8(field(asked, n).unwrap_or_default().to_vec()).expect("a key");
        let (from, to) = (bound(1), bound(2));
        self.full_reads += usize::from(at == 0 && from == "/plinth/");
        let mut found = self.as_of(if at == 0 { self.revision } else { at }).split_off(&from);
        found.split_off(&to);
        let more = limit != 0 && found.len() > limit;
        for (key, (rev, value)) in found.iter().take(if more { limit } else { found.len() }) {
            put_bytes(&mut answer, 2, &key_value(key, *rev, Some(value)));
        }
        put_number(&mut answer, 3, u64::from(more));
        self.largest = self.largest.max(answer.len());
        if more {
            for (key, value) in std::mem::take(&mut self.between) {
                self.write(&key, value.as_deref());
            }
            if std::mem::take(&mut self.forget) {
                self.compacted = self.revision;
            }
            if let Some(id) = self.switch_cluster.take() {
                self.cluster_id = id;
            }
        }
        Some(answer)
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
    /// Drops open watches and refuses new calls at once.
    Closed,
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
    let store = Arc::new(Mutex::new(Store { cluster_id: 1, revision: 1, ..Store::default() }));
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

/// One server with its own store and `cluster_id`.
async fn server(cluster_id: u64) -> Server {
    let store = Arc::new(Mutex::new(Store { cluster_id, revision: 1, ..Store::default() }));
    let changed = Arc::new(Notify::new());
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let s = Server { store, changed, addr: listener.local_addr().expect("addr").to_string(), ..Server::default() };
    let served = s.clone();
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            tokio::spawn(served.clone().connection(tcp));
        }
    });
    s
}

impl Server {
    fn set(&self, mood: Mood) {
        *self.mood.lock().expect("lock") = mood;
        self.changed.notify_waiters();
    }

    fn mood(&self) -> Mood {
        *self.mood.lock().expect("lock")
    }

    fn write(&self, key: &str, value: Option<&str>) {
        self.store.lock().expect("lock").write(key, value);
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
            if self.mood() == Mood::Closed {
                return;
            }
            let mut send = respond.send_response(head, false).expect("head sent");
            let from = number(field(&asked, 1).unwrap_or_default(), 3) as i64;
            return self.watch(from, &mut send).await;
        }
        if self.mood() == Mood::Closed {
            return;
        }
        if self.mood() != Mood::Well {
            return std::future::pending().await;
        }
        let mut send = respond.send_response(head, false).expect("head sent");
        let answer = self.store.lock().expect("lock").range(&asked);
        let status = if answer.is_some() { "0" } else { "11" };
        if let Some(answer) = answer {
            let _ = send.send_data(framed(&answer), false);
        }
        let mut end = http::HeaderMap::new();
        end.insert("grpc-status", http::HeaderValue::from_static(status));
        let _ = send.send_trailers(end);
    }

    /// One watch: the changes from revision `next` on.
    async fn watch(self, mut next: i64, send: &mut h2::SendStream<Bytes>) {
        let (cluster_id, revision, compacted) = {
            let mut s = self.store.lock().expect("lock");
            s.watches += 1;
            (s.cluster_id, s.revision, s.compacted)
        };
        let mut created = Vec::new();
        put_bytes(&mut created, 1, &header(cluster_id, revision));
        put_number(&mut created, 3, 1);
        let _ = send.send_data(framed(&created), false);
        if next <= compacted {
            let mut cancelled = Vec::new();
            put_bytes(&mut cancelled, 1, &header(cluster_id, revision));
            put_number(&mut cancelled, 4, 1);
            put_number(&mut cancelled, 5, compacted as u64);
            let _ = send.send_data(framed(&cancelled), false);
        }
        loop {
            let mut changed = Box::pin(self.changed.notified());
            changed.as_mut().enable();
            if self.mood() == Mood::Closed {
                return;
            }
            let mut events = Vec::new();
            if self.mood() == Mood::Well {
                let s = self.store.lock().expect("lock");
                for (rev, key, value) in s.log.iter().filter(|(rev, ..)| *rev >= next) {
                    let mut event = Vec::new();
                    put_number(&mut event, 1, u64::from(value.is_none()));
                    put_bytes(&mut event, 2, &key_value(key, *rev, value.as_deref()));
                    put_bytes(&mut events, 11, &event);
                }
                if !events.is_empty() {
                    put_bytes(&mut events, 1, &header(s.cluster_id, s.revision));
                }
                next = next.max(s.revision + 1);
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

fn header(cluster_id: u64, revision: i64) -> Vec<u8> {
    let mut out = Vec::new();
    put_number(&mut out, 1, cluster_id);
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

/// Wait until at least one watch has been opened on `server`.
async fn watched(server: &Server) {
    let seen = tokio::time::timeout(Duration::from_secs(5), async {
        while server.store.lock().expect("lock").watches == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .is_ok();
    assert!(seen, "view never opened a watch");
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

/// `n` records that no view needs.
fn many(server: &Server, n: usize) {
    let mut s = server.store.lock().expect("lock");
    for i in 0..n {
        s.write(&format!("left/u{i:05}"), Some("to=2;epoch=9"));
    }
}

/// A large DC's records do not fit the 4 MiB that the client takes at once.
#[tokio::test]
async fn a_view_of_a_large_dc_is_read_in_pages() {
    let [a, _] = etcd().await;
    a.write("clients/1", Some("one"));
    many(&a, 80_000);
    a.write("peers/1", Some("last"));
    let mut view = view_of(std::slice::from_ref(&a));
    address(&mut view, 1, Some("one")).await;
    assert_eq!(view.borrow().peers.get(&NodeId(1)).map(String::as_str), Some("last"));
    assert_eq!(a.full_reads(), 1);
    assert!(a.store.lock().expect("lock").largest < 1 << 20);
}

/// What changes between two pages is not half there: the watch brings it. If
/// etcd forgot the first page's revision by then, all is read again.
#[tokio::test]
async fn the_pages_of_a_view_are_of_one_moment() {
    for forget in [false, true] {
        let [a, _] = etcd().await;
        a.write("clients/1", Some("old"));
        many(&a, 5_000);
        a.write("peers/1", Some("old"));
        {
            let mut s = a.store.lock().expect("lock");
            s.between = ["clients/1", "peers/1"].map(|k| (k.to_string(), Some("new".to_string()))).to_vec();
            s.forget = forget;
        }
        let mut view = view_of(std::slice::from_ref(&a));
        loop {
            tokio::time::timeout(Duration::from_secs(10), view.changed()).await.expect("a view").expect("followed");
            let v = view.borrow_and_update().clone();
            let (client, peer) = (v.clients[&NodeId(1)].clone(), v.peers[&NodeId(1)].clone());
            // The watch's changes come together.
            assert_eq!(client, peer);
            assert!(!forget || client == "new");
            if client == "new" {
                break;
            }
        }
        assert_eq!(a.full_reads(), if forget { 2 } else { 1 });
    }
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

/// A restored etcd gets a new cluster id; even when post-restore writes have
/// already pushed its revision past the view's old one, the view must drop
/// pre-restore keys and read the restored store from scratch.
#[tokio::test]
async fn a_restored_cluster_whose_revision_caught_up_is_read_again() {
    let a = server(1).await;
    a.write("clients/1", Some("kept"));
    for n in 2..=5 {
        a.write(&format!("clients/{n}"), Some("phantom"));
    }
    let b = server(2).await;
    b.write("clients/1", Some("kept"));
    for n in 10..=14 {
        b.write(&format!("clients/{n}"), Some("post-restore"));
    }
    let mut view = view_of(&[a.clone(), b.clone()]);
    address(&mut view, 5, Some("phantom")).await;
    a.set(Mood::Silent);
    address(&mut view, 14, Some("post-restore")).await;
    tokio::time::sleep(CHECK * 3).await;
    let v = view.borrow().clone();
    assert_eq!(v.clients.get(&NodeId(1)).map(String::as_str), Some("kept"));
    assert_eq!(v.clients.get(&NodeId(2)), None, "phantom pre-restore key must be gone");
    assert_eq!(v.clients.get(&NodeId(10)).map(String::as_str), Some("post-restore"), "missed post-restore write");
    assert_eq!(b.full_reads(), 1);
}

/// On reconnect to a restored store whose cluster id did not change, the view
/// must check the store's revision before opening the watch so writes that
/// arrive before the periodic check do not hide the rollback.
#[tokio::test]
async fn a_reconnect_checks_revision_before_watching() {
    let a = server(1).await;
    a.write("clients/1", Some("kept"));
    for n in 2..=5 {
        a.write(&format!("clients/{n}"), Some("phantom"));
    }
    let b = server(1).await;
    b.write("clients/1", Some("kept"));
    let (tx, mut view) = watch::channel(Arc::new(ClusterView::default()));
    let endpoints = vec![a.addr.clone(), b.addr.clone()];
    tokio::spawn(async move { keep(&endpoints, 0, &EtcdKeys::default(), Duration::from_millis(20), Duration::from_secs(2), &tx).await });
    address(&mut view, 5, Some("phantom")).await;
    a.set(Mood::Closed);
    watched(&b).await;
    for n in 10..=14 {
        b.write(&format!("clients/{n}"), Some("post-restore"));
    }
    address(&mut view, 14, Some("post-restore")).await;
    let v = view.borrow().clone();
    assert_eq!(v.clients.get(&NodeId(1)).map(String::as_str), Some("kept"));
    assert_eq!(v.clients.get(&NodeId(2)), None, "phantom pre-restore key must be gone");
    assert_eq!(v.clients.get(&NodeId(10)).map(String::as_str), Some("post-restore"), "missed post-restore write");
    assert_eq!(b.full_reads(), 1);
}

/// A watch response whose header carries a different cluster id must discard
/// the cached view and trigger a full re-read instead of applying events from
/// the other cluster.
#[tokio::test]
async fn a_watch_event_from_another_cluster_resets_the_view() {
    let a = server(1).await;
    a.write("clients/1", Some("kept"));
    for n in 2..=5 {
        a.write(&format!("clients/{n}"), Some("phantom"));
    }
    let (tx, mut view) = watch::channel(Arc::new(ClusterView::default()));
    let endpoints = vec![a.addr.clone()];
    tokio::spawn(async move { keep(&endpoints, 0, &EtcdKeys::default(), Duration::from_millis(20), Duration::from_secs(2), &tx).await });
    address(&mut view, 5, Some("phantom")).await;
    watched(&a).await;
    {
        let mut s = a.store.lock().expect("lock");
        s.cluster_id = 2;
        s.log.truncate(1);
        s.revision = 2;
        for n in 10..=14 {
            s.write(&format!("clients/{n}"), Some("post-restore"));
        }
    }
    a.changed.notify_waiters();
    address(&mut view, 14, Some("post-restore")).await;
    let v = view.borrow().clone();
    assert_eq!(v.clients.get(&NodeId(1)).map(String::as_str), Some("kept"));
    assert_eq!(v.clients.get(&NodeId(2)), None, "phantom pre-restore key must be gone");
    assert_eq!(v.clients.get(&NodeId(10)).map(String::as_str), Some("post-restore"), "missed post-restore write");
    assert_eq!(a.full_reads(), 2);
}

/// A paginated read must fail if the cluster changes between pages instead of
/// stitching pages from two different stores into one snapshot.
#[tokio::test]
async fn a_paginated_read_fails_if_the_cluster_changes_between_pages() {
    let a = server(1).await;
    a.write("clients/1", Some("old"));
    many(&a, 5_000);
    a.write("peers/1", Some("old"));
    {
        let mut s = a.store.lock().expect("lock");
        s.switch_cluster = Some(2);
    }
    let client = connect_etcd(std::slice::from_ref(&a.addr)).await.expect("client");
    let res = read_prefix(&client, "/plinth/", |_, _| {}).await;
    assert!(res.is_err(), "read_prefix must fail if cluster_id changes between pages");
}
