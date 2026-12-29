//! The control connection to the engine.
//!
//! The helper connects to the engine's loopback control port and keeps
//! reconnecting. After the engine's `Hello` it sends its DC's map, group
//! members and peer addresses, then keeps them current, and forwards
//! whatever the core wants to send. Other DCs are found through discovery
//! and their front doors (docs/SCALE.md).
//!
//! A 1-voter group restored on another engine (its etcd record names the
//! new group) is dropped here before anything else is sent: the engine
//! serves nothing before its first map, so its old member never serves
//! again. Its uploads are not passed on. The watched view may be from
//! before the restore (etcd was out of reach), so the engine of a 1-voter
//! group gets its first map only after a new read of the group records
//! (`Fence::restored_now`). An engine with three voters per group never fences
//! itself: where it has a group that still has one, that read comes after its
//! fence record is gone, so nobody restores the group from then on.

use crate::coord::Coord;
use crate::core::CoreEvent;
use crate::fence::{self, Engine, Stage};
use plinth_directory::keys::EtcdKeys;
use plinth_directory::ClusterView;
use plinth_core::config::Voters;
use plinth_core::control::{Admin, DiskSpace, FromEngine, ToEngine};
use plinth_core::limits::CLIENT_FRAME_MAX;
use plinth_core::{DcId, GroupId, NodeId};
use plinth_wire::FrameReader;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};

/// The view of every DC (this one included), by DC.
pub type Views = BTreeMap<DcId, Arc<ClusterView>>;

/// Combine one watched view per DC into one watched map of views.
pub fn merge_views(views: Vec<(DcId, watch::Receiver<Arc<ClusterView>>)>) -> watch::Receiver<Arc<Views>> {
    let start: Views = views.iter().map(|(dc, rx)| (*dc, rx.borrow().clone())).collect();
    let (tx, rx) = watch::channel(Arc::new(start));
    let tx = Arc::new(tx);
    for (dc, mut view) in views {
        let tx = tx.clone();
        tokio::spawn(async move {
            while view.changed().await.is_ok() {
                let v = view.borrow_and_update().clone();
                tx.send_modify(|all| {
                    Arc::make_mut(all).insert(dc, v);
                });
                if tx.is_closed() {
                    return;
                }
            }
        });
    }
    rx
}

/// What the engine was last told, so only changes are sent.
#[derive(Default)]
pub struct Sent {
    maps: BTreeMap<DcId, plinth_directory::view::ShardMap>,
    members: BTreeMap<GroupId, (DcId, Vec<NodeId>)>,
    peers: BTreeMap<NodeId, String>,
    /// Groups found outside their view's DC range (a broken deployment),
    /// alarmed once.
    refused: BTreeSet<(DcId, GroupId)>,
    /// Peers found outside their view's DC range, alarmed once.
    refused_peers: BTreeSet<(DcId, NodeId)>,
    /// Restored groups told to drop.
    dropped: BTreeSet<GroupId>,
}

impl Sent {
    /// The drops of the groups `restored`, with the group each was restored
    /// as, that the engine was not told yet.
    fn drops(&mut self, restored: impl IntoIterator<Item = (GroupId, GroupId)>) -> Vec<ToEngine> {
        restored.into_iter().filter(|(g, _)| self.dropped.insert(*g)).map(|(group, to)| ToEngine::Admin(Admin::DropGroup { group, to })).collect()
    }

    /// Messages that bring the engine from what it was told to `views`.
    /// Node ids and group ids hold their DC (`NodeId::in_dc`,
    /// `GroupId::in_dc`), so no two DCs share one: a peer or group outside
    /// its view's DC range is a broken deployment, alarmed once and not
    /// sent. A DC's map goes whole the first time and when an entry went
    /// away; otherwise only the changed entries go. A group gone from every view is sent with no
    /// voters, which the engine reads as removed.
    pub fn diff(&mut self, views: &Views) -> Vec<ToEngine> {
        // Drops go first: before the map that would let a dropped group
        // serve.
        let mut out = self.drops(restored(views));
        for (dc, view) in views {
            match self.maps.get(dc) {
                Some(old) if *old == view.map => {}
                Some(old) if old.keys().all(|v| view.map.contains_key(v)) => {
                    let entries = view.map.iter().filter(|(v, e)| old.get(*v) != Some(*e)).map(|(v, (g, e))| (*v, *g, *e)).collect();
                    out.push(ToEngine::MapChanges { dc: *dc, epoch: view.epoch(), entries });
                    self.maps.insert(*dc, view.map.clone());
                }
                _ => {
                    out.push(ToEngine::Map { dc: *dc, epoch: view.epoch(), entries: view.map_entries() });
                    self.maps.insert(*dc, view.map.clone());
                }
            }
            for (group, m) in &view.groups {
                // Group ids hold their DC, so no two DCs share one. A group
                // outside its DC's range would share an id with another
                // DC's group: its members would replace that group's, and
                // every delivery to it would go to the wrong DC's nodes.
                if !group.is_in(*dc) {
                    if self.refused.insert((*dc, *group)) {
                        eprintln!("plinth-helper: ALARM: group {} in DC {}'s etcd is not in DC {}'s range of group ids; it is ignored", group.0, dc.0, dc.0);
                    }
                    continue;
                }
                let now = (*dc, m.voters.clone());
                if self.members.get(group) != Some(&now) {
                    out.push(ToEngine::Members { dc: *dc, group: *group, voters: m.voters.clone() });
                    self.members.insert(*group, now);
                }
            }
            for (node, addr) in &view.peers {
                if !node.is_in(*dc) {
                    if self.refused_peers.insert((*dc, *node)) {
                        eprintln!("plinth-helper: ALARM: peer {} in DC {}'s etcd is not in DC {}'s range of node ids; it is ignored", node.0, dc.0, dc.0);
                    }
                    continue;
                }
                if self.peers.get(node) != Some(addr) {
                    out.push(ToEngine::PeerAddr { node: *node, addr: addr.clone() });
                    self.peers.insert(*node, addr.clone());
                }
            }
        }
        let gone: Vec<GroupId> = self.members.keys().filter(|g| !views.values().any(|v| v.groups.contains_key(*g))).copied().collect();
        for group in gone {
            if let Some((dc, _)) = self.members.remove(&group) {
                out.push(ToEngine::Members { dc, group, voters: Vec::new() });
            }
        }
        // A peer gone from every view: the engine drops its link.
        // Forgotten here, a peer that comes back is sent again.
        let gone: Vec<NodeId> = self.peers.keys().filter(|n| !views.values().any(|v| v.peers.contains_key(*n))).copied().collect();
        for node in gone {
            self.peers.remove(&node);
            out.push(ToEngine::PeerGone { node });
        }
        out
    }
}

/// Whether `views` was read from etcd: this helper registers itself there
/// before its link starts, so a loaded view of its DC names it.
fn loaded(views: &Views, node: NodeId) -> bool {
    views.values().any(|v| v.helpers.contains_key(&node))
}

/// Groups of `views` restored on another engine, with the group each was
/// restored as.
fn restored(views: &Views) -> impl Iterator<Item = (GroupId, GroupId)> + '_ {
    views.values().flat_map(|v| v.groups.iter().filter_map(|(g, m)| Some((*g, m.restored?))))
}

/// Whether the engine `node` holds a 1-voter group, by `views`: one that
/// may be restored on another engine.
fn lone_voter(views: &Views, node: NodeId) -> bool {
    views.values().any(|v| v.groups.values().any(|m| m.voters == [node]))
}

/// Whether the core gets `msg`: an upload of a restored group is dropped,
/// so a returning old member never writes to S3.
fn passed_on(msg: &FromEngine, sent: &Sent) -> bool {
    match msg {
        FromEngine::Upload { group, .. } => !sent.dropped.contains(group),
        _ => true,
    }
}

/// Run the link forever.
pub async fn run<K: Coord>(
    addr: String,
    node: NodeId,
    mut views: watch::Receiver<Arc<Views>>,
    mut outgoing: mpsc::Receiver<ToEngine>,
    events: mpsc::Sender<CoreEvent>,
    fence: Fence<K>,
    mut space: watch::Receiver<DiskSpace>,
) {
    loop {
        // Also while no engine answers: its record in etcd goes by that.
        fence.look(&views.borrow(), node);
        let r = session(&addr, node, &mut views, &mut outgoing, &events, &fence, &mut space).await;
        if events.send(CoreEvent::EngineDown).await.is_err() {
            return;
        }
        if let Err(e) = r {
            eprintln!("plinth-helper: engine link: {e}");
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// How often the link sends `ToEngine::KeepAlive`.
pub const KEEPALIVE_MS: u64 = 1_000;

/// How long ago etcd and S3 may have answered for a helper in touch with them:
/// a few tries, one of which may fail.
const IN_TOUCH: Duration = Duration::from_secs(90);

/// The self-fence of 1-voter engines (`ToEngine::KeepAlive`). The planner
/// restores a group once its voter's helper has been missing from etcd for
/// that helper's `restore_after_ms` (R, as recorded: `fence`). The link sends
/// keep-alives only while its registration was renewed within `fresh_ms` =
/// R/4, and the engine fences itself after `silence_ms` = R/2 without one. The
/// registration lease cannot expire before its last renewal began, so the
/// engine is fenced at most 3R/4 after it, before any restore starts; R/4 is
/// left for clock drift, the 1 s keep-alive period, its tick and local delays.
/// A new connection's map ends the fence, so it goes only after
/// `restored_now`. An engine that is alone in its DC has no fence yet
/// (`fence::needed`).
pub struct Fence<K> {
    /// The silence the engine allows once it has a fence (0: it never has).
    pub silence_ms: u64,
    /// The newest renewal a keep-alive needs.
    pub fresh_ms: u64,
    /// When the last successful renewal of the registration began.
    pub renewed: watch::Receiver<Option<tokio::time::Instant>>,
    /// This DC's etcd, for `restored_now`.
    pub etcd: K,
    /// Its keys.
    pub keys: EtcdKeys,
    /// When the home S3 store last answered (`Self::in_touch`).
    pub stores: watch::Receiver<Option<tokio::time::Instant>>,
    /// What the engine said, how far it is with `silence_ms`, and whether etcd
    /// has it (`Registration::record`).
    pub engine: watch::Sender<Engine>,
}

impl<K: Coord> Fence<K> {
    /// The bounds for `restore_after_ms` (0: restores off, no fence).
    pub fn for_restores(restore_after_ms: u64, renewed: watch::Receiver<Option<tokio::time::Instant>>, etcd: K, keys: EtcdKeys) -> Self {
        let stores = watch::channel(None).1;
        Self { silence_ms: restore_after_ms / 2, fresh_ms: restore_after_ms / 4, renewed, stores, etcd, keys, engine: watch::Sender::new(Engine::default()) }
    }

    /// The engine `node` gets a fence once `views` shows that it needs one.
    fn look(&self, views: &Views, node: NodeId) {
        if self.silence_ms > 0 && views.values().any(|v| fence::needed(v, node)) {
            self.goes_on(Stage::Off, Stage::Told);
        }
    }

    /// The engine said to which silence it keeps.
    fn answered(&self, silence_ms: u64) {
        if silence_ms == self.silence_ms {
            self.goes_on(Stage::Told, Stage::Kept);
        }
    }

    fn goes_on(&self, from: Stage, to: Stage) {
        fence::learn(&self.engine, |e| {
            if e.stage == from {
                e.stage = to;
            }
        });
    }

    /// The silence the engine is to allow now (0: any).
    fn allowed_ms(&self) -> u64 {
        match self.engine.borrow().stage {
            Stage::Off => 0,
            Stage::Told | Stage::Kept => self.silence_ms,
        }
    }

    /// Wait until etcd has what the engine said.
    async fn recorded(&self) {
        // It fails only without a sender, and this is one.
        let _ = self.engine.subscribe().wait_for(|e| e.recorded).await;
    }

    /// When the last renewal began, while a keep-alive may rely on it.
    fn fresh(&self) -> Option<tokio::time::Instant> {
        (*self.renewed.borrow()).filter(|at| at.elapsed() < Duration::from_millis(self.fresh_ms))
    }

    /// The keep-alive to send now, if any. Without a fence it is for an engine
    /// that had one with its last helper: no silence counts any more.
    fn keep_alive(&self) -> Option<ToEngine> {
        let silence_ms = self.allowed_ms();
        (silence_ms == 0 || self.fresh().is_some()).then_some(ToEngine::KeepAlive { silence_ms })
    }

    /// Whether this helper reached etcd and S3 lately (`ToEngine::InTouch`).
    fn in_touch(&self) -> bool {
        let lately = |at: &watch::Receiver<Option<tokio::time::Instant>>| at.borrow().is_some_and(|at| at.elapsed() < IN_TOUCH);
        lately(&self.renewed) && lately(&self.stores)
    }

    /// The groups restored so far, with the group each was restored as:
    /// read from etcd after a renewal that is still fresh when the answer
    /// is here, so no group is restored between the read and the engine's
    /// next fence. Waits as long as that takes: a helper cut off from etcd
    /// cannot tell whether its engine's groups were restored.
    async fn restored_now(&self) -> Vec<(GroupId, GroupId)> {
        loop {
            if let Some(began) = self.fresh() {
                let fresh = Duration::from_millis(self.fresh_ms);
                match tokio::time::timeout(fresh, self.etcd.get_prefix(self.keys.groups_prefix())).await {
                    Ok(Ok(records)) if began.elapsed() < fresh => {
                        return records.iter().filter_map(|(k, v)| self.keys.parse_group(k, v)).filter_map(|(g, m)| Some((g, m.restored?))).collect();
                    }
                    Ok(Err(e)) => eprintln!("plinth-helper: reading the group records before the engine's map: {e}"),
                    _ => {}
                }
            }
            tokio::time::sleep(Duration::from_millis(KEEPALIVE_MS)).await;
        }
    }
}

async fn write(s: &mut TcpStream, msg: &ToEngine) -> Result<(), String> {
    // The full map can be hundreds of KiB. Reserve its header and
    // entries together and encode straight into the framed buffer.
    let capacity = match msg {
        ToEngine::Map { entries, .. } | ToEngine::MapChanges { entries, .. } => 32 + 18 * entries.len(),
        _ => 64,
    };
    let mut out = Vec::with_capacity(capacity);
    out.extend_from_slice(&[0; 4]);
    plinth_wire::encode_into(msg, &mut out);
    let len = u32::try_from(out.len() - 4).map_err(|_| "control frame too large")?;
    out[..4].copy_from_slice(&len.to_le_bytes());
    s.write_all(&out).await.map_err(|e| format!("write: {e}"))
}

/// Next decoded message, or `None` when the engine closed the connection.
async fn read(s: &mut TcpStream, frames: &mut FrameReader, buf: &mut [u8]) -> Result<Option<FromEngine>, String> {
    loop {
        if let Some(p) = frames.next_payload().map_err(|e| format!("frame: {e:?}"))? {
            return plinth_wire::from_bytes::<FromEngine>(p).map(Some).map_err(|e| format!("decode: {e:?}"));
        }
        let n = s.read(buf).await.map_err(|e| format!("read: {e}"))?;
        if n == 0 {
            return Ok(None);
        }
        frames.push(&buf[..n]);
    }
}

async fn session<K: Coord>(
    addr: &str,
    node: NodeId,
    views: &mut watch::Receiver<Arc<Views>>,
    outgoing: &mut mpsc::Receiver<ToEngine>,
    events: &mpsc::Sender<CoreEvent>,
    fence: &Fence<K>,
    space: &mut watch::Receiver<DiskSpace>,
) -> Result<(), String> {
    let mut s = TcpStream::connect(addr).await.map_err(|e| format!("connect {addr}: {e}"))?;
    let _ = s.set_nodelay(true);
    let mut frames = FrameReader::new(CLIENT_FRAME_MAX);
    let mut buf = vec![0u8; 64 << 10];
    let voters = match read(&mut s, &mut frames, &mut buf).await? {
        Some(FromEngine::Hello { node: n, voters }) if n == node => voters,
        Some(FromEngine::Hello { node: n, .. }) => return Err(format!("engine at {addr} is node {}, expected {}", n.0, node.0)),
        Some(_) => return Err("engine did not start with Hello".into()),
        None => return Err("engine closed before Hello".into()),
    };
    fence::learn(&fence.engine, |e| e.voters = Some(voters));
    // Nothing goes before the view is loaded from etcd: an empty first map
    // would let the engine serve a restored group before its drop.
    let mut current = views.borrow_and_update().clone();
    while !loaded(&current, node) {
        views.changed().await.map_err(|_| "views gone")?;
        current = views.borrow_and_update().clone();
    }
    fence.look(&current, node);
    let mut sent = Sent::default();
    let mut first = Vec::new();
    let may_restore = voters == Voters::ONE || lone_voter(&current, node) || current.values().any(|v| v.fenced_after(node).is_some());
    if fence.allowed_ms() > 0 && may_restore {
        if voters != Voters::ONE {
            fence.recorded().await;
        }
        first = sent.drops(fence.restored_now().await);
        // Before the map: an engine that serves knows its silence bound.
        first.push(ToEngine::KeepAlive { silence_ms: fence.allowed_ms() });
        current = views.borrow_and_update().clone();
    }
    first.extend(sent.diff(&current));
    first.push(ToEngine::DiskSpace(*space.borrow_and_update()));
    // Anything queued for the previous engine (Fetched answers, Verified)
    // refers to requests a restarted engine no longer has.
    while outgoing.try_recv().is_ok() {}
    events.send(CoreEvent::EngineUp).await.map_err(|_| "helper stopping")?;
    for m in first {
        write(&mut s, &m).await?;
    }
    let mut keep = tokio::time::interval(Duration::from_millis(KEEPALIVE_MS));
    loop {
        tokio::select! {
            _ = keep.tick() => {
                if let Some(m) = fence.keep_alive() {
                    write(&mut s, &m).await?;
                }
                if fence.in_touch() {
                    write(&mut s, &ToEngine::InTouch).await?;
                }
            }
            r = read(&mut s, &mut frames, &mut buf) => match r? {
                Some(FromEngine::KeptAlive { silence_ms }) => fence.answered(silence_ms),
                Some(msg) if !passed_on(&msg, &sent) => eprintln!("plinth-helper: upload of a restored group not passed on: {msg:?}"),
                Some(msg) => events.send(CoreEvent::Engine(msg)).await.map_err(|_| "helper stopping")?,
                None => return Err("engine closed the connection".into()),
            },
            r = views.changed() => {
                r.map_err(|_| "views gone")?;
                current = views.borrow_and_update().clone();
                fence.look(&current, node);
                for m in sent.diff(&current) {
                    write(&mut s, &m).await?;
                }
            }
            r = space.changed() => {
                r.map_err(|_| "disk watch gone")?;
                let level = *space.borrow_and_update();
                write(&mut s, &ToEngine::DiskSpace(level)).await?;
            }
            m = outgoing.recv() => match m {
                Some(m) => write(&mut s, &m).await?,
                None => return Err("helper stopping".into()),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    /// Group `n` of DC 1 (what `GroupId(n)` meant while group ids were u32).
    const fn dc1(n: u64) -> GroupId {
        GroupId((1 << GroupId::DC_SHIFT) | n)
    }

    use super::*;
    use crate::coord::MemCoord;
    use plinth_wire::frame_into;
    use plinth_core::{MapEpoch, VShardId};
    use tokio::net::TcpListener;

    /// DC 1's nodes 1 and 2, DC 2's nodes 5 and 6.
    const N1: NodeId = NodeId((1 << GroupId::DC_SHIFT) | 1);
    const N2: NodeId = NodeId((1 << GroupId::DC_SHIFT) | 2);
    const N5: NodeId = NodeId((2 << GroupId::DC_SHIFT) | 5);
    const N6: NodeId = NodeId((2 << GroupId::DC_SHIFT) | 6);

    /// A view of `group`'s DC: its map entry, and `group` on that DC's
    /// node `node`.
    fn view(epoch: u64, group: u64, node: u64) -> ClusterView {
        let id = NodeId::in_dc(GroupId(group).dc().unwrap(), node).unwrap();
        let mut v = ClusterView::default();
        v.map.insert(VShardId(1), (GroupId(group), MapEpoch(epoch)));
        v.groups.insert(GroupId(group), plinth_directory::keys::GroupMembers { voters: vec![id], learners: vec![], restored: None });
        v.peers.insert(id, format!("n{node}:1"));
        v.helpers.insert(id, format!("h{node}:1"));
        v
    }

    /// DC 2's group 9.
    const G9: GroupId = GroupId((2 << GroupId::DC_SHIFT) | 9);

    fn views(epoch: u64) -> Views {
        [(DcId(1), Arc::new(view(epoch, dc1(2).0, 1))), (DcId(2), Arc::new(view(1, G9.0, 5)))].into()
    }

    #[test]
    fn sent_map_shares_storage_until_its_route_changes() {
        let mut sent = Sent::default();
        let dc = DcId(1);
        let v = VShardId(1);
        let old = views(1);
        sent.diff(&old);
        assert!(std::ptr::eq(&sent.maps[&dc][&v], &old[&dc].map[&v]));
        let new = views(2);
        let changes = sent.diff(&new);
        assert_eq!(changes, vec![ToEngine::MapChanges { dc, epoch: MapEpoch(2), entries: vec![(v, dc1(2), MapEpoch(2))] }]);
        assert_eq!(old[&dc].map[&v].1, MapEpoch(1));
        assert!(std::ptr::eq(&sent.maps[&dc][&v], &new[&dc].map[&v]));
    }

    #[tokio::test]
    async fn full_map_and_changes_use_the_same_frames_as_other_controls() {
        let dc = DcId(1);
        let epoch = MapEpoch(5);
        let entries = (0..16_384u16).map(|v| (VShardId(v), dc1(2), epoch)).collect();
        let controls = [
            ToEngine::Map { dc, epoch, entries },
            ToEngine::MapChanges { dc, epoch, entries: vec![(VShardId(3), dc1(5), epoch)] },
            ToEngine::InTouch,
        ];
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut tx = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (mut rx, _) = listener.accept().await.unwrap();
        let mut expected = Vec::new();
        for msg in &controls {
            frame_into(&plinth_wire::to_bytes(msg), &mut expected);
        }
        let mut got = vec![0; expected.len()];
        tokio::time::timeout(Duration::from_secs(5), async {
            let send = async {
                for msg in &controls {
                    write(&mut tx, msg).await.unwrap();
                }
                tx.shutdown().await.unwrap();
            };
            let (_, result) = tokio::join!(send, rx.read_exact(&mut got));
            result.unwrap();
            assert_eq!(rx.read(&mut [0]).await.unwrap(), 0);
        }).await.unwrap();
        assert!(got == expected);
    }

    #[test]
    fn diff_sends_every_dc_and_only_changes() {
        let mut s = Sent::default();
        let first = s.diff(&views(1));
        assert_eq!(first.len(), 6, "map, members and peer of each DC: {first:?}");
        assert!(first.contains(&ToEngine::Map { dc: DcId(2), epoch: MapEpoch(1), entries: vec![(VShardId(1), G9, MapEpoch(1))] }));
        assert!(first.contains(&ToEngine::Members { dc: DcId(2), group: G9, voters: vec![N5] }));
        assert!(s.diff(&views(1)).is_empty());
        let next = s.diff(&views(2));
        assert_eq!(next, vec![ToEngine::MapChanges { dc: DcId(1), epoch: MapEpoch(2), entries: vec![(VShardId(1), dc1(2), MapEpoch(2))] }]);
        let mut v = views(2);
        let mut d2 = view(1, G9.0, 5);
        d2.peers.insert(N5, "moved:2".into());
        d2.groups.insert(G9, plinth_directory::keys::GroupMembers { voters: vec![N5, N6], learners: vec![], restored: None });
        v.insert(DcId(2), Arc::new(d2));
        let changes = s.diff(&v);
        assert_eq!(changes.len(), 2);
        assert!(changes.contains(&ToEngine::PeerAddr { node: N5, addr: "moved:2".into() }));
        assert!(changes.contains(&ToEngine::Members { dc: DcId(2), group: G9, voters: vec![N5, N6] }));
        // A peer outside its DC's range is not sent (alarmed once).
        let mut bad = view(1, G9.0, 5);
        bad.peers.insert(N1, "wrong:1".into());
        v.insert(DcId(2), Arc::new(bad));
        let changes = s.diff(&v);
        assert!(!changes.iter().any(|m| matches!(m, ToEngine::PeerAddr { node, .. } if *node == N1)), "{changes:?}");
        assert!(s.refused_peers.contains(&(DcId(2), N1)));
    }

    /// A restored group is dropped first, once per connection, before the
    /// map; its uploads stop at the link, other messages pass.
    #[test]
    fn a_restored_group_is_dropped_before_the_map_and_uploads_nothing() {
        let mut v = view(1, dc1(2).0, 1);
        v.groups.insert(dc1(3), plinth_directory::keys::GroupMembers { voters: vec![], learners: vec![], restored: Some(dc1(2)) });
        let views: Views = [(DcId(1), Arc::new(v))].into();
        let mut s = Sent::default();
        let first = s.diff(&views);
        assert_eq!(first.first(), Some(&ToEngine::Admin(Admin::DropGroup { group: dc1(3), to: dc1(2) })), "{first:?}");
        assert!(matches!(first.get(1), Some(ToEngine::Map { .. })));
        assert!(s.diff(&views).is_empty(), "dropped once");
        assert_eq!(Sent::default().diff(&views).first(), first.first(), "again on a new connection");
        let upload = |group| FromEngine::Upload { group: dc1(group), object: plinth_core::control::Uploaded::Snapshot { index: plinth_core::LogIndex(4) }, path: "p".into(), sum: Some((1, 2)) };
        assert!(!passed_on(&upload(3), &s));
        assert!(passed_on(&upload(2), &s));
        assert!(passed_on(&FromEngine::Hello { node: N1, voters: Voters::ONE }, &s));
    }

    #[test]
    fn a_group_outside_its_dcs_range_is_refused() {
        // Lab drill 2026-12-11: both DCs bootstrapped groups 1-3; DC 2's
        // members replaced DC 1's in the engine and every delivery into a
        // DC 1 key went to DC 2's nodes. Group 2 is DC 1's: DC 2's is not
        // sent, nor is any id of DC 2's range in DC 1's view.
        let mut s = Sent::default();
        let mut d1 = view(1, dc1(2).0, 1);
        d1.groups.insert(G9, plinth_directory::keys::GroupMembers { voters: vec![N1], learners: vec![], restored: None });
        let v: Views = [(DcId(1), Arc::new(d1)), (DcId(2), Arc::new(view(1, dc1(2).0, 5)))].into();
        let first = s.diff(&v);
        let members: Vec<_> = first.iter().filter(|m| matches!(m, ToEngine::Members { .. })).collect();
        assert_eq!(members, vec![&ToEngine::Members { dc: DcId(1), group: dc1(2), voters: vec![N1] }]);
        assert!(s.diff(&v).is_empty(), "alarmed once, no flip-flop between the DCs");
        assert_eq!(s.refused, BTreeSet::from([(DcId(1), G9), (DcId(2), dc1(2))]));
    }

    #[test]
    fn diff_sends_map_changes_only_and_removals() {
        // A changed entry goes alone; a removed entry resends the
        // whole map; removed groups and peers are dropped.
        let mut s = Sent::default();
        let mut one = view(1, dc1(2).0, 1);
        for v in 2..100 {
            one.map.insert(VShardId(v), (dc1(2), MapEpoch(1)));
        }
        s.diff(&[(DcId(1), Arc::new(one.clone()))].into());
        let mut moved = one.clone();
        moved.map.insert(VShardId(50), (dc1(3), MapEpoch(2)));
        moved.map.insert(VShardId(200), (dc1(3), MapEpoch(1)));
        assert_eq!(
            s.diff(&[(DcId(1), Arc::new(moved.clone()))].into()),
            vec![ToEngine::MapChanges {
                dc: DcId(1),
                epoch: MapEpoch(2),
                entries: vec![(VShardId(50), dc1(3), MapEpoch(2)), (VShardId(200), dc1(3), MapEpoch(1))]
            }]
        );
        let mut less = moved.clone();
        less.map.remove(&VShardId(200));
        let whole = s.diff(&[(DcId(1), Arc::new(less.clone()))].into());
        assert!(matches!(whole.as_slice(), [ToEngine::Map { entries, .. }] if entries.len() == 99), "{whole:?}");
        // Group 2 and peer 1 leave the view.
        let mut gone = less.clone();
        gone.groups.clear();
        gone.peers.clear();
        assert_eq!(
            s.diff(&[(DcId(1), Arc::new(gone.clone()))].into()),
            vec![ToEngine::Members { dc: DcId(1), group: dc1(2), voters: vec![] }, ToEngine::PeerGone { node: N1 }]
        );
        assert!(s.diff(&[(DcId(1), Arc::new(gone))].into()).is_empty(), "removed once");
        // They come back: sent again.
        let back = s.diff(&[(DcId(1), Arc::new(less))].into());
        assert!(back.contains(&ToEngine::Members { dc: DcId(1), group: dc1(2), voters: vec![N1] }));
        assert!(back.contains(&ToEngine::PeerAddr { node: N1, addr: "n1:1".into() }));
    }

    #[tokio::test]
    async fn merged_views_follow_each_dc() {
        let (tx1, rx1) = watch::channel(Arc::new(view(1, dc1(2).0, 1)));
        let (_tx2, rx2) = watch::channel(Arc::new(view(1, G9.0, 5)));
        let mut all = merge_views(vec![(DcId(1), rx1), (DcId(2), rx2)]);
        assert_eq!(all.borrow().len(), 2);
        tx1.send_replace(Arc::new(view(3, dc1(2).0, 1)));
        all.changed().await.unwrap();
        assert_eq!(all.borrow_and_update()[&DcId(1)].epoch(), MapEpoch(3));
    }

    async fn engine_read(s: &mut TcpStream, frames: &mut FrameReader) -> ToEngine {
        let mut buf = [0u8; 4096];
        loop {
            if let Some(p) = frames.next_frame().unwrap() {
                return plinth_wire::from_bytes(&p).unwrap();
            }
            let n = s.read(&mut buf).await.unwrap();
            assert!(n > 0);
            frames.push(&buf[..n]);
        }
    }

    async fn engine_write(s: &mut TcpStream, m: &FromEngine) {
        let mut out = Vec::new();
        frame_into(&plinth_wire::to_bytes(m), &mut out);
        s.write_all(&out).await.unwrap();
    }

    /// Keep-alives go only while the registration was renewed within
    /// `fresh_ms`. With restores off no engine fences itself, nor one that had
    /// another helper before.
    #[tokio::test]
    async fn keep_alives_need_a_fresh_renewal() {
        let (tx, rx) = watch::channel(None);
        let fence = Fence::for_restores(30_000, rx, MemCoord::new(), EtcdKeys::default());
        assert_eq!((fence.silence_ms, fence.fresh_ms), (15_000, 7_500));
        fence.look(&views(1), N6);
        assert_eq!(fence.keep_alive(), None, "never renewed");
        tx.send_replace(Some(tokio::time::Instant::now()));
        assert_eq!(fence.keep_alive(), Some(ToEngine::KeepAlive { silence_ms: 15_000 }));
        tx.send_replace(tokio::time::Instant::now().checked_sub(Duration::from_millis(7_500)));
        assert_eq!(fence.keep_alive(), None, "renewed too long ago");
        let off = Fence::for_restores(0, watch::channel(None).1, MemCoord::new(), EtcdKeys::default());
        off.look(&views(1), N6);
        assert_eq!(off.keep_alive(), Some(ToEngine::KeepAlive { silence_ms: 0 }), "restores off");
    }

    /// An engine leads on without a helper that reaches etcd and S3, so it has
    /// to know whether its own does.
    #[tokio::test(start_paused = true)]
    async fn a_helper_is_in_touch_while_etcd_and_s3_answer() {
        let now = || Some(tokio::time::Instant::now());
        let ((etcd, renewed), (s3, stores)) = (watch::channel(None), watch::channel(None));
        let mut fence = Fence::for_restores(0, renewed, MemCoord::new(), EtcdKeys::default());
        fence.stores = stores;
        assert!(!fence.in_touch());
        etcd.send_replace(now());
        assert!(!fence.in_touch(), "S3 never answered");
        s3.send_replace(now());
        assert!(fence.in_touch());
        for silent in [&s3, &etcd] {
            tokio::time::advance(IN_TOUCH / 2).await;
            [&s3, &etcd].iter().for_each(|other| _ = other.send_replace(now()));
            silent.send_replace(now().and_then(|at| at.checked_sub(IN_TOUCH)));
            assert!(!fence.in_touch());
            silent.send_replace(now());
            assert!(fence.in_touch());
        }
    }

    /// A helper cut off from etcd still holds its last view, in which its
    /// engine's 1-voter group is not restored. That engine connects (fenced,
    /// or started again): it gets no map before the registration is renewed
    /// and the group records are read again, and then the drop first and
    /// its silence bound before the map, though the view is still the old
    /// one. An engine of 3-voter groups gets its map from the last view.
    #[tokio::test]
    async fn a_lone_voter_gets_its_map_only_after_a_new_read_of_the_restored_groups() {
        let old_renewal = tokio::time::Instant::now().checked_sub(Duration::from_secs(60));
        for lone in [true, false] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let mut old = view(1, dc1(2).0, 1);
            old.helpers.insert(N1, "h1:1".into());
            old.helpers.insert(N2, "h2:1".into());
            if !lone {
                old.groups.get_mut(&dc1(2)).unwrap().voters.extend([N5, N6]);
            }
            let (_view_tx, view_rx) = watch::channel(Arc::new(Views::from([(DcId(1), Arc::new(old))])));
            let (_out_tx, out_rx) = mpsc::channel(16);
            let (ev_tx, _ev_rx) = mpsc::channel(16);
            let (_space_tx, space) = watch::channel(DiskSpace::Ok);
            let (renewed_tx, renewed) = watch::channel(old_renewal);
            let (etcd, keys) = (Arc::new(MemCoord::new()), EtcdKeys::default());
            let gone = plinth_directory::keys::GroupMembers { voters: vec![], learners: vec![], restored: Some(dc1(3)) };
            etcd.put(&keys.group_key(dc1(2)), &plinth_directory::keys::group_value(&gone)).await.unwrap();
            etcd.set_down(true);
            let fence = Fence::for_restores(30_000, renewed, etcd.clone(), keys);
            let mut stage = fence.engine.subscribe();
            tokio::spawn(run(addr, N1, view_rx, out_rx, ev_tx, fence, space));
            let (mut s, _) = listener.accept().await.unwrap();
            let mut frames = FrameReader::new(CLIENT_FRAME_MAX);
            engine_write(&mut s, &FromEngine::Hello { node: N1, voters: if lone { Voters::ONE } else { Voters::THREE } }).await;
            let mut early = async || tokio::time::timeout(Duration::from_millis(1_500), engine_read(&mut s, &mut frames)).await.ok();
            if !lone {
                assert!(matches!(early().await, Some(ToEngine::Map { .. })), "no map while etcd is out of reach");
                continue;
            }
            assert_eq!(early().await, None, "sent with a registration last renewed 60 s ago");
            // Renewed, but the records cannot be read yet.
            renewed_tx.send_replace(Some(tokio::time::Instant::now()));
            assert_eq!(early().await, None, "sent before the group records were read");
            etcd.set_down(false);
            assert_eq!(early().await, Some(ToEngine::Admin(Admin::DropGroup { group: dc1(2), to: dc1(3) })));
            assert_eq!(early().await, Some(ToEngine::KeepAlive { silence_ms: 15_000 }));
            assert!(matches!(early().await, Some(ToEngine::Map { .. })));
            // Only the engine knows which silence it keeps to.
            engine_write(&mut s, &FromEngine::KeptAlive { silence_ms: 60_000 }).await;
            assert!(tokio::time::timeout(Duration::from_millis(100), stage.wait_for(|e| e.stage == Stage::Kept)).await.is_err(), "of the helper before");
            engine_write(&mut s, &FromEngine::KeptAlive { silence_ms: 15_000 }).await;
            assert!(stage.wait_for(|e| e.stage == Stage::Kept).await.is_ok());
        }
    }

    /// Nobody can restore the groups of an engine that is alone in its DC: it
    /// gets its map from the last view while etcd is out of reach, and serves on
    /// however long that is. Another engine comes: from the next renewal on it
    /// has a fence, for good, whether the other one stays or not.
    #[tokio::test]
    async fn an_engine_alone_in_its_dc_serves_on_until_another_comes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let mut alone = view(1, dc1(2).0, 1);
        alone.helpers.insert(N1, "h1:1".into());
        // It took the place of an engine that is gone for good.
        alone.peers.insert(N2, "n2:1".into());
        let mut two = alone.clone();
        two.helpers.insert(N2, "h2:1".into());
        let [alone, two] = [alone, two].map(|v| Arc::new(Views::from([(DcId(1), Arc::new(v))])));
        let (view_tx, view_rx) = watch::channel(alone.clone());
        let (_out_tx, out_rx) = mpsc::channel(16);
        let (ev_tx, _ev_rx) = mpsc::channel(16);
        let (_space_tx, space) = watch::channel(DiskSpace::Ok);
        let (renewed_tx, renewed) = watch::channel(None);
        let etcd = Arc::new(MemCoord::new());
        etcd.set_down(true);
        let fence = Fence::for_restores(30_000, renewed, etcd, EtcdKeys::default());
        let stage = fence.engine.subscribe();
        tokio::spawn(run(addr, N1, view_rx, out_rx, ev_tx, fence, space));
        let (mut s, _) = listener.accept().await.unwrap();
        let mut frames = FrameReader::new(CLIENT_FRAME_MAX);
        engine_write(&mut s, &FromEngine::Hello { node: N1, voters: Voters::ONE }).await;
        let first = tokio::time::timeout(Duration::from_secs(5), engine_read(&mut s, &mut frames)).await;
        assert!(matches!(first, Ok(ToEngine::Map { .. })), "no map while etcd is out of reach: {first:?}");
        let mut next = async |s: &mut TcpStream| loop {
            let read = tokio::time::timeout(Duration::from_millis(1_500), engine_read(s, &mut frames)).await;
            match read {
                Ok(ToEngine::KeepAlive { silence_ms }) => return Some(silence_ms),
                Ok(_) => {}
                Err(_) => return None,
            }
        };
        assert_eq!(next(&mut s).await, Some(0));
        view_tx.send_replace(two);
        while next(&mut s).await.is_some() {}
        assert_eq!(stage.borrow().stage, Stage::Told, "it hears of the fence only from a registered helper");
        renewed_tx.send_replace(Some(tokio::time::Instant::now()));
        assert_eq!(next(&mut s).await, Some(15_000));
        view_tx.send_replace(alone);
        for _ in 0..2 {
            assert_eq!(next(&mut s).await, Some(15_000));
        }
        engine_write(&mut s, &FromEngine::KeptAlive { silence_ms: 0 }).await;
        assert_eq!(next(&mut s).await, Some(15_000));
        assert_eq!(stage.borrow().stage, Stage::Told, "the answer to an earlier one");
        engine_write(&mut s, &FromEngine::KeptAlive { silence_ms: 15_000 }).await;
        assert_eq!(next(&mut s).await, Some(15_000));
        assert_eq!(stage.borrow().stage, Stage::Kept);
    }

    /// An engine that does not answer has its fence all the same, once another
    /// one is there: a planner goes by its record.
    #[tokio::test]
    async fn an_engine_that_is_away_has_its_fence() {
        let two = views(1);
        let fence = Fence::for_restores(30_000, watch::channel(None).1, MemCoord::new(), EtcdKeys::default());
        let mut stage = fence.engine.subscribe();
        let ((_views, views), (_out, out), (events, _core), (_space, space)) = (watch::channel(Arc::new(two)), mpsc::channel(1), mpsc::channel(16), watch::channel(DiskSpace::Ok));
        tokio::spawn(run("127.0.0.1:1".into(), N6, views, out, events, fence, space));
        let told = tokio::time::timeout(Duration::from_secs(5), stage.wait_for(|e| e.stage == Stage::Told)).await;
        assert!(matches!(told, Ok(Ok(_))));
    }

    /// An engine started again with three voters per group, which never fences
    /// itself, gets the map with its group of one voter only once etcd no
    /// longer says when that group may be restored elsewhere; then the groups
    /// restored until then are read.
    #[tokio::test]
    async fn an_engine_for_three_serves_its_lone_group_once_nobody_restores_it() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let mut v = view(1, dc1(2).0, 1);
        v.helpers.insert(N1, "h1:1".into());
        v.fences.insert(N1, "30000".into());
        let (_view_tx, view_rx) = watch::channel(Arc::new(Views::from([(DcId(1), Arc::new(v))])));
        let (_out_tx, out_rx) = mpsc::channel(16);
        let (ev_tx, _ev_rx) = mpsc::channel(16);
        let (_space_tx, space) = watch::channel(DiskSpace::Ok);
        let (_renewed_tx, renewed) = watch::channel(Some(tokio::time::Instant::now()));
        let (etcd, keys) = (Arc::new(MemCoord::new()), EtcdKeys::default());
        let record = |prefix: &str| plinth_directory::keys::node_key(prefix, N1);
        let (fence_key, voters_key) = (record(keys.fences_prefix()), record(keys.voters_prefix()));
        etcd.put(&fence_key, "30000").await.unwrap();
        // Its group stays, whatever another planner did meanwhile.
        etcd.put(&keys.group_key(dc1(2)), &format!("voters={}", N1.0)).await.unwrap();
        let fence = Fence::for_restores(30_000, renewed, etcd.clone(), keys);
        let engine = fence.engine.clone();
        tokio::spawn(run(addr, N1, view_rx, out_rx, ev_tx, fence, space));
        let (mut s, _) = listener.accept().await.unwrap();
        let mut frames = FrameReader::new(CLIENT_FRAME_MAX);
        engine_write(&mut s, &FromEngine::Hello { node: N1, voters: Voters::THREE }).await;
        let early = tokio::time::timeout(Duration::from_millis(500), engine_read(&mut s, &mut frames)).await;
        assert!(early.is_err(), "it serves a group that others may restore: {early:?}");
        let said = *engine.borrow();
        assert_eq!(fence::record(&etcd, (&fence_key, &voters_key), 30_000, said, &[]).await, Ok(true));
        assert_eq!((etcd.get(&fence_key).await, etcd.get(&voters_key).await), (Ok(None), Ok(Some("3".into()))));
        fence::learn(&engine, |e| e.recorded = true);
        assert!(matches!(engine_read(&mut s, &mut frames).await, ToEngine::KeepAlive { .. }));
        assert!(matches!(engine_read(&mut s, &mut frames).await, ToEngine::Map { .. }));
    }

    /// A `Voters::ONE` engine whose helper's stale `ClusterView` does not yet
    /// list any 1-voter group on `node` (e.g. watch lag after group placement)
    /// must still wait for a fresh registration renewal and `restored_now()`
    /// before receiving `ToEngine::Map`, so a cut-off helper cannot end the
    /// engine's self-fence.
    #[tokio::test]
    async fn a_one_voter_engine_without_cached_group_still_waits_for_restored_now() {
        let old_renewal = tokio::time::Instant::now().checked_sub(Duration::from_secs(60));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let mut old = view(1, dc1(2).0, 2);
        old.helpers.insert(N1, "h1:1".into());
        let (_view_tx, view_rx) = watch::channel(Arc::new(Views::from([(DcId(1), Arc::new(old))])));
        let (_out_tx, out_rx) = mpsc::channel(16);
        let (ev_tx, _ev_rx) = mpsc::channel(16);
        let (_space_tx, space) = watch::channel(DiskSpace::Ok);
        let (renewed_tx, renewed) = watch::channel(old_renewal);
        let (etcd, keys) = (Arc::new(MemCoord::new()), EtcdKeys::default());
        let gone = plinth_directory::keys::GroupMembers { voters: vec![], learners: vec![], restored: Some(dc1(6)) };
        etcd.put(&keys.group_key(dc1(5)), &plinth_directory::keys::group_value(&gone)).await.unwrap();
        etcd.set_down(true);
        let fence = Fence::for_restores(30_000, renewed, etcd.clone(), keys);
        tokio::spawn(run(addr, N1, view_rx, out_rx, ev_tx, fence, space));
        let (mut s, _) = listener.accept().await.unwrap();
        let mut frames = FrameReader::new(CLIENT_FRAME_MAX);
        engine_write(&mut s, &FromEngine::Hello { node: N1, voters: Voters::ONE }).await;
        let mut early = async || tokio::time::timeout(Duration::from_millis(1_500), engine_read(&mut s, &mut frames)).await.ok();
        assert_eq!(early().await, None, "must not send Map to a 1-voter engine while registration is stale");
        renewed_tx.send_replace(Some(tokio::time::Instant::now()));
        assert_eq!(early().await, None, "must not send Map before group records are read");
        etcd.set_down(false);
        assert_eq!(early().await, Some(ToEngine::Admin(Admin::DropGroup { group: dc1(5), to: dc1(6) })));
        assert_eq!(early().await, Some(ToEngine::KeepAlive { silence_ms: 15_000 }));
        assert!(matches!(early().await, Some(ToEngine::Map { .. })));
    }

    /// An engine restarted with `Voters::THREE` while `fences/<node>` is still
    /// recorded in etcd must wait for `fence.recorded()` and `restored_now()`
    /// even when its helper's stale view does not yet show a 1-voter group on
    /// `node`.
    #[tokio::test]
    async fn a_fenced_three_voter_engine_without_cached_lone_group_waits_for_record() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let mut old = view(1, dc1(2).0, 2);
        old.helpers.insert(N1, "h1:1".into());
        old.fences.insert(N1, "30000".into());
        let (_view_tx, view_rx) = watch::channel(Arc::new(Views::from([(DcId(1), Arc::new(old))])));
        let (_out_tx, out_rx) = mpsc::channel(16);
        let (ev_tx, _ev_rx) = mpsc::channel(16);
        let (_space_tx, space) = watch::channel(DiskSpace::Ok);
        let (_renewed_tx, renewed) = watch::channel(Some(tokio::time::Instant::now()));
        let (etcd, keys) = (Arc::new(MemCoord::new()), EtcdKeys::default());
        let gone = plinth_directory::keys::GroupMembers { voters: vec![], learners: vec![], restored: Some(dc1(6)) };
        etcd.put(&keys.group_key(dc1(5)), &plinth_directory::keys::group_value(&gone)).await.unwrap();
        let fence = Fence::for_restores(30_000, renewed, etcd.clone(), keys);
        let engine = fence.engine.clone();
        tokio::spawn(run(addr, N1, view_rx, out_rx, ev_tx, fence, space));
        let (mut s, _) = listener.accept().await.unwrap();
        let mut frames = FrameReader::new(CLIENT_FRAME_MAX);
        engine_write(&mut s, &FromEngine::Hello { node: N1, voters: Voters::THREE }).await;
        let early = tokio::time::timeout(Duration::from_millis(500), engine_read(&mut s, &mut frames)).await;
        assert!(early.is_err(), "fenced 3-voter engine must wait for recorded() before Map: {early:?}");
        fence::learn(&engine, |e| e.recorded = true);
        let mut next = async || tokio::time::timeout(Duration::from_secs(5), engine_read(&mut s, &mut frames)).await.unwrap();
        assert_eq!(next().await, ToEngine::Admin(Admin::DropGroup { group: dc1(5), to: dc1(6) }));
        assert!(matches!(next().await, ToEngine::KeepAlive { .. }));
        assert!(matches!(next().await, ToEngine::Map { .. }));
    }

    #[tokio::test]
    async fn link_sends_state_forwards_and_reconnects() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        // Not loaded yet: the view does not name this helper.
        let (view_tx, view_rx) = watch::channel(Arc::new(Views::new()));
        let (out_tx, out_rx) = mpsc::channel(16);
        let (ev_tx, mut ev_rx) = mpsc::channel(16);
        let (space_tx, space) = watch::channel(DiskSpace::Low);
        tokio::spawn(run(addr, NodeId(7), view_rx, out_rx, ev_tx, Fence::for_restores(30_000, watch::channel(None).1, MemCoord::new(), EtcdKeys::default()), space));

        // A wrong node id is refused.
        let (mut s, _) = listener.accept().await.unwrap();
        engine_write(&mut s, &FromEngine::Hello { node: NodeId(8), voters: Voters::ONE }).await;
        assert!(matches!(ev_rx.recv().await, Some(CoreEvent::EngineDown)));
        drop(s);

        let (mut s, _) = listener.accept().await.unwrap();
        let mut frames = FrameReader::new(CLIENT_FRAME_MAX);
        engine_write(&mut s, &FromEngine::Hello { node: NodeId(7), voters: Voters::THREE }).await;
        let early = tokio::time::timeout(Duration::from_millis(200), engine_read(&mut s, &mut frames)).await;
        assert!(early.is_err(), "sent before the view was loaded: {early:?}");
        assert!(ev_rx.try_recv().is_err(), "the core is told only once the engine gets its map");
        let mut one = view(1, dc1(2).0, 1);
        one.helpers.insert(NodeId(7), "h7:1".into());
        view_tx.send_replace(Arc::new([(DcId(1), Arc::new(one.clone()))].into()));
        assert!(matches!(ev_rx.recv().await, Some(CoreEvent::EngineUp)));
        assert!(matches!(engine_read(&mut s, &mut frames).await, ToEngine::Map { .. }));
        assert!(matches!(engine_read(&mut s, &mut frames).await, ToEngine::Members { .. }));
        assert!(matches!(engine_read(&mut s, &mut frames).await, ToEngine::PeerAddr { .. }));
        assert_eq!(engine_read(&mut s, &mut frames).await, ToEngine::DiskSpace(DiskSpace::Low), "on every connection");
        space_tx.send_replace(DiskSpace::Stop);
        assert_eq!(engine_read(&mut s, &mut frames).await, ToEngine::DiskSpace(DiskSpace::Stop), "and at a change");

        let two: Views = [(DcId(1), Arc::new(ClusterView { map: view(2, dc1(2).0, 1).map, ..one }))].into();
        view_tx.send_replace(Arc::new(two));
        assert!(matches!(engine_read(&mut s, &mut frames).await, ToEngine::MapChanges { epoch: MapEpoch(2), .. }));

        out_tx.send(ToEngine::Fetched { request: 1, result: Err("x".into()), covers: None }).await.unwrap();
        assert_eq!(engine_read(&mut s, &mut frames).await, ToEngine::Fetched { request: 1, result: Err("x".into()), covers: None });

        engine_write(&mut s, &FromEngine::Status(vec![])).await;
        assert!(matches!(ev_rx.recv().await, Some(CoreEvent::Engine(FromEngine::Status(_)))));

        // Garbage from the engine drops the connection.
        s.write_all(&[1, 0, 0, 0, 0xff]).await.unwrap();
        assert!(matches!(ev_rx.recv().await, Some(CoreEvent::EngineDown)));
    }
}
