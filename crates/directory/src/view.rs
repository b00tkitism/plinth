//! The watched cluster view of one DC: vshard map, group members and the
//! addresses of engines and helpers, kept in sync with the DC's etcd.

use crate::keys::{self, EtcdKeys, GroupMembers, Rescue, RestoreRecord};
use plinth_core::config::Voters;
use plinth_core::{GroupId, MapEpoch, NodeId, VShardId};
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

/// The record of an engine whose disk is below its low mark
/// (`plinth_core::control::DiskSpace`).
pub const SPACE_LOW: &str = "low";
/// The record of one below its stop mark.
pub const SPACE_STOP: &str = "stop";

/// The vshard map shared by successive views. A change to an address,
/// lease or group record should not copy every vshard. Mutating a shared
/// map gives the writer its own copy, leaving older views unchanged.
#[derive(Clone, Debug, Default)]
pub struct ShardMap(Arc<BTreeMap<VShardId, (GroupId, MapEpoch)>>);

impl std::ops::Deref for ShardMap {
    type Target = BTreeMap<VShardId, (GroupId, MapEpoch)>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for ShardMap {
    fn deref_mut(&mut self) -> &mut Self::Target {
        Arc::make_mut(&mut self.0)
    }
}

impl PartialEq for ShardMap {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || self.0 == other.0
    }
}

impl Eq for ShardMap {}

impl<'a> IntoIterator for &'a ShardMap {
    type Item = (&'a VShardId, &'a (GroupId, MapEpoch));
    type IntoIter = std::collections::btree_map::Iter<'a, VShardId, (GroupId, MapEpoch)>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<const N: usize> From<[(VShardId, (GroupId, MapEpoch)); N]> for ShardMap {
    fn from(entries: [(VShardId, (GroupId, MapEpoch)); N]) -> Self {
        Self(Arc::new(BTreeMap::from(entries)))
    }
}

/// Everything a router needs to know about one DC.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ClusterView {
    /// vshard -> (group, entry epoch).
    pub map: ShardMap,
    /// group -> members.
    pub groups: BTreeMap<GroupId, GroupMembers>,
    /// node -> engine peer address.
    pub peers: BTreeMap<NodeId, String>,
    /// node -> engine client address.
    pub clients: BTreeMap<NodeId, String>,
    /// node -> helper admin address.
    pub helpers: BTreeMap<NodeId, String>,
    /// node -> the lease of its helper's last registration. It stays when that
    /// ends: another one tells that the helper was back since.
    pub leases: BTreeMap<NodeId, String>,
    /// Read-only engines: they hold read replicas only (the value is empty).
    pub readers: BTreeMap<NodeId, String>,
    /// Engines whose disk is filling up: `SPACE_LOW` or `SPACE_STOP`.
    pub space: BTreeMap<NodeId, String>,
    /// Engines an operator empties (the value is empty).
    pub drains: BTreeMap<NodeId, String>,
    /// How long, in ms, the groups of a 1-voter engine wait for a missing
    /// helper before they are restored elsewhere, as that helper recorded it.
    pub fences: BTreeMap<NodeId, String>,
    /// The voters per group each engine runs with, as it told its helper.
    pub runs_with: BTreeMap<NodeId, Voters>,
    /// Restores of groups that lost their voters, by the old group.
    pub restores: BTreeMap<GroupId, RestoreRecord>,
    /// Rescues an operator asked for, not done yet.
    pub rescues: BTreeMap<GroupId, Rescue>,
    /// Keys that cannot be read ([`EtcdKeys::expected`]), with their values. The
    /// planner raises an alarm for each: nobody else can act on one.
    pub unreadable: BTreeMap<String, String>,
}

impl ClusterView {
    /// Map version: the highest entry epoch.
    pub fn epoch(&self) -> MapEpoch {
        self.map.values().map(|(_, e)| *e).max().unwrap_or_default()
    }

    /// The group that owns a vshard.
    pub fn group_of(&self, v: VShardId) -> Option<GroupId> {
        self.map.get(&v).map(|(g, _)| *g)
    }

    /// Voters of a group (empty if unknown).
    pub fn voters(&self, g: GroupId) -> &[NodeId] {
        self.groups.get(&g).map(|m| m.voters.as_slice()).unwrap_or(&[])
    }

    /// Read replicas of a group: its learners on read-only engines of its
    /// own DC (empty if none or unknown).
    pub fn replicas(&self, g: GroupId) -> impl Iterator<Item = NodeId> + '_ {
        self.learners_here(g).filter(|n| self.read_only(*n))
    }

    /// Copies of a group on their way to other engines for voters of its DC.
    pub fn incoming(&self, g: GroupId) -> impl Iterator<Item = NodeId> + '_ {
        self.learners_here(g).filter(|n| !self.read_only(*n))
    }

    fn learners_here(&self, g: GroupId) -> impl Iterator<Item = NodeId> + '_ {
        self.groups.get(&g).into_iter().flat_map(move |m| m.learners.iter().copied().filter(move |n| n.dc() == g.dc()))
    }

    /// True if `n` is a read-only engine.
    pub fn read_only(&self, n: NodeId) -> bool {
        self.readers.contains_key(&n)
    }

    /// True if the disk of `n` is filling up.
    pub fn filling(&self, n: NodeId) -> bool {
        self.space.contains_key(&n)
    }

    /// True if an operator empties `n`.
    pub fn drained(&self, n: NodeId) -> bool {
        self.drains.contains_key(&n)
    }

    /// How long after the helper of `n` went missing its engine surely serves
    /// no group of one voter any more, in ms; `None`: it may for ever.
    pub fn fenced_after(&self, n: NodeId) -> Option<u64> {
        self.fences.get(&n)?.parse().ok().filter(|ms| *ms > 0)
    }

    /// True if nothing new is placed on `n`: its disk is filling up, or it is
    /// emptied.
    pub fn closed(&self, n: NodeId) -> bool {
        self.filling(n) || self.drained(n)
    }

    /// The group that is `g` now: `g`, or the last one of its restores (each has a
    /// higher id, [`EtcdKeys::parse_group`]).
    pub fn restored_as(&self, mut g: GroupId) -> GroupId {
        while let Some(to) = self.groups.get(&g).and_then(|m| m.restored) {
            g = to;
        }
        g
    }

    /// Voters per group in this DC: what its engines for voters run with. An
    /// error where they differ, which is so while a cluster gets from one voter
    /// to three (docs/DESIGN.md, "From one voter to three"); `None`: none told
    /// yet. Engines without a helper do not count.
    pub fn voters_per_group(&self) -> Result<Option<Voters>, String> {
        let running = || self.runs_with.iter().filter(|(n, _)| self.helpers.contains_key(n) && !self.read_only(**n));
        let with = |voters| running().filter(move |(_, v)| **v == voters).map(|(n, _)| n.0.to_string()).collect::<Vec<_>>();
        let (one, three) = (with(Voters::ONE), with(Voters::THREE));
        match (one.is_empty(), three.is_empty()) {
            (true, true) => Ok(None),
            (false, true) => Ok(Some(Voters::ONE)),
            (true, false) => Ok(Some(Voters::THREE)),
            _ => Err(format!("the engines [{}] run voters = 1 and [{}] voters = 3: set voters = 3 on every engine and restart one after the other", one.join(", "), three.join(", "))),
        }
    }

    /// True if the disk of `n` is as good as full.
    pub fn disk_full(&self, n: NodeId) -> bool {
        self.space.get(&n).is_some_and(|level| level == SPACE_STOP)
    }

    /// Map entries sorted by vshard, as `ToEngine::Map` wants them.
    pub fn map_entries(&self) -> Vec<(VShardId, GroupId, MapEpoch)> {
        self.map.iter().map(|(v, (g, e))| (*v, *g, *e)).collect()
    }

    /// Apply one etcd key change (`None` = deleted). Returns true if the
    /// view changed. A map key changes only its own vshard's entry (one
    /// tree insert or remove), without decoding the rest of the map. Keys and values
    /// that do not parse are only noted (a bad value keeps the old entry):
    /// a bad entry written by hand must not take routing down.
    pub fn apply(&mut self, keys: &EtcdKeys, key: &str, value: Option<&str>) -> bool {
        let bad = value.filter(|v| keys.expected(key, v).is_some());
        let noted = match bad {
            Some(text) => set(&mut self.unreadable, key.to_string(), Some(text.to_string())),
            None => self.unreadable.remove(key).is_some(),
        };
        self.apply_read(keys, key, value) || noted
    }

    /// `apply` for the tables.
    fn apply_read(&mut self, keys: &EtcdKeys, key: &str, value: Option<&str>) -> bool {
        if let Some(v) = keys.parse_map_key(key) {
            return set_parsed(&mut self.map, v, value, keys::parse_map_value);
        }
        if let Some(g) = keys.parse_group_key(key) {
            return set_parsed(&mut self.groups, g, value, |v| Some(keys.parse_group(key, v)?.1));
        }
        if let Some(g) = keys.parse_restore_key(key) {
            return set_parsed(&mut self.restores, g, value, |v| Some(keys.parse_restore(key, v)?.1));
        }
        if let Some(g) = keys.parse_rescue_key(key) {
            return set_parsed(&mut self.rescues, g, value, keys::parse_rescue_value);
        }
        if let Some(n) = keys::parse_node_key(keys.voters_prefix(), key) {
            return set_parsed(&mut self.runs_with, n, value, keys::parse_voters);
        }
        for (prefix, table) in [
            (keys.peers_prefix(), &mut self.peers),
            (keys.clients_prefix(), &mut self.clients),
            (keys.helpers_prefix(), &mut self.helpers),
            (keys.leases_prefix(), &mut self.leases),
            (keys.readers_prefix(), &mut self.readers),
            (keys.space_prefix(), &mut self.space),
            (keys.drains_prefix(), &mut self.drains),
            (keys.fences_prefix(), &mut self.fences),
        ] {
            if let Some(n) = keys::parse_node_key(prefix, key) {
                return set(table, n, value.map(str::to_string));
            }
        }
        false
    }
}

fn set_parsed<K: Ord, V: PartialEq>(table: &mut BTreeMap<K, V>, key: K, value: Option<&str>, parse: impl FnOnce(&str) -> Option<V>) -> bool {
    match value {
        None => table.remove(&key).is_some(),
        Some(text) => match parse(text) {
            Some(v) => set(table, key, Some(v)),
            None => false,
        },
    }
}

fn set<K: Ord, V: PartialEq>(table: &mut BTreeMap<K, V>, key: K, value: Option<V>) -> bool {
    match value {
        Some(v) => {
            if table.get(&key) == Some(&v) {
                false
            } else {
                table.insert(key, v);
                true
            }
        }
        None => table.remove(&key).is_some(),
    }
}

/// A view that never changes (tests, simulation, benchmarks against a
/// fixed cluster). Keep the sender to publish updates by hand.
pub fn static_view(view: ClusterView) -> (watch::Sender<Arc<ClusterView>>, watch::Receiver<Arc<ClusterView>>) {
    watch::channel(Arc::new(view))
}

/// How often a view asks its etcd server for a sign of life, and how long
/// it waits for each answer.
const CHECK: Duration = Duration::from_secs(5);

/// A client of etcd whose calls end: a server that went away without a
/// word (power, network) is an error, never a wait without end.
pub async fn connect_etcd(endpoints: &[String]) -> Result<etcd_client::Client, Box<etcd_client::Error>> {
    // etcd refuses pings that come more often than every 5 s, and any on a
    // connection without a call.
    let options = etcd_client::ConnectOptions::new()
        .with_connect_timeout(Duration::from_secs(3))
        .with_timeout(Duration::from_secs(10))
        .with_keep_alive(Duration::from_secs(10), Duration::from_secs(5))
        .with_keep_alive_while_idle(false);
    Ok(etcd_client::Client::connect(endpoints, Some(options)).await?)
}

/// Records asked for at once by [`read_prefix`]: with 1 KiB each, far more than
/// any has, an answer is still within what the client takes (4 MiB).
const PAGE: i64 = 4_096;

/// True if `header` belongs to a different or rolled-back etcd store than the
/// one last read at `(revision, cluster_id)`.
fn store_changed(header: &etcd_client::ResponseHeader, revision: i64, cluster_id: u64) -> bool {
    header.cluster_id() != cluster_id || header.revision() < revision
}

/// Hand every record under `prefix` (not empty) to `each`, in the order of the
/// keys, all as of one revision, which is returned. Read in pages: the records
/// of a large DC are more than the client takes in one answer. If etcd forgets
/// the revision or changes cluster meanwhile, that is an error, and the read
/// starts over.
pub async fn read_prefix(client: &etcd_client::Client, prefix: &str, each: impl FnMut(&str, &str)) -> Result<i64, Box<etcd_client::Error>> {
    read_prefix_at(client, prefix, each).await.map(|(revision, _)| revision)
}

/// Like [`read_prefix`], returning `(revision, cluster_id)` of the snapshot.
async fn read_prefix_at(
    client: &etcd_client::Client,
    prefix: &str,
    mut each: impl FnMut(&str, &str),
) -> Result<(i64, u64), Box<etcd_client::Error>> {
    // The first key after all that begin with `prefix`.
    let mut end = prefix.as_bytes().to_vec();
    if let Some(last) = end.last_mut() {
        *last += 1;
    }
    let (mut kv, mut from, mut at) = (client.kv_client(), prefix.as_bytes().to_vec(), None);
    loop {
        let revision = at.map_or(0, |(r, _)| r);
        let page = etcd_client::GetOptions::new().with_range(end.clone()).with_limit(PAGE).with_revision(revision);
        let resp = kv.get(from, Some(page)).await?;
        if let Some(h) = resp.header() {
            match at {
                None => at = Some((h.revision(), h.cluster_id())),
                Some((rev, cid)) if store_changed(h, rev, cid) => {
                    return Err(Box::new(etcd_client::Error::EndpointError("etcd store changed during read".into())));
                }
                _ => {}
            }
        }
        for kv in resp.kvs() {
            if let (Ok(k), Ok(v)) = (kv.key_str(), kv.value_str()) {
                each(k, v);
            }
        }
        match resp.kvs().last() {
            Some(last) if resp.more() => from = [last.key(), b"\0"].concat(),
            _ => return Ok(at.unwrap_or((0, 0))),
        }
    }
}

/// Start a background task that keeps a view in sync with a DC's etcd.
/// The receiver starts empty and is updated on every change. The task
/// follows one server at a time; when that one fails, falls silent or has
/// no majority behind it, the task goes on at the next one, trying each
/// about every `retry`.
pub fn spawn_etcd_view(endpoints: Vec<String>, keys: EtcdKeys, retry: Duration) -> watch::Receiver<Arc<ClusterView>> {
    let (tx, rx) = watch::channel(Arc::new(ClusterView::default()));
    // Many views share one etcd: each starts at a server of its own choice.
    let first = std::hash::BuildHasher::hash_one(&std::hash::RandomState::new(), 0) as usize % endpoints.len().max(1);
    tokio::spawn(async move { keep(&endpoints, first, &keys, retry, CHECK, &tx).await });
    rx
}

/// Follow etcd until nobody reads the view, at the server `at` of
/// `endpoints` and, each time one fails, at the next.
async fn keep(endpoints: &[String], mut at: usize, keys: &EtcdKeys, retry: Duration, check: Duration, tx: &watch::Sender<Arc<ClusterView>>) {
    let mut read = None;
    while let Some(endpoint) = endpoints.get(at % endpoints.len().max(1)) {
        if let Err(e) = follow(endpoint, keys, check, &mut read, tx).await {
            eprintln!("etcd view: {endpoint}: {e}; going on at the next server");
            at += 1;
        }
        if tx.is_closed() {
            return;
        }
        tokio::time::sleep(retry / endpoints.len() as u32).await;
    }
}

/// `call`'s answer, or an error if there is none after `limit`.
async fn within<T>(limit: Duration, call: impl Future<Output = Result<T, etcd_client::Error>>) -> Result<T, String> {
    match tokio::time::timeout(limit, call).await {
        Ok(r) => r.map_err(|e| e.to_string()),
        Err(_) => Err(format!("no answer within {limit:?}")),
    }
}

/// Ask `client` for the store's current header (a quorum read) and return
/// true if the store changed cluster or rolled back since `(revision, cluster_id)`.
async fn store_reset(
    client: &mut etcd_client::Client,
    key: &str,
    check: Duration,
    revision: i64,
    cluster_id: u64,
) -> Result<bool, String> {
    let count = etcd_client::GetOptions::new().with_count_only();
    let resp = within(check, client.get(key, Some(count))).await?;
    Ok(resp.header().is_some_and(|h| store_changed(h, revision, cluster_id)))
}

/// Follow the keys at one server until it fails, nobody reads the view, or
/// everything is to be read again. `read` is the view as of the revision
/// and cluster id beside it, kept from server to server; `None`: everything
/// is read first.
///
/// The watch alone does not tell a quiet etcd from a server that is gone,
/// or that is cut off from the others and hears of no change. So every
/// `check` the same server answers a read, which takes a majority.
async fn follow(
    endpoint: &str,
    keys: &EtcdKeys,
    check: Duration,
    read: &mut Option<(ClusterView, i64, u64)>,
    tx: &watch::Sender<Arc<ClusterView>>,
) -> Result<(), String> {
    use etcd_client::WatchOptions;
    let mut client = connect_etcd(&[endpoint.to_string()]).await.map_err(|e| e.to_string())?;
    if let Some((revision, cluster_id)) = read.as_ref().map(|(_, r, c)| (*r, *c)) {
        if store_reset(&mut client, keys.root(), check, revision, cluster_id).await? {
            *read = None;
        }
    }
    if read.is_none() {
        let mut view = ClusterView::default();
        let (revision, cluster_id) = read_prefix_at(&client, keys.root(), |k, v| {
            view.apply(keys, k, Some(v));
        })
        .await
        .map_err(|e| e.to_string())?;
        tx.send_replace(Arc::new(view.clone()));
        *read = Some((view, revision, cluster_id));
    }
    let Some((view, revision, cluster_id)) = read.as_mut() else { return Ok(()) };
    let options = WatchOptions::new().with_prefix().with_start_revision(*revision + 1);
    // `_watcher` must stay alive: dropping it ends the watch.
    let (_watcher, mut stream) = within(check, client.watch(keys.root(), Some(options))).await?;
    let mut next_check = tokio::time::Instant::now() + check;
    loop {
        let resp = tokio::select! {
            resp = stream.message() => resp.map_err(|e| e.to_string())?,
            () = tokio::time::sleep_until(next_check) => {
                if tx.is_closed() {
                    return Ok(());
                }
                // A store put back from a backup: nothing read holds.
                if store_reset(&mut client, keys.root(), check, *revision, *cluster_id).await? {
                    *read = None;
                    return Ok(());
                }
                next_check = tokio::time::Instant::now() + check;
                continue;
            }
        };
        let Some(resp) = resp else { return Err("the watch ended".into()) };
        if resp.canceled() || resp.header().is_some_and(|h| store_changed(h, *revision, *cluster_id)) {
            // The changes since `revision` are compacted away, or the store
            // was put back from a backup.
            *read = None;
            return Ok(());
        }
        let mut changed = false;
        for event in resp.events() {
            let Some(kv) = event.kv() else { continue };
            *revision = kv.mod_revision().max(*revision);
            let Ok(key) = kv.key_str() else { continue };
            // A delete event carries a tombstone with version 0; a put always
            // has version >= 1. Reading the version avoids `event_type()`,
            // which panics on an unknown event type.
            let deleted = kv.version() == 0;
            if deleted {
                changed |= view.apply(keys, key, None);
            } else if let Ok(value) = kv.value_str() {
                changed |= view.apply(keys, key, Some(value));
            }
        }
        if changed {
            tx.send_replace(Arc::new(view.clone()));
        }
        if tx.is_closed() {
            return Ok(());
        }
    }
}

#[cfg(test)]
#[path = "view_etcd_tests.rs"]
mod etcd_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::LazyLock;

    static K: LazyLock<EtcdKeys> = LazyLock::new(EtcdKeys::default);

    fn put_entry(v: &mut ClusterView, vshard: u16, g: u64, e: u64) -> bool {
        v.apply(&K, &K.map_key(VShardId(vshard)), Some(&keys::map_value(GroupId(g), MapEpoch(e))))
    }

    #[test]
    fn apply_map_groups_and_addresses() {
        let mut v = ClusterView::default();
        assert!(put_entry(&mut v, 3, 1, 4));
        assert!(!put_entry(&mut v, 3, 1, 4), "same value is no change");
        assert_eq!(v.group_of(VShardId(3)), Some(GroupId(1)));
        assert_eq!(v.epoch(), MapEpoch(4));
        assert!(v.apply(&K, "/plinth/groups/1", Some("voters=1,2,3;learners=")));
        assert_eq!(v.voters(GroupId(1)), &[NodeId(1), NodeId(2), NodeId(3)]);
        assert!(v.voters(GroupId(9)).is_empty());
        assert!(v.apply(&K, "/plinth/clients/2", Some("127.0.0.2:7000")));
        assert!(v.apply(&K, "/plinth/peers/2", Some("127.0.0.2:7001")));
        assert!(v.apply(&K, "/plinth/helpers/2", Some("127.0.0.1:7100")));
        assert_eq!(v.clients.get(&NodeId(2)).map(String::as_str), Some("127.0.0.2:7000"));
        assert_eq!(v.map_entries(), vec![(VShardId(3), GroupId(1), MapEpoch(4))]);
        assert!(v.apply(&K, &K.map_key(VShardId(3)), None));
        assert!(!v.apply(&K, &K.map_key(VShardId(3)), None));
        assert_eq!(v.group_of(VShardId(3)), None);
        assert_eq!(v.epoch(), MapEpoch(0));
    }

    #[test]
    fn read_replicas_are_learners_of_the_groups_dc_and_readers_are_read_only() {
        let dc = |d: u16, n: u64| GroupId::in_dc(plinth_core::DcId(d), n).expect("id").0;
        let mut v = ClusterView::default();
        let g = GroupId(dc(1, 5));
        let value = format!("voters={},{},{};learners={},{}", dc(1, 1), dc(1, 2), dc(1, 3), dc(1, 4), dc(2, 9));
        assert!(v.apply(&K, &format!("/plinth/groups/{}", g.0), Some(&value)));
        let (replicas, incoming) = (|v: &ClusterView| v.replicas(g).collect::<Vec<_>>(), |v: &ClusterView| v.incoming(g).collect::<Vec<_>>());
        assert_eq!((replicas(&v), incoming(&v)), (vec![], vec![NodeId(dc(1, 4))]), "the other DC's learner is a standby");
        assert_eq!(v.replicas(GroupId(dc(1, 6))).count() + v.incoming(GroupId(dc(1, 6))).count(), 0);
        assert!(v.apply(&K, &format!("/plinth/readers/{}", dc(1, 4)), Some("")));
        assert!(v.read_only(NodeId(dc(1, 4))));
        assert!(!v.read_only(NodeId(dc(1, 1))));
        assert_eq!((replicas(&v), incoming(&v)), (vec![NodeId(dc(1, 4))], vec![]));
        assert!(v.apply(&K, &format!("/plinth/readers/{}", dc(1, 4)), None));
        assert!(!v.read_only(NodeId(dc(1, 4))));
    }

    #[test]
    fn an_emptied_engine_gets_nothing_until_its_key_is_gone() {
        let node = NodeId(GroupId::in_dc(plinth_core::DcId(1), 4).expect("id").0);
        let key = format!("{}{}", K.drains_prefix(), node.0);
        let mut v = ClusterView::default();
        assert!(!v.drained(node) && !v.closed(node));
        assert!(v.apply(&K, &key, Some("")));
        assert!(v.drained(node) && v.closed(node) && !v.filling(node));
        assert!(v.apply(&K, &key, None));
        assert!(!v.closed(node));
        assert!(v.apply(&K, &format!("/plinth/space/{}", node.0), Some("low")));
        assert!(v.closed(node) && !v.drained(node));
    }

    #[test]
    fn a_dc_has_the_voters_that_all_its_engines_run_with() {
        let node = |n| NodeId(GroupId::in_dc(plinth_core::DcId(1), n).expect("id").0);
        let mut v = ClusterView::default();
        let set = |v: &mut ClusterView, name: &str, n: u64, value: Option<&str>| assert!(v.apply(&K, &format!("/plinth/{name}/{}", node(n).0), value));
        assert_eq!(v.voters_per_group(), Ok(None));
        for n in 1..=4 {
            set(&mut v, "helpers", n, Some("h:1"));
        }
        assert_eq!(v.voters_per_group(), Ok(None), "none told yet");
        set(&mut v, "voters", 1, Some("1"));
        assert_eq!(v.voters_per_group(), Ok(Some(Voters::ONE)), "the others did not tell");
        set(&mut v, "voters", 2, Some("3"));
        let why = v.voters_per_group().unwrap_err();
        assert!(why.contains(&format!("[{}] run voters = 1 and [{}] voters = 3", node(1).0, node(2).0)), "{why}");
        // An engine without a helper, and one for read replicas, do not count.
        set(&mut v, "helpers", 1, None);
        assert_eq!(v.voters_per_group(), Ok(Some(Voters::THREE)));
        set(&mut v, "helpers", 1, Some("h:1"));
        set(&mut v, "readers", 2, Some(""));
        assert_eq!(v.voters_per_group(), Ok(Some(Voters::ONE)));
        set(&mut v, "voters", 3, Some("2"));
        assert_eq!((v.voters_per_group(), v.unreadable.len()), (Ok(Some(Voters::ONE)), 1), "no such setting");
        set(&mut v, "voters", 1, Some("3"));
        assert_eq!(v.voters_per_group(), Ok(Some(Voters::THREE)));
        set(&mut v, "voters", 1, None);
        assert_eq!(v.voters_per_group(), Ok(None));
    }

    #[test]
    fn an_engine_without_a_readable_fence_record_may_serve_for_ever() {
        let node = NodeId(GroupId::in_dc(plinth_core::DcId(1), 4).expect("id").0);
        let key = format!("/plinth/fences/{}", node.0);
        let mut v = ClusterView::default();
        assert_eq!(v.fenced_after(node), None);
        for (value, after) in [("30000", Some(30_000)), ("0", None), ("soon", None)] {
            assert!(v.apply(&K, &key, Some(value)));
            assert_eq!(v.fenced_after(node), after, "{value}");
        }
        assert!(v.apply(&K, &key, None));
        assert_eq!(v, ClusterView::default());
    }

    #[test]
    fn an_engine_whose_disk_fills_up_is_known_until_its_key_is_gone() {
        let node = NodeId(GroupId::in_dc(plinth_core::DcId(1), 4).expect("id").0);
        let key = format!("/plinth/space/{}", node.0);
        let mut v = ClusterView::default();
        assert!(!v.filling(node));
        assert!(v.apply(&K, &key, Some("low")));
        assert!(v.filling(node) && !v.disk_full(node));
        assert!(v.apply(&K, &key, Some("stop")));
        assert!(v.disk_full(node));
        assert!(!v.apply(&K, &key, Some("stop")), "no change");
        assert!(v.filling(node));
        assert!(v.apply(&K, &key, None));
        assert!(!v.filling(node));
    }

    #[test]
    fn unrelated_view_changes_share_the_map_and_a_move_preserves_old_readers() {
        let v = VShardId(3);
        let mut current = ClusterView::default();
        assert!(put_entry(&mut current, v.0, 5, 1));
        let before = current.clone();
        assert!(current.apply(&K, "/plinth/clients/2", Some("127.0.0.2:7000")));
        assert!(std::ptr::eq(&before.map[&v], &current.map[&v]), "address changes copied the map");
        assert!(put_entry(&mut current, v.0, 6, 2));
        assert_eq!(before.group_of(v), Some(GroupId(5)));
        assert_eq!(current.group_of(v), Some(GroupId(6)));
        assert_eq!((before.epoch(), current.epoch()), (MapEpoch(1), MapEpoch(2)));
        let after = current.clone();
        assert!(current.apply(&K, &K.map_key(v), None));
        assert_eq!(after.group_of(v), Some(GroupId(6)));
        assert_eq!(current.group_of(v), None);
    }

    #[test]
    fn a_map_key_changes_only_its_own_vshard() {
        let mut v = ClusterView::default();
        for vshard in 0..100 {
            put_entry(&mut v, vshard, 1, 1);
        }
        assert!(put_entry(&mut v, 50, 2, 2), "the move of vshard 50");
        assert_eq!(v.group_of(VShardId(50)), Some(GroupId(2)));
        assert_eq!(v.map.len(), 100);
        assert!(v.map.iter().filter(|(k, _)| k.0 != 50).all(|(_, e)| *e == (GroupId(1), MapEpoch(1))));
        assert_eq!(v.epoch(), MapEpoch(2));
        // Deleting one key drops only that entry.
        assert!(v.apply(&K, &K.map_key(VShardId(7)), None));
        assert_eq!(v.map.len(), 99);
    }

    /// A person wrote that a group goes on as itself, or as an earlier one: that
    /// leads nowhere, and whoever follows it comes to an end.
    #[test]
    fn a_circle_of_restores_ends() {
        for records in [vec![(5, 5)], vec![(5, 7), (7, 5)]] {
            let mut v = ClusterView::default();
            for (g, to) in &records {
                v.apply(&K, &K.group_key(GroupId(*g)), Some(&format!("voters=;learners=;restored={to}")));
            }
            let (tx, rx) = std::sync::mpsc::channel();
            let last = GroupId(records.last().unwrap().0);
            std::thread::spawn(move || tx.send(v.restored_as(GroupId(5))));
            assert_eq!(rx.recv_timeout(Duration::from_secs(5)), Ok(last), "{records:?}");
        }
    }

    #[test]
    fn apply_only_notes_garbage() {
        let mut v = ClusterView::default();
        assert!(!v.apply(&K, "/plinth/map", Some("1:4")), "the old single-value key is not a map key");
        assert!(!v.apply(&K, "/plinth/other/1", Some("x")), "not one of these keys");
        let bad = [
            ("/plinth/map/00003", "junk"),
            ("/plinth/map/3", "1:4"),
            ("/plinth/map/16384", "1:4"),
            ("/plinth/groups/1", "nope"),
            ("/plinth/groups/2", "voters=;learners=;restored=2"),
            ("/plinth/groups/x", "voters=1;learners="),
            ("/plinth/restores/1", "to=2"),
            ("/plinth/restores/2", "to=1;node=1;gone=2;at=0"),
            ("/plinth/rescues/1", "3"),
            ("/plinth/moves/v1", "from=1"),
            ("/plinth/left/v1", "to=2;epoch=3"),
            ("/plinth/drains/x", ""),
            ("/plinth/disks/", "7"),
            ("/plinth/voters/1", "2"),
        ];
        for (key, value) in bad {
            assert!(v.apply(&K, key, Some(value)), "{key}: news");
            assert!(!v.apply(&K, key, Some(value)), "{key}: no news");
            assert!(K.expected(key, value).is_some(), "{key}");
        }
        let noted = bad.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        assert_eq!(v, ClusterView { unreadable: noted, ..ClusterView::default() }, "nothing else comes of it");
        // Put right or deleted, it is noted no more.
        assert!(v.apply(&K, "/plinth/groups/1", Some("voters=1;learners=")));
        for (key, _) in bad {
            assert!(v.apply(&K, key, None), "{key}");
        }
        assert_eq!(v, ClusterView::default());
    }

    #[test]
    fn a_bad_value_keeps_the_entry_until_the_next_good_one() {
        // A corrupted write must not drop routing for the vshard. Stale
        // entries are corrected by `Moved` and the next write.
        let mut v = ClusterView::default();
        put_entry(&mut v, 1, 2, 2);
        for bad in ["garbage", "3:0", "03:3", ""] {
            assert!(v.apply(&K, &K.map_key(VShardId(1)), Some(bad)), "{bad}");
            assert_eq!(v.group_of(VShardId(1)), Some(GroupId(2)), "{bad}");
            assert_eq!(v.unreadable[&K.map_key(VShardId(1))], bad);
        }
        assert!(put_entry(&mut v, 1, 3, 3));
        assert_eq!(v.group_of(VShardId(1)), Some(GroupId(3)));
        assert!(v.unreadable.is_empty());
    }

    #[test]
    fn a_bad_group_or_metadata_value_keeps_the_old_entry() {
        let mut v = ClusterView::default();
        let gkey = K.group_key(GroupId(1));
        assert!(v.apply(&K, &gkey, Some("voters=1,2,3;learners=7")));
        for bad in ["voters=1,2,3;learner=4", "voters=1,x", "nope", "", "voters=;learners=;restored=1"] {
            assert!(v.apply(&K, &gkey, Some(bad)), "{bad:?}");
            assert_eq!(v.voters(GroupId(1)), &[NodeId(1), NodeId(2), NodeId(3)], "{bad:?}");
            assert_eq!(v.groups[&GroupId(1)].learners, vec![NodeId(7)], "{bad:?}");
            assert_eq!(v.unreadable.get(&gkey).map(String::as_str), Some(bad), "{bad:?}");
        }
        // A valid update replaces the kept entry and clears `unreadable`.
        assert!(v.apply(&K, &gkey, Some("voters=1,2,4;learners=")));
        assert_eq!(v.voters(GroupId(1)), &[NodeId(1), NodeId(2), NodeId(4)]);
        assert!(!v.unreadable.contains_key(&gkey));
        // Deleting the key still removes the entry.
        assert!(v.apply(&K, &gkey, None));
        assert!(v.voters(GroupId(1)).is_empty());

        // Same keep-old-entry behavior for restores, rescues, and voters.
        let rkey = K.restore_key(GroupId(1));
        assert!(v.apply(&K, &rkey, Some("to=5;node=4;gone=1;at=9")));
        assert!(v.apply(&K, &rkey, Some("to=5")));
        assert_eq!(v.restores.get(&GroupId(1)).map(|r| r.to), Some(GroupId(5)));
        assert_eq!(v.unreadable.get(&rkey).map(String::as_str), Some("to=5"));

        let qkey = K.rescue_key(GroupId(1));
        assert!(v.apply(&K, &qkey, Some("node=3")));
        assert!(v.apply(&K, &qkey, Some("3")));
        assert_eq!(v.rescues.get(&GroupId(1)).map(|r| r.node), Some(NodeId(3)));
        assert_eq!(v.unreadable.get(&qkey).map(String::as_str), Some("3"));

        let vkey = keys::node_key(K.voters_prefix(), NodeId(2));
        assert!(v.apply(&K, &vkey, Some("3")));
        assert!(v.apply(&K, &vkey, Some("2")));
        assert_eq!(v.runs_with.get(&NodeId(2)), Some(&Voters::THREE));
        assert_eq!(v.unreadable.get(&vkey).map(String::as_str), Some("2"));
    }
}
