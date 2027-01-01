//! The helper process (one per engine process) and the admin
//! tool's building blocks.
//!
//! The engine never talks to etcd or S3: the helper does, and tells the
//! engine what it learned over the loopback control connection
//! (`core::control`). The helper:
//! - registers the engine's addresses and keeps the engine's maps, group
//!   members and peer addresses of every DC current (the other DCs' etcd
//!   are only read);
//! - uploads snapshot deltas, warm segments and exports to the home and
//!   backup S3, verifies them and reports `Verified` per DC;
//! - fetches objects the engine asks for;
//! - merges snapshot deltas into bases off the engine;
//! - builds the leader's key blocks (reindex jobs);
//! - keeps keepers' and learners' local copies of their groups' objects;
//! - removes local warm segments once archived and covered by blocks or
//!   past the warm window, and dead block files (GC; S3 keeps those);
//! - deletes old snapshots and move exports from S3;
//! - serves admin requests (moves) for the admin CLI.
//!
//! IO-free decisions live in [`core`]; IO jobs in [`jobs`]; etcd and S3 are
//! behind the [`coord::Coord`] and [`store::ObjectStore`] traits.

#![forbid(unsafe_code)]

pub mod cluster;
pub mod config;
pub mod coord;
mod disk;
pub mod discovery;
pub mod core;
mod fence;
pub mod files;
pub mod heal;
pub mod homemove;
pub mod jobs;
pub mod link;
pub mod mover;
pub mod planner;
pub mod proto;
pub mod remote;
pub mod restore;
mod space;
pub mod store;
/// Internals for the tests of engine crates (feature `testkit`): not a
/// stable API.
#[cfg(feature = "testkit")]
#[doc(hidden)]
pub mod testkit {
    use std::sync::{Mutex, MutexGuard};

    /// `body` as a sealed segment file.
    pub fn sealed(body: &[u8]) -> Vec<u8> {
        crate::files::sealed(body)
    }

    /// Lock `m`, through a poisoned lock too.
    pub fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
        crate::store::lock(m)
    }
}

// Readers of untrusted bytes, for `cargo fuzz` and tests.
#[cfg(any(test, fuzzing))]
#[doc(hidden)]
pub mod fuzz;

use crate::config::HelperConfig;
use crate::coord::{Coord, EtcdCoord};
use crate::core::{Action, Core, CoreEvent};
use crate::fence::Engine;
use crate::jobs::Backoff;
use crate::store::{ObjectStore, S3Store};
use plinth_directory::keys::{node_key, EtcdKeys};
use plinth_core::control::{GroupStatus, Role, ToEngine};
use plinth_core::engine::EngineFiles;
use plinth_core::GroupId;
use std::collections::BTreeSet;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch, Semaphore};

/// Events waiting for the core at most (engine messages, job results).
const EVENTS_MAX: usize = 65_536;
/// Messages waiting for the engine link at most.
const OUTGOING_MAX: usize = 65_536;
/// Seconds a dead helper stays registered (its entry's etcd lease).
const HELPER_LEASE_SECS: i64 = 10;
/// How long one try to enroll at etcd may take, and the pause after it.
const ENROLL_TRY: Duration = Duration::from_secs(5);
const ENROLL_PAUSE: Duration = Duration::from_secs(1);
/// How long one look for a move's record may take (`Action::FindMove`).
const FIND_MOVE_MAX: Duration = Duration::from_secs(1);
/// Every this many tries say what is waited for.
const ENROLL_LOG_EVERY: u32 = 30;

/// How often the home store is asked only to see that it answers.
const ASK_STORE_EVERY: Duration = Duration::from_secs(30);

/// Note when the home `store` last answered (`link::Fence::in_touch`): with a
/// key that expired, or a port that is closed, nothing of this engine is stored,
/// and another one can do better.
async fn ask_store<S: ObjectStore>(store: Arc<S>, answered: watch::Sender<Option<tokio::time::Instant>>) {
    while !answered.is_closed() {
        let began = tokio::time::Instant::now();
        match tokio::time::timeout(ASK_STORE_EVERY, store.list("snap/", None, 1)).await {
            Ok(Ok(_)) => _ = answered.send_replace(Some(began)),
            Ok(Err(e)) => eprintln!("plinth-helper: ALARM: the S3 store fails: {e}"),
            Err(_) => eprintln!("plinth-helper: ALARM: the S3 store does not answer"),
        }
        tokio::time::sleep(ASK_STORE_EVERY).await;
    }
}

/// How often a helper checks its DC's discovery entry.
const PUBLISH_EVERY: Duration = Duration::from_secs(10);
/// How often it says that another helper of the DC has other settings.
const DIFFERS_EVERY: Duration = Duration::from_secs(60);

/// Keep this DC's discovery entry current: its front doors from its own
/// view, its S3 and feed relay. Every helper of the DC does it, by
/// compare-and-swap, so a lost race is simply retried next round. A view not
/// read from etcd yet does not name this helper, and would show no door.
/// The S3 and the relay are settings, the same on every helper of the DC. If
/// they are not, the helper that was started last has its own in the entry
/// (`discovery::publish`), and the others say so.
async fn publish_entry<C: Coord>(found: Arc<discovery::Discovery<C>>, cfg: HelperConfig, mut view: watch::Receiver<Arc<plinth_directory::ClusterView>>) {
    let Some(d) = cfg.discovery.clone() else { return };
    let key = discovery::dc_key(&found.root, cfg.dc);
    let started = store::unix_ms().unwrap_or(0);
    let mut alarmed: Option<Instant> = None;
    loop {
        let v = view.borrow_and_update().clone();
        if v.helpers.contains_key(&cfg.node) {
            let entry = discovery::DcEntry { claim: d.claim.clone(), doors: discovery::doors_of(&v.peers, &v.helpers), set_by: started, s3: Some(cfg.home_s3.clone()), feed_relay: d.feed_relay.clone() };
            match discovery::publish(&found.coord, &key, entry, store::unix_ms().unwrap_or(0)).await {
                Ok(discovery::Published::Claimed(other)) => eprintln!("plinth-helper: DC {} is claimed by {other:?} in discovery: not published", cfg.dc.0),
                Ok(discovery::Published::Raced) => {}
                Ok(discovery::Published::Differs(what)) => {
                    if alarmed.is_none_or(|at| at.elapsed() >= DIFFERS_EVERY) {
                        eprintln!("plinth-helper: ALARM: {what}: give every helper of DC {} the same setting", cfg.dc.0);
                        alarmed = Some(Instant::now());
                    }
                }
                Ok(discovery::Published::Written | discovery::Published::Same) => {}
                Err(e) => eprintln!("plinth-helper: discovery publish: {e}"),
            }
        }
        let _ = tokio::time::timeout(PUBLISH_EVERY, view.changed()).await;
    }
}

/// Let this process have as many files open as it may: the usual limit at
/// start, 1,024, is a fraction of that, and every request to a store and every
/// file of a merge is one.
pub fn raise_fd_limit() {
    use rustix::process::{getrlimit, setrlimit, Resource, Rlimit};
    let limit = getrlimit(Resource::Nofile);
    if let Err(e) = setrlimit(Resource::Nofile, Rlimit { current: limit.maximum, ..limit }) {
        eprintln!("the limit of open files stays at {:?}: {e}", limit.current);
    }
}

/// Run the helper until a fatal error.
pub async fn run<F: EngineFiles>(cfg: HelperConfig) -> Result<(), String> {
    raise_fd_limit();
    // First what only one helper of an engine can have: a second one ends
    // here, before it touches the files or the registration of the first.
    let _lock = disk::lock(&cfg.data_dir)?;
    let marker = std::path::Path::new(&cfg.data_dir).join(plinth_core::config::FORMAT_FILE);
    match std::fs::File::open(&marker) {
        Ok(file) => {
            use std::io::Read;
            let mut bytes = Vec::new();
            file.take(64).read_to_end(&mut bytes).map_err(|e| e.to_string())?;
            if bytes != plinth_core::config::DATA_FORMAT {
                return Err(format!("{}: incompatible data format", marker.display()));
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            // The engine publishes the marker. It may start after us.
            for name in ["log", "snap", "warm", "runs"] {
                let old = std::path::Path::new(&cfg.data_dir).join(name);
                if old.try_exists().map_err(|e| e.to_string())? && !marker.exists()
                    && std::env::var("PLINTH_UPGRADE_FROM").as_deref() != Ok("1.7") {
                    return Err("unversioned data: start the upgraded engine first or confirm PLINTH_UPGRADE_FROM=1.7".into());
                }
            }
        }
        Err(e) => return Err(format!("{}: {e}", marker.display())),
    }
    let listener = tokio::net::TcpListener::bind(&cfg.admin_addr).await.map_err(|e| format!("bind {}: {e}", cfg.admin_addr))?;
    files::reset_tmp(&cfg.data_dir).await.map_err(|e| format!("temp dir in {}: {e}", cfg.data_dir))?;
    let mut stores = vec![Arc::new(S3Store::new(&cfg.home_s3).await?)];
    if let Some(s) = &cfg.backup_s3 {
        stores.push(Arc::new(S3Store::new(s).await?));
    }
    let keys = EtcdKeys::new(F::ETCD_ROOT);
    let etcd = EtcdCoord::connect(&cfg.dc_etcd).await.map_err(|e| e.to_string())?;
    let (began, lease) = enroll(&etcd, &keys, &cfg).await?;
    let (renewed_tx, renewed) = watch::channel(Some(began));
    let mut fence = link::Fence::for_restores(cfg.planner.restore_after_ms, renewed, etcd.clone(), keys.clone());
    let (answered, answers) = watch::channel(None);
    tokio::spawn(ask_store(stores[0].clone(), answered));
    fence.stores = answers;
    let registration = Registration { etcd: etcd.clone(), keys: keys.clone(), cfg: cfg.clone(), lease: Some(lease), engine: fence.engine.clone() };
    tokio::spawn(registration.keep(renewed_tx));
    // This DC's view only: no other DC is watched (docs/SCALE.md).
    let own = plinth_directory::spawn_etcd_view(cfg.dc_etcd.clone(), keys.clone(), Duration::from_secs(1));
    let discovery = match &cfg.discovery {
        Some(d) => {
            let coord = EtcdCoord::connect(&d.etcd).await.map_err(|e| format!("discovery etcd: {e}"))?;
            let found = Arc::new(discovery::Discovery::new(coord, d.root.clone(), d.memory_mib));
            tokio::spawn(publish_entry(found.clone(), cfg.clone(), own.clone()));
            Some(found)
        }
        None => None,
    };
    let members = Arc::new(cluster::HelperCluster::new(own.clone(), Duration::from_millis(cfg.planner.step_timeout_ms)));
    let views = link::merge_views(vec![(cfg.dc, own.clone())]);

    let (events_tx, mut events_rx) = mpsc::channel::<CoreEvent>(EVENTS_MAX);
    let (out_tx, out_rx) = mpsc::channel::<ToEngine>(OUTGOING_MAX);
    let marks = space::Marks { low_pct: cfg.disk_low_pct, stop_pct: cfg.disk_stop_pct };
    let (space_tx, space) = watch::channel(marks.first(&cfg.data_dir));
    tokio::spawn(space::watch(cfg.data_dir.clone(), marks, space_tx));
    tokio::spawn(space::publish(etcd.clone(), node_key(keys.space_prefix(), cfg.node), space.clone()));
    tokio::spawn(link::run(cfg.engine_control_addr.clone(), cfg.node, views, out_rx, events_tx.clone(), fence, space));

    tokio::spawn(proto::serve(listener, events_tx.clone()));

    let planner = planner(&cfg, &keys, etcd.clone(), own);
    if cfg.planner.enabled {
        tokio::spawn(planner::run(planner));
    } else {
        tokio::spawn(planner::settle_notes(planner));
    }

    // A store that fails or stalls holds only its own slots. Reindex jobs
    // have a pool too.
    let slots = cfg.upload.concurrency.max(1);
    let per_store = |n| Arc::new(stores.iter().map(|_| Semaphore::new(n)).collect::<Vec<_>>());
    let (upload_slots, store_slots, prune_slots) = (per_store(slots), per_store(STORE_JOBS_MAX), per_store(PRUNE_JOBS_MAX));
    let move_slots = per_store(MOVE_UPLOADS_MAX);
    let (status_tx, status_rx) = watch::channel(Vec::<GroupStatus>::new());
    let (kept, left) = (jobs::KeptLists::default(), jobs::LeftGroups::new(KEEPERS));
    spawn_background::<F, _>(&cfg, &stores, upload_slots.clone(), status_rx, kept.clone(), left.clone(), events_tx.clone());

    let store_dcs = stores.iter().map(|s| s.dc()).collect();
    let mut core = Core::new(store_dcs, cfg.upload.queue_max);
    core.wait_for_backup_sweeps();
    let rt = Runtime::<_, F> {
        cfg: Arc::new(cfg),
        stores: Arc::new(stores),
        remote: Arc::new(remote::RemoteStores::new(remote::REMOTE_STORES_MAX)),
        open_remote: |c| Box::pin(async move { S3Store::new(&c).await }),
        discovery,
        events: events_tx,
        out: out_tx,
        statuses: status_tx,
        kept,
        left,
        upload_slots,
        move_slots,
        moving: watch::channel(BTreeSet::new()).0,
        reindex_slots: Arc::new(Semaphore::new(slots)),
        read_slots: jobs::read_slots(),
        merge_slots: Arc::new(Semaphore::new(MERGE_JOBS_MAX)),
        heal_slots: Arc::new(Semaphore::new(HEAL_JOBS_MAX)),
        store_slots,
        prune_slots,
        members,
        moves: (etcd.clone(), keys.clone()),
        files: PhantomData,
    };
    while let Some(ev) = events_rx.recv().await {
        rt.handle(&mut core, ev);
    }
    Err("event channel closed".into())
}

/// This helper's placement planner, which works while it holds the DC's lock.
fn planner(cfg: &HelperConfig, keys: &EtcdKeys, etcd: EtcdCoord, view: watch::Receiver<Arc<plinth_directory::ClusterView>>) -> planner::Driver<cluster::HelperCluster, EtcdCoord> {
    let step_timeout = Duration::from_millis(cfg.planner.step_timeout_ms);
    let mover = mover::Mover { cluster: cluster::HelperCluster::new(view.clone(), step_timeout), map: etcd, keys: keys.clone(), dc: cfg.dc, step_timeout };
    planner::Driver::new(mover, view, cfg.node, cfg.planner.clone())
}

/// Claim the disk and register, once etcd answers. After a power cut of the
/// whole DC the helpers start before etcd has a majority again. A helper that
/// ended then would leave its engine without the addresses of its peers, and
/// a service manager gives up on a process that keeps ending. Returns when
/// the attempt that succeeded began, and the lease.
async fn enroll<K: Coord>(etcd: &K, keys: &EtcdKeys, cfg: &HelperConfig) -> Result<(tokio::time::Instant, i64), String> {
    let mut tries = 0u32;
    loop {
        let began = tokio::time::Instant::now();
        let attempt = async {
            if let Some(line) = disk::claim(etcd, keys, cfg.node, &cfg.data_dir).await? {
                eprintln!("plinth-helper: {line}");
            }
            Ok::<_, disk::ClaimError>(register(etcd, keys, cfg, cfg.planner.restore_after_ms).await?)
        };
        // A step cut short is done over: both only write what is not there.
        let why = match tokio::time::timeout(ENROLL_TRY, attempt).await {
            Ok(Ok(lease)) => return Ok((began, lease)),
            Ok(Err(disk::ClaimError::Disk(why))) => return Err(why),
            Ok(Err(disk::ClaimError::Etcd(e))) => format!("etcd: {e}"),
            Ok(Err(disk::ClaimError::Engine(why))) => why,
            Err(_) => "etcd: no answer".into(),
        };
        if tries % ENROLL_LOG_EVERY == 0 {
            eprintln!("plinth-helper: waiting: {why}");
        }
        tries += 1;
        tokio::time::sleep(ENROLL_PAUSE).await;
    }
}

/// Register the engine's and helper's addresses in the DC's etcd, and how long
/// the engine may serve without this helper (`serves_ms`, 0: for ever), before
/// it hears of that. The
/// helper's entry is leased: it goes away within `HELPER_LEASE_SECS` of the
/// helper dying, so placement stops counting the node. Which lease it was stays
/// there: a planner that waits for this helper sees that it was back meanwhile.
/// The engine's entries stay too (the engine outlives a helper restart).
/// Returns the lease.
async fn register<K: Coord>(etcd: &K, keys: &EtcdKeys, cfg: &HelperConfig, serves_ms: u64) -> Result<i64, coord::CoordError> {
    fence::before(etcd, &node_key(keys.fences_prefix(), cfg.node), serves_ms).await?;
    etcd.put(&node_key(keys.peers_prefix(), cfg.node), &cfg.engine_peer_addr).await?;
    etcd.put(&node_key(keys.clients_prefix(), cfg.node), &cfg.engine_client_addr).await?;
    let reader = node_key(keys.readers_prefix(), cfg.node);
    if cfg.engine_read_only {
        etcd.put(&reader, "").await?;
    } else {
        etcd.delete(&reader).await?;
    }
    let (helper, lease) = (node_key(keys.helpers_prefix(), cfg.node), node_key(keys.leases_prefix(), cfg.node));
    etcd.put_leased(&helper, &cfg.admin_addr, &lease, HELPER_LEASE_SECS).await
}

/// Keeps this helper registered ([`register`]).
struct Registration<K> {
    etcd: K,
    keys: EtcdKeys,
    cfg: HelperConfig,
    /// The lease of the helper's entry; `None`: it is to be written anew.
    lease: Option<i64>,
    /// What is known of the engine (`link::Fence`).
    engine: watch::Sender<Engine>,
}

impl<K: Coord> Registration<K> {
    /// Renew the lease three times per lease life, forever, and record what is
    /// new of the engine at once: one may wait for that before it serves.
    /// `renewed` gets the start of each renewal that found the entry in place: a
    /// planner misses it from then on at the earliest (`link::Fence`).
    async fn keep(mut self, renewed: watch::Sender<Option<tokio::time::Instant>>) {
        let pause = Duration::from_secs(HELPER_LEASE_SECS.unsigned_abs() / 3);
        let mut news = self.engine.subscribe();
        // It may have said something before this ran.
        news.mark_changed();
        let mut next = tokio::time::Instant::now() + pause;
        loop {
            tokio::select! {
                () = tokio::time::sleep_until(next) => {
                    let began = tokio::time::Instant::now();
                    if self.renew().await {
                        renewed.send_replace(Some(began));
                        self.record().await;
                    }
                    next = tokio::time::Instant::now() + pause;
                }
                // It fails only without a sender, and this has one.
                Ok(()) = news.changed() => self.record().await,
            }
        }
    }

    /// One renewal: whether the entry is in place. One that is lost, whatever
    /// took it, is registered anew: nobody else does it, and without it a
    /// planner restores the groups of an engine that works.
    async fn renew(&mut self) -> bool {
        if let Some(lease) = self.lease {
            match self.lost(lease).await {
                Ok(None) => return true,
                Ok(Some(why)) => eprintln!("plinth-helper: ALARM: the registration of node {} in etcd was lost: {why}; registering again", self.cfg.node.0),
                // Not known to be lost: renewed next time.
                Err(e) => {
                    eprintln!("plinth-helper: renewing the registration: {e}");
                    return false;
                }
            }
        }
        // An older etcd may have a record that the engine does not keep to.
        let serves_ms = self.engine.borrow().serves_ms(self.cfg.planner.restore_after_ms);
        fence::learn(&self.engine, |e| e.recorded = false);
        self.lease = match register(&self.etcd, &self.keys, &self.cfg, serves_ms).await {
            Ok(lease) => Some(lease),
            Err(e) => {
                eprintln!("plinth-helper: registering: {e}");
                None
            }
        };
        self.lease.is_some()
    }

    /// Renew `lease`, and why etcd has the helper's entry under it no more;
    /// `None`: it has.
    async fn lost(&self, lease: i64) -> Result<Option<&'static str>, coord::CoordError> {
        if !self.etcd.keep_alive(lease).await? {
            return Ok(Some("its lease ended (this helper stood still or was cut off from etcd for longer than that lives, or etcd was put back from an older copy)"));
        }
        if self.etcd.holds(&self.helper_key(), lease).await? {
            return Ok(None);
        }
        let last = self.etcd.get(&self.lease_key()).await?;
        Ok(Some(match last == Some(lease.to_string()) {
            true => "somebody deleted its key",
            false => "another one took its place (is a second helper of this node running?)",
        }))
    }

    /// Record what is known of the engine: its voters per group, and how long it
    /// serves without this helper once it keeps to that. Anew with each
    /// registration, as etcd may be an older copy since.
    async fn record(&self) {
        let engine = *self.engine.borrow();
        let Some(lease) = self.lease.filter(|_| !engine.recorded) else { return };
        let registration = [(self.helper_key(), Some(self.cfg.admin_addr.clone())), (self.lease_key(), Some(lease.to_string()))];
        let [fence, voters] = [self.keys.fences_prefix(), self.keys.voters_prefix()].map(|prefix| node_key(prefix, self.cfg.node));
        match fence::record(&self.etcd, (&fence, &voters), self.cfg.planner.restore_after_ms, engine, &registration).await {
            // Unless it said something else meanwhile.
            Ok(true) => fence::learn(&self.engine, |e| e.recorded = *e == engine),
            // Lost since: the next renewal sees to it.
            Ok(false) => {}
            Err(e) => eprintln!("plinth-helper: recording what the engine runs with: {e}"),
        }
    }

    fn helper_key(&self) -> String {
        node_key(self.keys.helpers_prefix(), self.cfg.node)
    }

    fn lease_key(&self) -> String {
        node_key(self.keys.leases_prefix(), self.cfg.node)
    }
}

/// The keepers: each of the first ones has the snapshots of its share of the
/// groups, the last one the history of all. A follower trims its log once it has
/// the leader's snapshot, or after a minute without, and one keeper takes many
/// minutes for a thousand groups where S3 is slow. So several look for them, and
/// none waits for the segments of a new member.
const KEEPERS: usize = 17;
const HISTORY_KEEPER: usize = KEEPERS - 1;

/// The passes of keeper `number` over its groups. The engine hears of the files
/// of each group at once.
async fn keep<S: ObjectStore>(
    number: usize,
    mut keeper: jobs::Keeper,
    cfg: HelperConfig,
    home: Arc<S>,
    statuses: watch::Receiver<Vec<GroupStatus>>,
    left: jobs::LeftGroups,
    events: mpsc::Sender<CoreEvent>,
) {
    let (history, data) = (number == HISTORY_KEEPER, cfg.data_dir.as_str());
    let mine = |s: &&GroupStatus| history || s.group.0 % HISTORY_KEEPER as u64 == number as u64;
    loop {
        tokio::time::sleep(Duration::from_millis(cfg.upload.keeper_sync_ms.max(100))).await;
        // First: a group on a list read after this is there again.
        keeper.forget(&left.take(number));
        let list: Vec<GroupStatus> = statuses.borrow().iter().filter(mine).cloned().collect();
        keeper.begin(&list);
        let mut first_err = None;
        for s in &list {
            let synced = match history {
                true => keeper.sync_history(home.as_ref(), data, s).await,
                false => keeper.sync_snapshots(home.as_ref(), data, s).await,
            };
            if let Err(e) = synced {
                first_err.get_or_insert(format!("group {}: {e}", s.group.0));
            }
            // Also after an error: files written before it count.
            tell_changed(&events, keeper.take_changed()).await;
            let gaps = keeper.take_gaps();
            if !gaps.is_empty() {
                let _ = events.send(CoreEvent::Gaps(gaps)).await;
            }
        }
        if let Some(e) = first_err {
            eprintln!("plinth-helper: keeper sync: {e}");
        }
    }
}

/// The start-up upload sweep, the hourly comparison with the stores, keeper
/// downloads, GC (dead block files and the warm archive), the removal of
/// fetched files and the core's tick.
fn spawn_background<F: EngineFiles, S: ObjectStore>(
    cfg: &HelperConfig,
    stores: &[Arc<S>],
    upload_slots: Arc<Vec<Semaphore>>,
    statuses: watch::Receiver<Vec<GroupStatus>>,
    kept: jobs::KeptLists,
    left: jobs::LeftGroups,
    events: mpsc::Sender<CoreEvent>,
) {
    let backoff = backoff(cfg);
    let (disk, uploads, current, tx) = (cfg.data_dir.clone(), upload_slots.clone(), statuses.clone(), events.clone());
    tokio::spawn(async move {
        let Some(slots) = uploads.first() else { return };
        let mut tick = tokio::time::interval(COMPARE_EVERY);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tick.tick().await;
        loop {
            tick.tick().await;
            let hour = std::time::UNIX_EPOCH.elapsed().unwrap_or_default().as_secs() / 3600;
            let groups: Vec<_> = current.borrow().iter().filter(|s| !s.loading).map(|s| s.group).collect();
            for group in groups {
                if tx.is_closed() {
                    return;
                }
                if let Err(e) = heal::scrub::<F>(&disk, group, hour, slots, &tx).await {
                    eprintln!("plinth-helper: checking history of group {}: {e}", group.0);
                }
            }
        }
    });
    // Each store on its own: one that is away holds up no other.
    for (i, store) in stores.iter().cloned().enumerate() {
        let (data, slots, statuses) = (cfg.data_dir.clone(), upload_slots.clone(), statuses.clone());
        tokio::spawn(async move {
            let (Some(slots), mut comparison) = (slots.get(i), heal::Comparison::default()) else { return };
            loop {
                tokio::time::sleep(COMPARE_EVERY).await;
                let groups = statuses.borrow().iter().map(|s| s.group).collect();
                comparison.pass::<F, S>(&store, &data, &groups, std::time::SystemTime::now(), backoff, slots).await;
            }
        });
    }

    // Each store sweeps local files in its own task (warm -> side -> snap/base)
    // so an unreachable backup store never delays the home store's sweep, and
    // non-home stores finish sweeping pre-restart warm/side prerequisites before
    // `Core` releases post-restart snapshots/bases to them.
    for (i, store) in stores.iter().cloned().enumerate() {
        let (data, slots, events) = (cfg.data_dir.clone(), upload_slots.clone(), events.clone());
        tokio::spawn(async move {
            let Some(slot) = slots.get(i) else { return };
            let report = jobs::upload_sweep_report::<F, S>(std::slice::from_ref(&store), &data, backoff, std::slice::from_ref(slot)).await;
            if report.uploaded > 0 {
                eprintln!("plinth-helper: start-up sweep uploaded {} files to store {i}", report.uploaded);
            }
            if i > 0 {
                let lacking_warm = report.lacking_warm.into_iter().next().unwrap_or_default();
                let missing_sides = report.missing_sides.into_iter().next().unwrap_or_default();
                let _ = events.send(CoreEvent::BackupSweepDone { store: i, lacking_warm, missing_sides }).await;
            }
        });
    }

    let (gc_statuses, prune_statuses) = (statuses.clone(), statuses.clone());
    // Read live just before a removal: the pass's list may be older.
    let live = statuses.clone();
    let leads: jobs::Leads = Arc::new(move |g| live.borrow().iter().any(|s| s.group == g && s.role == Role::Leader));
    let keepers: Vec<_> = (0..KEEPERS).map(|_| jobs::Keeper::new(Duration::from_millis(cfg.warm_window_ms)).with_leads(leads.clone())).collect();
    let mut collector = jobs::Collector::new(kept).with_keeper(&keepers[HISTORY_KEEPER]);
    for (number, keeper) in keepers.into_iter().enumerate() {
        tokio::spawn(keep(number, keeper, cfg.clone(), stores[0].clone(), statuses.clone(), left.clone(), events.clone()));
    }

    // GC runs on every helper in its own loop: keeper downloads (which
    // may take long) never delay it.
    let (data, all) = (cfg.data_dir.clone(), stores.to_vec());
    let every = Duration::from_millis(cfg.upload.archive_scan_ms.max(1_000));
    let window = Duration::from_millis(cfg.warm_window_ms);
    let gc_events = events.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(every).await;
            let list = gc_statuses.borrow().clone();
            let (removed, lines) = jobs::gc_pass(&mut collector, &all, &data, window, &list).await;
            for line in lines {
                eprintln!("plinth-helper: {line}");
            }
            tell_changed(&gc_events, removed).await;
        }
    });

    // On its own too: the other loops wait for the stores, which may be
    // away or hang, and the disk must not fill meanwhile.
    let data = cfg.data_dir.clone();
    let prune_events = events.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(PRUNE_EVERY).await;
            let list = prune_statuses.borrow().clone();
            let (removed, lines) = tokio::task::block_in_place(|| jobs::prune_pass(&data, &list));
            for line in lines {
                eprintln!("plinth-helper: {line}");
            }
            tell_changed(&prune_events, removed).await;
        }
    });

    let data = cfg.data_dir.clone();
    tokio::spawn(async move {
        loop {
            let dir = data.clone();
            let pass = tokio::task::spawn_blocking(move || jobs::clean_leftovers(&dir, std::time::SystemTime::now()));
            for e in pass.await.unwrap_or_default() {
                eprintln!("plinth-helper: removing files nobody wants: {e}");
            }
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
    });

    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if events.send(CoreEvent::Tick).await.is_err() {
                return;
            }
        }
    });
}

/// Tell the core (and so the engine) about files a background job created,
/// replaced or removed under the data directory.
async fn tell_changed(events: &mpsc::Sender<CoreEvent>, paths: Vec<String>) {
    if !paths.is_empty() {
        let _ = events.send(CoreEvent::FilesChanged(paths)).await;
    }
}

/// Opens the client of another DC's store from its entry's config.
type OpenRemote<S> = fn(config::S3Config) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<S, String>> + Send>>;

/// How often the files here are compared with what each store holds.
const COMPARE_EVERY: Duration = Duration::from_secs(3600);

/// How often snapshot files no restore reads any more are removed.
const PRUNE_EVERY: Duration = Duration::from_secs(60);

/// Snapshot merges at once: each reads up to `merge_after_deltas` files and
/// more, and those of all groups may come together. Nobody waits for one.
const MERGE_JOBS_MAX: usize = 4;

/// Damaged files checked at once (each is read whole).
const HEAL_JOBS_MAX: usize = 2;

/// Groups whose files are stored again in one store at once (each file is read
/// whole). A job waits as long as the store refuses writes.
const STORE_JOBS_MAX: usize = 2;

/// Groups whose old snapshots are deleted from one store at once (a busy one's
/// hour is more than a hundred deletes, one after another).
const PRUNE_JOBS_MAX: usize = 8;

/// Upload slots per store that only what a move waits for may take, besides
/// the others: nobody serves what it has frozen, and the snapshots of all
/// groups may be waiting for a slot.
const MOVE_UPLOADS_MAX: usize = 2;

/// How uploads to a failing store are repeated.
fn backoff(cfg: &HelperConfig) -> Backoff {
    Backoff { min: Duration::from_millis(cfg.upload.retry_min_ms), max: Duration::from_millis(cfg.upload.retry_max_ms) }
}

/// Carries out the core's actions.
struct Runtime<S, F> {
    cfg: Arc<HelperConfig>,
    stores: Arc<Vec<Arc<S>>>,
    /// Other DCs' S3, read only: a fetch's fallback (`jobs::fetch`), from
    /// their discovery entries.
    remote: Arc<remote::RemoteStores<S>>,
    /// Makes the client of another DC's store from its entry's config.
    open_remote: OpenRemote<S>,
    /// The global discovery etcd, if configured.
    discovery: Option<Arc<discovery::Discovery<EtcdCoord>>>,
    events: mpsc::Sender<CoreEvent>,
    out: mpsc::Sender<ToEngine>,
    statuses: watch::Sender<Vec<GroupStatus>>,
    /// For the next GC pass: which block files the groups led here keep.
    kept: jobs::KeptLists,
    /// For each keeper's next pass: the groups this engine left.
    left: jobs::LeftGroups,
    /// Upload slots per store (index as `stores`); an upload holds one
    /// while it reads and sends, never while it waits to retry.
    upload_slots: Arc<Vec<Semaphore>>,
    /// Per store, the slots kept for moves (`UploadJob::of_move`).
    move_slots: Arc<Vec<Semaphore>>,
    /// The groups that moves take from (`Core::moving`).
    moving: watch::Sender<BTreeSet<GroupId>>,
    /// Reindex jobs running at once (each holds up to
    /// `jobs::REINDEX_BYTES_MAX` of inputs in memory).
    reindex_slots: Arc<Semaphore>,
    /// Local reads across all reindex jobs.
    read_slots: Arc<Semaphore>,
    /// Snapshot merges at once (each reads all the files of one group's chain).
    merge_slots: Arc<Semaphore>,
    /// Damaged files checked at once.
    heal_slots: Arc<Semaphore>,
    /// Per store, groups whose files are stored again at once.
    store_slots: Arc<Vec<Semaphore>>,
    /// Per store, groups whose old snapshots are deleted at once.
    prune_slots: Arc<Vec<Semaphore>>,
    /// The other helpers of this DC.
    members: Arc<cluster::HelperCluster>,
    /// Where the moves of this DC are recorded.
    moves: (EtcdCoord, EtcdKeys),
    /// The engine whose files the jobs build and check.
    files: PhantomData<fn() -> F>,
}

impl<S: ObjectStore, F: EngineFiles> Runtime<S, F> {
    /// Carry out what `core` makes of `event`.
    fn handle(&self, core: &mut Core, event: CoreEvent) {
        for action in core.handle(event) {
            self.execute(action);
        }
        let now = core.moving();
        self.moving.send_if_modified(|moving| {
            let changed = *moving != now;
            *moving = now;
            changed
        });
    }

    fn execute(&self, action: Action) {
        match action {
            Action::ToEngine(m) => {
                // Never block the core on the link (the link blocks on the
                // core). A dropped message is recovered on reconnect: the
                // engine re-announces unverified files and re-asks fetches.
                if self.out.try_send(m).is_err() {
                    eprintln!("plinth-helper: engine link backlog full or closed; message dropped");
                }
            }
            Action::Upload(job) => {
                let Some(store) = self.stores.get(job.store).cloned() else { return };
                let (cfg, events, moving) = (self.cfg.clone(), self.events.clone(), self.moving.subscribe());
                let (all, kept) = (self.upload_slots.clone(), self.move_slots.clone());
                tokio::spawn(async move {
                    let (Some(all), Some(kept)) = (all.get(job.store), kept.get(job.store)) else { return };
                    let of_moves = job.of_move.then_some(jobs::MoveSlots { slots: kept, group: job.group, moving: &moving });
                    let slots = jobs::Slots { all, of_moves };
                    let result = jobs::upload(store.as_ref(), &cfg.data_dir, &job, backoff(&cfg), slots).await;
                    let _ = events.send(CoreEvent::UploadDone { job, result }).await;
                });
            }
            Action::Fetch(job) => {
                let (cfg, events, stores, remote) = (self.cfg.clone(), self.events.clone(), self.stores.clone(), self.remote.clone());
                let (found, open) = (self.discovery.clone(), self.open_remote);
                tokio::spawn(async move {
                    let others = remote::stores_for(&job.keys, cfg.dc, &remote, found.as_deref(), open);
                    let result = jobs::fetch_from_any_dc(&stores, others, &cfg.data_dir, &job).await;
                    let _ = events.send(CoreEvent::FetchDone { request: job.request, result }).await;
                });
            }
            Action::Heal { path } => {
                let (cfg, events, stores, slots) = (self.cfg.clone(), self.events.clone(), self.stores.clone(), self.heal_slots.clone());
                tokio::spawn(async move {
                    let Ok(_slot) = slots.acquire_owned().await else { return };
                    let result = heal::heal::<F, S>(&stores, &cfg.data_dir, &path).await.map(|_| ());
                    let _ = events.send(CoreEvent::HealDone { path, result }).await;
                });
            }
            Action::AskMembers(gap) => {
                let members = self.members.clone();
                tokio::spawn(async move { members.store_again(gap).await });
            }
            Action::StoreAgain { gap, store: at } => {
                let (cfg, events, stores) = (self.cfg.clone(), self.events.clone(), self.stores.clone());
                let (uploads, slots) = (self.upload_slots.clone(), self.store_slots.clone());
                tokio::spawn(async move {
                    let (Some(store), Some(uploads), Some(slots)) = (stores.get(at..=at), uploads.get(at..=at), slots.get(at)) else { return };
                    let Ok(_slot) = slots.acquire().await else { return };
                    let group = gap.group;
                    let stored = match &gap.damaged {
                        Some(key) => heal::replace_damaged::<F, S>(store, &cfg.data_dir, group, key, uploads).await,
                        None => heal::store_again::<F, S>(store, &cfg.data_dir, group, backoff(&cfg), uploads).await,
                    };
                    match stored {
                        Ok(0) => {}
                        Ok(n) => eprintln!("plinth-helper: ALARM: S3 lacked {n} files of group {}, or had them damaged; stored again", group.0),
                        Err(e) => eprintln!("plinth-helper: storing files of group {} again: {e}", group.0),
                    }
                    let _ = events.send(CoreEvent::StoredAgain { gap, store: at }).await;
                });
            }
            Action::StoreHistory { request, group } => {
                // The status first: the keeper that forgot the group reads
                // none from before it left, or it would fetch files that go
                // now and count them as here when the group is back.
                self.statuses.send_modify(|list| list.retain(|s| s.group != group));
                self.left.add(group);
                let parts: Vec<_> = (0..self.stores.len()).map(|at| tokio::spawn(self.store_history(group, at))).collect();
                let events = self.events.clone();
                tokio::spawn(async move {
                    let mut result = Ok(0);
                    for part in parts {
                        let part = part.await.unwrap_or_else(|e| Err(format!("history task: {e}")));
                        result = result.and_then(|n| part.map(|more| n + more));
                    }
                    match &result {
                        Ok(0) => {}
                        Ok(n) => eprintln!("plinth-helper: ALARM: S3 lacked {n} files of group {}, stored before this engine's copies go", group.0),
                        Err(e) => eprintln!("plinth-helper: files of group {}, which this engine left, stay until S3 holds them: {e}", group.0),
                    }
                    let _ = events.send(CoreEvent::HistoryStored { request, group, stored: result.is_ok() }).await;
                });
            }
            Action::Discover { dc, fresh } => {
                let (found, out) = (self.discovery.clone(), self.out.clone());
                tokio::spawn(async move {
                    let doors = match found {
                        Some(d) => d.lookup(dc, fresh).await.map(|e| e.door_ids(dc)).unwrap_or_default(),
                        None => Vec::new(),
                    };
                    // Empty: not found or discovery down; the engine asks
                    // again later and keeps any doors it holds.
                    let _ = out.send(ToEngine::Dc { dc, doors }).await;
                });
            }
            Action::NextSegment { request, group, prefix, after, read, below } => {
                let (cfg, out, stores) = (self.cfg.clone(), self.out.clone(), self.stores.clone());
                tokio::spawn(async move {
                    let result = jobs::next_segment(&stores, &cfg.data_dir, group, &prefix, (after, read, below)).await;
                    // Closed link: the engine asks again once it is back.
                    let _ = out.send(ToEngine::NextSegment { request, result }).await;
                });
            }
            Action::DrainKeys { group, files, max, after } => {
                let (cfg, events, stores) = (self.cfg.clone(), self.events.clone(), self.stores.clone());
                tokio::spawn(async move {
                    let data = cfg.data_dir.clone();
                    let scan = tokio::task::spawn_blocking(move || jobs::drain_keys::<F>(&data, group, (&files, after, max as usize)));
                    let keys = match scan.await.unwrap_or_else(|e| Err(format!("drain keys task: {e}"))) {
                        Ok(keys) => keys,
                        Err(e) => {
                            // The engine asks again later.
                            eprintln!("plinth-helper: drain keys: {e}");
                            tell_changed(&events, heal::heal_snapshots::<F, S>(&stores, &cfg.data_dir, group).await).await;
                            Vec::new()
                        }
                    };
                    let _ = events.send(CoreEvent::DrainKeysDone { group, keys }).await;
                });
            }
            Action::Merge(group, upto) => {
                let (cfg, events, stores) = (self.cfg.clone(), self.events.clone(), self.stores.clone());
                let slots = self.merge_slots.clone();
                // The leader here keeps a RAM cache: the base needs its sidecar.
                let pidx = self.statuses.borrow().iter().any(|s| s.group == group && s.snap_floor.is_some());
                tokio::spawn(async move {
                    let Ok(_slot) = slots.acquire().await else { return };
                    let (data, after, pct) = (cfg.data_dir.clone(), cfg.upload.merge_after_deltas, cfg.upload.merge_delta_pct);
                    let result = tokio::task::spawn_blocking(move || jobs::merge_group(&data, group, upto, after, pct, pidx))
                        .await
                        .unwrap_or_else(|e| Err(format!("merge task: {e}")));
                    if result.is_err() {
                        tell_changed(&events, heal::heal_snapshots::<F, S>(&stores, &cfg.data_dir, group).await).await;
                    }
                    let _ = events.send(CoreEvent::MergeDone { group, result }).await;
                });
            }
            Action::RestoreBase { from, to, replaces } => {
                let (cfg, events, stores) = (self.cfg.clone(), self.events.clone(), self.stores.clone());
                let ((etcd, keys), uploads) = (self.moves.clone(), self.upload_slots.clone());
                tokio::spawn(async move {
                    let result = match homemove::keys_elsewhere(&etcd, &keys, cfg.dc).await {
                        Ok(left) => {
                            let claim = restore::Claim { etcd: &etcd, keys: &keys, node: cfg.node };
                            restore::store_base(&stores, &cfg.data_dir, (from, to), replaces, &left, claim).await
                        }
                        Err(e) => Err(format!("the keys that live in other DCs: {e}")),
                    };
                    if let Ok((index, _)) = result {
                        restore::copy_to_others(&stores, &uploads, &cfg.data_dir, (to, index), replaces);
                    }
                    let _ = events.send(CoreEvent::RestoreBaseDone { from, to, result }).await;
                });
            }
            Action::FreeGroup(ask) => {
                let (events, stores) = (self.events.clone(), self.stores.clone());
                tokio::spawn(async move {
                    let result = match ask.restored {
                        true => restore::free_restored_id(&stores, ask.from).await,
                        false => restore::free_group_id(&stores, ask.from).await,
                    };
                    let _ = events.send(CoreEvent::FreeGroupFound(ask, result)).await;
                });
            }
            Action::PruneStored { group, store, index, time } => {
                let Some(s) = self.stores.get(store).cloned() else { return };
                let (keep, slots) = (self.cfg.upload.snapshot_keep_ms, self.prune_slots.clone());
                // Not known what the engine still reads: in an hour again.
                let Some(floor) = self.statuses.borrow().iter().find(|s| s.group == group && !s.loading).map(|s| s.snap_floor) else { return };
                tokio::spawn(async move {
                    let Some(slots) = slots.get(store) else { return };
                    let Ok(_slot) = slots.acquire().await else { return };
                    if let Err(e) = jobs::prune_stored(s.as_ref(), group, (index, time), keep, floor).await {
                        eprintln!("plinth-helper: deleting old snapshots of group {} in store {store}: {e}", group.0);
                    }
                });
            }
            Action::Cleanup { group, base } => {
                let (cfg, events, statuses) = (self.cfg.clone(), self.events.clone(), self.statuses.subscribe());
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(cfg.upload.superseded_grace_ms)).await;
                    let data = cfg.data_dir.clone();
                    // The leader's RAM cache may still read older files.
                    let floor = statuses.borrow().iter().find(|s| s.group == group).and_then(|s| s.snap_floor);
                    match tokio::task::spawn_blocking(move || jobs::cleanup_superseded(&data, group, base, floor)).await {
                        Ok(Ok(removed)) => tell_changed(&events, removed).await,
                        Ok(Err(e)) => eprintln!("plinth-helper: cleanup group {}: {e}", group.0),
                        Err(e) => eprintln!("plinth-helper: cleanup task: {e}"),
                    }
                });
            }
            Action::FindMove { group, unit, epoch } => {
                let ((etcd, keys), events, view) = (self.moves.clone(), self.events.clone(), self.members.view());
                tokio::spawn(async move {
                    // On an error the next status asks again.
                    let found = tokio::time::timeout(FIND_MOVE_MAX, homemove::frozen_for(&etcd, &keys, &view, group, unit)).await;
                    if let Ok(Ok(found)) = found {
                        let _ = events.send(CoreEvent::MoveFound { group, unit, epoch, found }).await;
                    }
                });
            }
            Action::RaiseMap(entries) => {
                let (etcd, keys) = self.moves.clone();
                tokio::spawn(async move { mover::raise_map(&etcd, &keys, &entries).await });
            }
            Action::Statuses(list) => {
                self.statuses.send_replace(list);
            }
            Action::KeptBlocks(group, list) => {
                store::lock(&self.kept).insert(group, list);
            }
            Action::Reindex { group, gen, limits, drain, jobs: work, carry } => {
                let (cfg, events, stores, remote) = (self.cfg.clone(), self.events.clone(), self.stores.clone(), self.remote.clone());
                let (found, open) = (self.discovery.clone(), self.open_remote);
                let (permits, slots) = (self.reindex_slots.clone(), self.upload_slots.clone());
                let reads = self.read_slots.clone();
                tokio::spawn(async move {
                    // Its own pool; its uploads take the stores' slots too.
                    let Ok(_permit) = permits.acquire_owned().await else { return };
                    let job = jobs::Reindex { group, gen, limits, drain: &drain, jobs: &work, carry: &carry };
                    let mut unread = jobs::Unread::default();
                    let dc = cfg.dc;
                    let others = |key: String| {
                        let (remote, found) = (remote.clone(), found.clone());
                        async move {
                            let keys = [key];
                            remote::stores_for(&keys, dc, &remote, found.as_deref(), open).await
                        }
                    };
                    let slots = jobs::ReindexSlots { uploads: &slots, reads };
                    let result = jobs::reindex_limited::<F, S, _, _>(&stores, others, &cfg.data_dir, &job, backoff(&cfg), slots, &mut unread).await;
                    tell_changed(&events, unread.replaced).await;
                    let _ = events.send(CoreEvent::ReindexDone { group, result, failed: unread.failed, lost: unread.lost }).await;
                });
            }
            Action::RemoveOrphan { group, key } => {
                let (cfg, events) = (self.cfg.clone(), self.events.clone());
                tokio::spawn(async move {
                    match jobs::remove_local(&cfg.data_dir, &key).await {
                        Ok(true) => tell_changed(&events, vec![key]).await,
                        Ok(false) => {}
                        Err(e) => eprintln!("plinth-helper: orphaned job file {key}: {e}"),
                    }
                    let _ = events.send(CoreEvent::OrphanRemoved(group)).await;
                });
            }
            Action::Log(line) => eprintln!("plinth-helper: {line}"),
        }
    }

    /// [`heal::store_history`] of `group` in store `at`. Each store gets it on
    /// its own: one that refuses it holds back only the removal here.
    fn store_history(&self, group: plinth_core::GroupId, at: usize) -> impl std::future::Future<Output = Result<usize, String>> + Send + 'static {
        let (cfg, stores) = (self.cfg.clone(), self.stores.clone());
        let (uploads, slots) = (self.upload_slots.clone(), self.store_slots.clone());
        async move {
            let (Some(store), Some(uploads), Some(slots)) = (stores.get(at..=at), uploads.get(at..=at), slots.get(at)) else { return Err("no such store".into()) };
            let _slot = slots.acquire().await.map_err(|e| e.to_string())?;
            heal::store_history::<F, S>(store, &cfg.data_dir, group, backoff(&cfg), uploads).await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coord::MemCoord;
    use crate::fence::Stage;
    use plinth_core::config::Voters;
    use plinth_core::control::{Admin, AdminError, FromEngine, Uploaded};
    use plinth_core::MoveUnit;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn changed_files_go_to_the_core_in_one_event() {
        let (tx, mut rx) = mpsc::channel(4);
        tell_changed(&tx, vec![]).await;
        assert!(rx.try_recv().is_err(), "nothing changed: nothing sent");
        tell_changed(&tx, vec!["warm/1/a".into(), "snap/1/b".into()]).await;
        let Ok(CoreEvent::FilesChanged(paths)) = rx.try_recv() else { panic!("no FilesChanged event") };
        assert_eq!(paths, vec!["warm/1/a", "snap/1/b"]);
        assert!(rx.try_recv().is_err(), "exactly one event");
    }

    /// No state names a fetched file, an export or one that a crash left
    /// unfinished, and the last two may be as large as a group's state: the
    /// running helper removes them once nobody can still want them, or the
    /// disk fills up.
    #[tokio::test(flavor = "multi_thread")]
    async fn files_nobody_wants_any_more_are_removed_after_a_while() {
        let dir = std::env::temp_dir().join(format!("plinth-helper-leftovers-{}", std::process::id()));
        let (minute, hour) = (Duration::from_secs(60), Duration::from_secs(3_600));
        let put = |(name, age): &(&str, Duration)| {
            let path = dir.join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::File::create(path).unwrap().set_modified(std::time::SystemTime::now() - *age).unwrap();
        };
        let old = [
            ("fetch/1", hour),
            ("snap/1/00000000000000000007.snap.tmp", hour),
            ("snap/1/00000000000000000007.sec.tmp", hour),
            ("snap/2/00000000000000000003.base.pidx", hour),
            ("move/vshard-9.exp", 2 * hour),
            ("move/vshard-8.exp.tmp", hour),
        ];
        let kept = [
            // The engine may not have opened it yet.
            ("fetch/2", minute),
            // Being written.
            ("snap/1/00000000000000000009.snap.tmp", minute),
            ("move/vshard-7.exp.tmp", minute),
            // Being uploaded.
            ("move/vshard-6.exp", 30 * minute),
            // Of the group's chain.
            ("snap/1/00000000000000000005.base", 48 * hour),
            ("snap/1/00000000000000000005.base.pidx", 48 * hour),
            ("snap/1/00000000000000000006.snap", 48 * hour),
            ("snap/1/00000000000000000006.sec", 48 * hour),
        ];
        old.iter().chain(&kept).for_each(put);
        let cfg = HelperConfig::parse(&format!(
            r#"
            node = 4
            dc = 1
            data_dir = "{}"
            engine_control_addr = "127.0.0.1:1"
            engine_client_addr = "c:1"
            engine_peer_addr = "127.0.0.1:2"
            admin_addr = "a:1"
            dc_etcd = []
            [home_s3]
            dc = 1
            endpoint = "http://x"
            bucket = "b"
            access_key_env = "K"
            secret_key_env = "S"
        "#,
            dir.display()
        ))
        .unwrap();
        let stores = [Arc::new(store::MemStore::new(plinth_core::DcId(1)))];
        let slots = Arc::new(vec![Semaphore::new(1)]);
        let (_statuses, statuses) = watch::channel(Vec::new());
        let (events, _core) = mpsc::channel(16);
        spawn_background::<plinth_kvtest::Kv, _>(&cfg, &stores, slots, statuses, jobs::KeptLists::default(), jobs::LeftGroups::new(KEEPERS), events);
        let left = |files: &[(&'static str, Duration)]| files.iter().map(|(name, _)| *name).filter(|name| dir.join(name).exists()).collect::<Vec<_>>();
        let began = std::time::Instant::now();
        while !left(&old).is_empty() && began.elapsed() < Duration::from_secs(5) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let (gone, stay) = (left(&old), left(&kept));
        std::fs::remove_dir_all(&dir).unwrap();
        assert_eq!(gone, [""; 0]);
        assert_eq!(stay, kept.map(|(name, _)| name));
    }

    fn test_config() -> HelperConfig {
        HelperConfig::parse(
            r#"
            node = 4
            dc = 1
            data_dir = "/d"
            engine_control_addr = "127.0.0.1:1"
            engine_client_addr = "c:1"
            engine_peer_addr = "127.0.0.1:2"
            admin_addr = "a:1"
            dc_etcd = []
            [home_s3]
            dc = 1
            endpoint = "http://x"
            bucket = "b"
            access_key_env = "K"
            secret_key_env = "S"
        "#,
        )
        .unwrap()
    }

    /// After a power cut of a whole DC etcd is up after the helpers.
    #[tokio::test]
    async fn a_helper_waits_for_etcd_at_its_start() {
        let dir = std::env::temp_dir().join(format!("plinth-enroll-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        files::reset_tmp(&dir.to_string_lossy()).await.unwrap();
        let mut cfg = test_config();
        cfg.data_dir = dir.to_string_lossy().into_owned();
        let (c, keys) = (MemCoord::new(), EtcdKeys::default());
        c.set_down(true);
        {
            let mut start = std::pin::pin!(enroll(&c, &keys, &cfg));
            assert!(tokio::time::timeout(ENROLL_PAUSE * 3 / 2, &mut start).await.is_err(), "it goes on trying");
            c.set_down(false);
            assert!(tokio::time::timeout(ENROLL_PAUSE * 3 / 2, &mut start).await.is_err(), "and for its engine");
            assert_eq!(c.get(&node_key(keys.helpers_prefix(), cfg.node)).await.unwrap(), None);
            let _engine = disk::tests::engine_on(&cfg.data_dir);
            tokio::time::timeout(ENROLL_PAUSE * 4, start).await.expect("in time").expect("registered");
        }
        assert_eq!(c.get(&node_key(keys.helpers_prefix(), cfg.node)).await.unwrap(), Some(cfg.admin_addr.clone()));
        // Another disk under the same node id is not waited out.
        std::fs::remove_file(dir.join("disk-id")).unwrap();
        assert!(enroll(&c, &keys, &cfg).await.unwrap_err().contains("belongs to another disk"));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// What carries out the core's actions, over `stores`; what it reports
    /// comes out of the receiver.
    async fn runtime(dir: &std::path::Path, stores: Vec<Arc<store::MemStore>>) -> (Runtime<store::MemStore, plinth_kvtest::Kv>, mpsc::Receiver<CoreEvent>) {
        let mut cfg = test_config();
        cfg.data_dir = dir.to_string_lossy().into_owned();
        let (events, reported) = mpsc::channel(16);
        let etcd = EtcdCoord::connect(&["http://127.0.0.1:1".into()]).await.unwrap();
        let (_, view) = watch::channel(Arc::new(plinth_directory::ClusterView::default()));
        let rt = Runtime {
            cfg: Arc::new(cfg),
            upload_slots: Arc::new(stores.iter().map(|_| Semaphore::new(4)).collect()),
            move_slots: Arc::new(stores.iter().map(|_| Semaphore::new(MOVE_UPLOADS_MAX)).collect()),
            moving: watch::channel(BTreeSet::new()).0,
            stores: Arc::new(stores),
            remote: Arc::new(remote::RemoteStores::new(1)),
            open_remote: |_| Box::pin(async { Err("no other DC".into()) }),
            discovery: None,
            events,
            out: mpsc::channel(16).0,
            statuses: watch::channel(Vec::new()).0,
            kept: jobs::KeptLists::default(),
            left: jobs::LeftGroups::new(KEEPERS),
            reindex_slots: Arc::new(Semaphore::new(1)),
            read_slots: jobs::read_slots(),
            merge_slots: Arc::new(Semaphore::new(MERGE_JOBS_MAX)),
            heal_slots: Arc::new(Semaphore::new(HEAL_JOBS_MAX)),
            store_slots: Arc::new((0..2).map(|_| Semaphore::new(STORE_JOBS_MAX)).collect()),
            prune_slots: Arc::new((0..2).map(|_| Semaphore::new(PRUNE_JOBS_MAX)).collect()),
            members: Arc::new(cluster::HelperCluster::new(view, Duration::from_secs(1))),
            moves: (etcd, EtcdKeys::default()),
            files: PhantomData,
        };
        (rt, reported)
    }

    /// One keeper went from group to group and told the engine at the end. The
    /// long history of one kept the snapshots of all others away, and their
    /// followers trimmed their logs without them.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_snapshot_of_a_group_does_not_wait_for_the_history_of_another() {
        use crate::files::{object_key, Kind};
        let dir = std::env::temp_dir().join(format!("plinth-keepers-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut cfg = test_config();
        cfg.data_dir = dir.to_string_lossy().into_owned();
        cfg.upload.keeper_sync_ms = 100;
        files::reset_tmp(&cfg.data_dir).await.unwrap();
        let store = store::MemStore::new(plinth_core::DcId(1));
        // Of one share: the first one's segment never comes.
        let (first, second) = (plinth_core::GroupId(1), plinth_core::GroupId(1 + HISTORY_KEEPER as u64));
        let segment = object_key(first, Kind::Warm, plinth_core::LogIndex(3));
        store.insert(&segment, b"never read".to_vec());
        *store::lock(&store.hang_get_of) = Some(segment);
        for g in [first, second] {
            store.insert(&object_key(g, Kind::Snap, plinth_core::LogIndex(4)), b"s4".to_vec());
        }
        let follows = |group: plinth_core::GroupId| GroupStatus { group, ..planner::tests::status(1, Role::Keeper, 1, 9) };
        let (_statuses, statuses) = watch::channel(vec![follows(first), follows(second)]);
        let (events, mut core) = mpsc::channel(16);
        let slots = Arc::new(vec![Semaphore::new(1)]);
        spawn_background::<plinth_kvtest::Kv, _>(&cfg, &[Arc::new(store)], slots, statuses, jobs::KeptLists::default(), jobs::LeftGroups::new(KEEPERS), events);
        let mut waits: std::collections::BTreeSet<String> = [first, second].map(|g| format!("snap/{}/00000000000000000004.snap", g.0)).into();
        let told = tokio::time::timeout(Duration::from_secs(5), async {
            while !waits.is_empty() {
                if let Some(CoreEvent::FilesChanged(paths)) = core.recv().await {
                    paths.iter().for_each(|p| _ = waits.remove(p));
                }
            }
        })
        .await;
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(told.is_ok(), "the engine heard nothing of {waits:?}");
    }

    /// The merges of all groups may be due together, and each opens every file
    /// of its chain.
    #[tokio::test]
    async fn only_so_many_merges_run_at_once() {
        let dir = std::env::temp_dir().join(format!("plinth-merges-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("snap/1")).unwrap();
        let (rt, mut reported) = runtime(&dir, Vec::new()).await;
        let others = rt.merge_slots.clone().acquire_many_owned(MERGE_JOBS_MAX as u32).await.unwrap();
        rt.execute(Action::Merge(GroupId(1), plinth_core::LogIndex(9)));
        assert!(tokio::time::timeout(Duration::from_millis(200), reported.recv()).await.is_err(), "it waits for the others");
        drop(others);
        let done = tokio::time::timeout(Duration::from_secs(5), reported.recv()).await;
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(matches!(&done, Ok(Some(CoreEvent::MergeDone { result: Ok(None), .. }))), "{:?}", done.map(|d| d.is_some()));
        assert_eq!(rt.merge_slots.available_permits(), MERGE_JOBS_MAX);
    }

    /// The slots of the store are taken by other uploads.
    #[tokio::test]
    async fn an_upload_that_a_move_waits_for_has_a_slot_of_its_own() {
        let dir = std::env::temp_dir().join(format!("plinth-moveslot-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("move")).unwrap();
        std::fs::write(dir.join("move/v4.exp"), b"changes").unwrap();
        let store = Arc::new(store::MemStore::new(plinth_core::DcId(1)));
        let (rt, mut reported) = runtime(&dir, vec![store.clone()]).await;
        let _others = rt.upload_slots[0].acquire_many(4).await.unwrap();
        let unit = plinth_core::MoveUnit::VShard(plinth_core::VShardId(4));
        let job = |of_move| core::UploadJob {
            group: plinth_core::GroupId(1),
            what: core::UploadWhat::Engine(plinth_core::control::Uploaded::Export { unit }),
            path: "move/v4.exp".into(),
            expect: None,
            key: format!("move/v4/{of_move}"),
            store: 0,
            of_move,
        };
        rt.moving.send_replace([GroupId(1)].into());
        rt.execute(Action::Upload(job(false)));
        rt.execute(Action::Upload(job(true)));
        let done = tokio::time::timeout(Duration::from_secs(5), reported.recv()).await;
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(matches!(&done, Ok(Some(CoreEvent::UploadDone { job, result: Ok(_) })) if job.of_move), "it waits with the others");
        assert_eq!(store.keys(), ["move/v4/true"]);
    }

    /// Group 1 of a helper with one store, whose ordinary upload slots are all
    /// taken by other groups.
    struct BusyStore {
        dir: std::path::PathBuf,
        rt: Runtime<store::MemStore, plinth_kvtest::Kv>,
        reported: mpsc::Receiver<CoreEvent>,
        core: Core,
    }

    const G: GroupId = GroupId(1);

    impl BusyStore {
        async fn new(name: &str) -> Self {
            let dir = std::env::temp_dir().join(format!("plinth-busy-{name}-{}", std::process::id()));
            std::fs::create_dir_all(&dir).unwrap();
            let store = Arc::new(store::MemStore::new(plinth_core::DcId(1)));
            let (rt, reported) = runtime(&dir, vec![store]).await;
            rt.upload_slots[0].try_acquire_many(4).unwrap().forget();
            let mut core = Core::new(vec![plinth_core::DcId(1)], 100);
            core.handle(CoreEvent::EngineUp);
            Self { dir, rt, reported, core }
        }

        fn handle(&mut self, event: CoreEvent) {
            self.rt.handle(&mut self.core, event);
        }

        /// The engine wrote a file and wants it stored.
        fn written(&mut self, object: Uploaded, path: &str, bytes: &[u8]) {
            let file = self.dir.join(path);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, bytes).unwrap();
            let sum = Some((bytes.len() as u64, crc32c::crc32c(bytes)));
            self.handle(CoreEvent::Engine(FromEngine::Upload { group: G, object, path: path.into(), sum }));
        }

        /// The engine closed its segment at `index`.
        fn closed(&mut self, index: u64) {
            let index = plinth_core::LogIndex(index);
            self.written(Uploaded::Warm { index }, &files::local_path(G, files::Kind::Warm, index), &files::sealed(b"records"));
        }

        /// A mover's `step`, which the engine answers with `result`.
        fn step(&mut self, step: Admin, result: Result<(), AdminError>) {
            self.handle(CoreEvent::Admin((proto::AdminRequest::Engine(step.clone()), oneshot::channel().0)));
            self.done(step, result);
        }

        fn done(&mut self, admin: Admin, result: Result<(), AdminError>) {
            self.handle(CoreEvent::Engine(FromEngine::AdminDone { admin, result }));
        }

        /// A mover's export step, not answered yet.
        fn export(&mut self, step: Admin) -> oneshot::Receiver<proto::AdminReply> {
            let (reply, answer) = oneshot::channel();
            self.handle(CoreEvent::Admin((proto::AdminRequest::Export { step, key: "move/1/u5/4".into() }, reply)));
            answer
        }

        /// The next upload that ends; the core hears of it.
        async fn stored(&mut self) -> Uploaded {
            let event = tokio::time::timeout(Duration::from_secs(5), self.reported.recv()).await.expect("it waits with the others").unwrap();
            let CoreEvent::UploadDone { job: core::UploadJob { what: core::UploadWhat::Engine(object), .. }, result: Ok(_) } = &event else { panic!("not a stored file") };
            let object = object.clone();
            self.handle(event);
            object
        }

        /// What is left waits with the other groups' uploads.
        async fn rest_waits(&mut self) {
            assert!(tokio::time::timeout(Duration::from_millis(200), self.reported.recv()).await.is_err());
        }
    }

    impl Drop for BusyStore {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    fn segment(index: u64) -> Uploaded {
        Uploaded::Warm { index: plinth_core::LogIndex(index) }
    }

    /// A key's home move freezes it before anything is exported, and its export
    /// waits for every segment closed until then, also one that waits for a
    /// slot already.
    #[tokio::test]
    async fn a_segment_queued_before_a_freeze_does_not_hold_the_frozen_key() {
        let mut h = BusyStore::new("freeze").await;
        let unit = MoveUnit::Key(plinth_core::Key::new(0, 5));
        h.closed(3);
        h.rest_waits().await;
        h.step(Admin::Freeze { group: G, unit, epoch: 4 }, Ok(()));
        h.closed(6);
        let export = Admin::Export { group: G, unit, epoch: 4 };
        let mut answer = h.export(export.clone());
        let segments = [h.stored().await, h.stored().await];
        assert!(segments.contains(&segment(3)) && segments.contains(&segment(6)), "{segments:?}");
        h.done(export, Ok(()));
        h.written(Uploaded::Export { unit }, "move/u5.exp", b"the key");
        assert_eq!(h.stored().await, Uploaded::Export { unit });
        assert!(matches!(answer.try_recv(), Ok(proto::AdminReply::Exported(Ok(_)))));
        h.step(Admin::Release { group: G, unit, home: plinth_core::DcId(2), epoch: 4 }, Ok(()));
        h.closed(9);
        h.rest_waits().await;
    }

    /// The planner asks whether a key left with a `Freeze` that is refused. The
    /// group's segments would take the slots of the moves for good.
    #[tokio::test]
    async fn a_refused_freeze_is_no_move() {
        let mut h = BusyStore::new("refused").await;
        let unit = MoveUnit::Key(plinth_core::Key::new(0, 5));
        h.step(Admin::Freeze { group: G, unit, epoch: 4 }, Err(AdminError::Refused("WrongDc".into())));
        h.closed(3);
        h.rest_waits().await;
    }

    /// A file named after another DC that this DC's store has is fetched
    /// without discovery, which does not answer.
    #[tokio::test]
    async fn a_fetch_from_the_home_store_never_waits_for_discovery() {
        use plinth_core::{DcId, GroupId, LogIndex};
        let dir = std::env::temp_dir().join(format!("plinth-fetch-here-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        files::reset_tmp(&dir.to_string_lossy()).await.unwrap();
        let store = Arc::new(store::MemStore::new(DcId(1)));
        let (mut rt, mut reported) = runtime(&dir, vec![store.clone()]).await;
        let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let etcd = EtcdCoord::connect(&[format!("http://{}", silent.local_addr().unwrap())]).await.unwrap();
        rt.discovery = Some(Arc::new(discovery::Discovery::new(etcd, "root".into(), 1)));
        let key = files::object_key(GroupId::in_dc(DcId(2), 1).unwrap(), files::Kind::Warm, LogIndex(4));
        store.insert(&key, b"moved here".to_vec());
        rt.execute(Action::Fetch(core::FetchJob { request: 1, keys: vec![key], expect: None, base: None, side: None }));
        let done = tokio::time::timeout(Duration::from_secs(5), reported.recv()).await.expect("in time");
        assert!(matches!(done, Some(CoreEvent::FetchDone { request: 1, result: Ok(_) })));
        assert_eq!(std::fs::read(dir.join("fetch/1")).unwrap(), b"moved here");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Storing files again waits as long as a store refuses them (it is full,
    /// say). A damaged file whose good copy is in the other store is replaced
    /// meanwhile, and so is a damaged object whose good copy is here.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_store_that_refuses_writes_never_stops_the_repair_of_files() {
        use plinth_core::cold::FileId;
        use plinth_core::{DcId, GroupId, LogIndex};
        let dir = std::env::temp_dir().join(format!("plinth-heal-slots-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let block = |group: u64, local: &[u8]| {
            let key = FileId::of(GroupId(group), LogIndex(3), b"whole").key();
            let path = dir.join(&key);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, local).unwrap();
            key
        };
        let stores = [1, 2].map(|dc| Arc::new(store::MemStore::new(DcId(dc))));
        *store::lock(&stores[1].fail_puts) = u32::MAX;
        for group in 1..=2 {
            stores[0].insert(&block(group, b"whole"), b"whole".to_vec());
        }
        let damaged = block(3, b"wh?le");
        stores[0].insert(&damaged, b"whole".to_vec());
        let (rt, mut reported) = runtime(&dir, stores.to_vec()).await;
        files::reset_tmp(&dir.to_string_lossy()).await.unwrap();
        rt.execute(Action::StoreAgain { gap: heal::Gap::lost(GroupId(1)), store: 1 });
        rt.execute(Action::StoreHistory { request: 1, group: GroupId(2) });
        while *store::lock(&stores[1].fail_puts) > u32::MAX - 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        rt.execute(Action::Heal { path: damaged.clone() });
        let healed = tokio::time::timeout(Duration::from_secs(5), reported.recv()).await;
        let now = std::fs::read(dir.join(&damaged)).unwrap();
        stores[0].damage(&damaged);
        let gap = heal::Gap { group: GroupId(3), damaged: Some(damaged.clone()) };
        rt.execute(Action::StoreAgain { gap: gap.clone(), store: 0 });
        let mended = tokio::time::timeout(Duration::from_secs(5), reported.recv()).await;
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(matches!(&mended, Ok(Some(CoreEvent::StoredAgain { gap: done, store: 0 })) if *done == gap), "not mended in time");
        assert_eq!(stores[0].get(&damaged), Some(b"whole".to_vec()));
        assert!(matches!(&healed, Ok(Some(CoreEvent::HealDone { path, result: Ok(()) })) if *path == damaged), "not repaired in time");
        assert_eq!(now, b"whole");
    }

    /// Nor does it hold up what the home store lost, or lacks of a group that
    /// leaves. That group's files stay here until each store has them.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_store_that_refuses_writes_never_holds_up_the_home_store() {
        use plinth_core::cold::FileId;
        use plinth_core::{DcId, GroupId, LogIndex};
        let dir = std::env::temp_dir().join(format!("plinth-home-slots-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let keys = [1, 2, 3, 4].map(|group| FileId::of(GroupId(group), LogIndex(3), b"whole").key());
        for key in &keys {
            let path = dir.join(key);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, b"whole").unwrap();
        }
        let stores = [1, 2].map(|dc| Arc::new(store::MemStore::new(DcId(dc))));
        *store::lock(&stores[1].fail_puts) = u32::MAX;
        let (rt, mut reported) = runtime(&dir, stores.to_vec()).await;
        for group in 1..=3 {
            for store in [1, 0] {
                rt.execute(Action::StoreAgain { gap: heal::Gap::lost(GroupId(group)), store });
            }
        }
        rt.execute(Action::StoreHistory { request: 7, group: GroupId(4) });
        let mut stored = Vec::new();
        while stored.len() < 3 {
            match tokio::time::timeout(Duration::from_secs(5), reported.recv()).await {
                Ok(Some(CoreEvent::StoredAgain { gap, store: 0 })) => stored.push(gap.group.0),
                _ => panic!("only {stored:?} in time"),
            }
        }
        while stores[0].keys() != keys {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(reported.try_recv().is_err(), "the other store lacks them all");
        *store::lock(&stores[1].fail_puts) = 0;
        let left = async {
            loop {
                if let Some(CoreEvent::HistoryStored { request, stored, .. }) = reported.recv().await {
                    return (request, stored);
                }
            }
        };
        let left = tokio::time::timeout(Duration::from_secs(60), left).await;
        std::fs::remove_dir_all(&dir).unwrap();
        assert_eq!(left, Ok((7, true)));
        assert!(stores[1].keys().contains(&keys[3]));
    }

    /// The engine's list of the block files to keep reaches the next GC pass,
    /// and no other: of two in between, the later one counts.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_list_of_kept_blocks_is_for_the_next_gc_pass() {
        use plinth_core::cold::FileId;
        use plinth_core::{control::Role, DcId, LogIndex};
        let led = [planner::tests::status(1, Role::Leader, 1, 1)];
        let group = led[0].group;
        let dir = std::env::temp_dir().join(format!("plinth-kept-blocks-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = Arc::new(store::MemStore::new(DcId(1)));
        let files = [1, 2].map(|gen| FileId::of(group, LogIndex(gen), b"block"));
        for key in files.map(|id| id.key()) {
            std::fs::create_dir_all(dir.join(&key).parent().unwrap()).unwrap();
            std::fs::write(dir.join(&key), b"block").unwrap();
            store.insert(&key, b"block".to_vec());
        }
        let data = dir.to_string_lossy().into_owned();
        files::reset_tmp(&data).await.unwrap();
        let (rt, _reported) = runtime(&dir, vec![store.clone()]).await;
        let mut collector = jobs::Collector::new(rt.kept.clone());
        let mut passes = Vec::new();
        for lists in [vec![vec![], files.to_vec()], vec![], vec![files[1..].to_vec()]] {
            for files in lists {
                rt.execute(Action::KeptBlocks(group, jobs::KeptBlocks { below: LogIndex(9), files }));
            }
            passes.push(collector.pass(std::slice::from_ref(&store), &data, &led).await);
        }
        let left = files.map(|id| dir.join(id.key()).exists());
        std::fs::remove_dir_all(&dir).unwrap();
        assert_eq!((passes, left), (vec![Ok(0), Ok(0), Ok(1)], [false, true]));
    }

    /// The engine asks for a group's history before it removes the files: the
    /// keeper hears of it, and finds no status from before it.
    #[tokio::test]
    async fn the_keeper_hears_of_a_group_that_left() {
        let statuses = [1, 2].map(|group| planner::tests::status(group, Role::Keeper, 1, 1));
        let [gone, stays] = [statuses[0].group, statuses[1].group];
        let dir = std::env::temp_dir().join(format!("plinth-left-{}", std::process::id()));
        let (rt, _reported) = runtime(&dir, vec![]).await;
        rt.execute(Action::Statuses(statuses.to_vec()));
        rt.execute(Action::StoreHistory { request: 1, group: gone });
        assert_eq!(rt.statuses.borrow().iter().map(|s| s.group).collect::<Vec<_>>(), [stays]);
        assert!((0..KEEPERS).all(|keeper| rt.left.take(keeper) == [gone].into()), "every keeper is told");
    }

    /// A helper that starts has not read its DC's view yet: the entry the
    /// others wrote keeps its front doors until it has.
    #[tokio::test]
    async fn a_dcs_entry_keeps_its_doors_while_a_helper_starts() {
        let mut cfg = test_config();
        cfg.discovery = Some(config::DiscoveryConfig { etcd: vec![], root: "root".into(), claim: "a".into(), memory_mib: 1, feed_relay: None });
        let found = Arc::new(discovery::Discovery::new(MemCoord::new(), "root".into(), 1));
        let held = discovery::DcEntry { claim: "a".into(), doors: vec![(9, "p:9".into())], set_by: 1, s3: Some(cfg.home_s3.clone()), feed_relay: None };
        discovery::publish(&found.coord, &discovery::dc_key("root", cfg.dc), held.clone(), 9).await.unwrap();
        let (view, own) = watch::channel(Arc::new(plinth_directory::ClusterView::default()));
        tokio::spawn(publish_entry(found.clone(), cfg.clone(), own));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(found.lookup(cfg.dc, true).await.map(|e| e.doors), Some(held.doors));
        let mut read = plinth_directory::ClusterView::default();
        read.helpers.insert(cfg.node, "a:1".into());
        read.peers.insert(cfg.node, "p:1".into());
        view.send_replace(Arc::new(read));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(found.lookup(cfg.dc, true).await.map(|e| e.doors), Some(vec![(4, "p:1".to_string())]));
    }

    #[tokio::test]
    async fn register_writes_three_addresses() {
        let cfg = test_config();
        let c = MemCoord::new();
        register(&c, &EtcdKeys::default(), &cfg, 600_000).await.unwrap();
        let all = c.get_prefix("/plinth/").await.unwrap();
        assert_eq!(
            all,
            vec![
                ("/plinth/clients/281474976710660".to_string(), "c:1".to_string()),
                ("/plinth/helpers/281474976710660".to_string(), "a:1".to_string()),
                ("/plinth/leases/281474976710660".to_string(), "1".to_string()),
                ("/plinth/peers/281474976710660".to_string(), "127.0.0.1:2".to_string()),
            ]
        );
        // Only the helper's entry is leased; it goes with its lease, whose id
        // stays.
        c.expire_leases();
        let left: Vec<String> = c.get_prefix("/plinth/").await.unwrap().into_iter().map(|(k, _)| k).collect();
        assert_eq!(left, ["clients", "leases", "peers"].map(|k| format!("/plinth/{k}/281474976710660")));
        c.set_down(true);
        assert!(register(&c, &EtcdKeys::default(), &cfg, 600_000).await.is_err());
    }

    /// The engine hears of a longer time only from a registered helper.
    #[tokio::test]
    async fn a_longer_time_without_a_helper_is_recorded_with_the_registration() {
        let (c, cfg) = (MemCoord::new(), test_config());
        c.put(FENCE, "30000").await.unwrap();
        register(&c, &EtcdKeys::default(), &cfg, 600_000).await.unwrap();
        assert_eq!(c.get(FENCE).await.unwrap().as_deref(), Some("600000"));
    }

    const HELPER: &str = "/plinth/helpers/281474976710660";
    const LEASE: &str = "/plinth/leases/281474976710660";
    const FENCE: &str = "/plinth/fences/281474976710660";

    /// The registration of `test_config`'s helper, written in `etcd`, and what it
    /// knows of its engine: that one keeps one voter per group, and heard of the
    /// time.
    async fn registered(etcd: &Arc<MemCoord>) -> (Registration<Arc<MemCoord>>, watch::Sender<Engine>) {
        let (keys, cfg) = (EtcdKeys::default(), test_config());
        let lease = register(etcd, &keys, &cfg, cfg.planner.restore_after_ms).await.unwrap();
        let engine = watch::Sender::new(Engine { voters: Some(Voters::ONE), stage: Stage::Told, recorded: false });
        (Registration { etcd: etcd.clone(), keys, cfg, lease: Some(lease), engine: engine.clone() }, engine)
    }

    #[tokio::test]
    async fn a_lost_registration_is_written_again() {
        let etcd = Arc::new(MemCoord::new());
        let (mut r, _says) = registered(&etcd).await;
        let first = r.lease.unwrap();
        assert!(r.renew().await);
        assert_eq!(r.lease, Some(first), "renewed");
        // Unreachable: the same lease is tried again later, not known alive
        // (no keep-alive to the engine counts on it).
        etcd.set_down(true);
        assert!(!r.renew().await);
        assert_eq!(r.lease, Some(first));
        etcd.set_down(false);
        // Expired meanwhile: the entry is gone and is written again.
        etcd.expire_leases();
        assert_eq!(etcd.get(HELPER).await.unwrap(), None);
        assert!(r.renew().await);
        assert_ne!(r.lease, Some(first));
        assert_eq!(etcd.get(HELPER).await.unwrap().as_deref(), Some("a:1"));
        assert_eq!(etcd.get(LEASE).await.unwrap(), r.lease.map(|l| l.to_string()), "it was away");
        r.lease = None;
        etcd.set_down(true);
        assert!(!r.renew().await && r.lease.is_none(), "registered next time");
    }

    /// Whatever took the entry from a helper that runs, its own lease goes on:
    /// it writes the entry anew, as at its start, under a lease that tells a
    /// planner that it is there. Until then no renewal counts.
    #[tokio::test]
    async fn a_running_helper_takes_back_an_entry_it_lost() {
        async fn second_helper(etcd: &Arc<MemCoord>) {
            let (second, _) = registered(etcd).await;
            etcd.expire_lease(second.lease.unwrap());
        }
        for (deleted, cause) in [(false, "a second helper"), (true, "somebody deleted")] {
            let etcd = Arc::new(MemCoord::new());
            let (mut r, _says) = registered(&etcd).await;
            let first = r.lease.unwrap();
            match deleted {
                true => etcd.delete(HELPER).await.unwrap(),
                false => second_helper(&etcd).await,
            }
            assert_eq!(etcd.get(HELPER).await, Ok(None));
            let left = etcd.get(LEASE).await.unwrap();
            let why = r.lost(first).await.unwrap().expect("lost");
            assert!(why.contains(cause), "{why}");
            etcd.put("/plinth/peers/281474976710660", "another").await.unwrap();
            assert!(r.renew().await);
            assert_eq!(etcd.get(HELPER).await.unwrap().as_deref(), Some("a:1"));
            assert_eq!(etcd.get(LEASE).await.unwrap(), r.lease.map(|l| l.to_string()));
            assert_ne!(etcd.get(LEASE).await.unwrap(), left, "a planner that waits starts over");
            assert_eq!(etcd.get("/plinth/peers/281474976710660").await.unwrap().as_deref(), Some("127.0.0.1:2"));
            assert_eq!(r.lost(r.lease.unwrap()).await, Ok(None));
        }
    }

    /// Two helpers that take the entry from each other for long: it is there
    /// all the time or under a new lease, and each counts only the renewals
    /// that found its own.
    #[tokio::test(start_paused = true)]
    async fn helpers_that_fight_for_an_entry_never_leave_it_away() {
        let etcd = Arc::new(MemCoord::new());
        let mut renewals = Vec::new();
        for _ in 0..2 {
            let (r, _) = registered(&etcd).await;
            let (renewed, at) = watch::channel(None);
            tokio::spawn(r.keep(renewed));
            renewals.push(at);
        }
        let mut last = None;
        for _ in 0..100 {
            tokio::time::sleep(Duration::from_secs(3)).await;
            assert_eq!(etcd.get(HELPER).await.unwrap().as_deref(), Some("a:1"));
            let lease = etcd.get(LEASE).await.unwrap();
            assert_ne!(lease, last);
            last = lease;
        }
        assert!(renewals.iter().all(|at| at.borrow().is_some()));
    }

    /// The time the engine keeps to is recorded once it says so, and again
    /// after etcd was put back from a copy without it. Never beside another's
    /// registration.
    #[tokio::test]
    async fn the_time_without_a_helper_is_recorded_with_each_registration() {
        let etcd = Arc::new(MemCoord::new());
        let (mut r, engine) = registered(&etcd).await;
        let after = Some(r.cfg.planner.restore_after_ms.to_string());
        r.record().await;
        assert_eq!(etcd.get(FENCE).await, Ok(None), "the engine did not answer yet");
        fence::learn(&engine, |e| e.stage = Stage::Kept);
        etcd.set_down(true);
        r.record().await;
        etcd.set_down(false);
        r.record().await;
        assert_eq!(etcd.get(FENCE).await, Ok(after.clone()));
        etcd.expire_leases();
        etcd.delete(FENCE).await.unwrap();
        r.record().await;
        assert_eq!(etcd.get(FENCE).await, Ok(None), "recorded beside that lease already");
        assert!(r.renew().await);
        let (_second, _) = registered(&etcd).await;
        r.record().await;
        assert_eq!(etcd.get(FENCE).await, Ok(None), "another registered since");
        assert!(r.renew().await);
        r.record().await;
        assert_eq!(etcd.get(FENCE).await, Ok(after));
    }

    /// An engine that waits for what it said to be recorded need not wait for
    /// the next renewal; nor does one that spoke before the helper listened.
    #[tokio::test(start_paused = true)]
    async fn what_the_engine_says_is_recorded_at_once() {
        let etcd = Arc::new(MemCoord::new());
        let (r, engine) = registered(&etcd).await;
        let voters = node_key(r.keys.voters_prefix(), r.cfg.node);
        tokio::spawn(r.keep(watch::Sender::new(None)));
        for (per_group, value) in [(Voters::ONE, "1"), (Voters::THREE, "3")] {
            fence::learn(&engine, |e| e.voters = Some(per_group));
            let mut news = engine.subscribe();
            let recorded = tokio::time::timeout(Duration::from_millis(100), news.wait_for(|e| e.recorded)).await;
            assert!(matches!(recorded, Ok(Ok(_))), "{per_group:?}");
            assert_eq!(etcd.get(&voters).await, Ok(Some(value.into())));
        }
    }

    /// An engine alone in its DC serves on however long its helper is silent. So
    /// etcd has no record then, or a planner on the next engine would go by
    /// it; nor after it was put back from a copy that has one.
    #[tokio::test]
    async fn an_engine_without_a_fence_leaves_no_record() {
        let etcd = Arc::new(MemCoord::new());
        let (mut r, engine) = registered(&etcd).await;
        fence::learn(&engine, |e| e.stage = Stage::Off);
        r.record().await;
        assert_eq!(etcd.get(FENCE).await, Ok(None));
        etcd.expire_leases();
        etcd.put(FENCE, "600000").await.unwrap();
        assert!(r.renew().await);
        r.record().await;
        assert_eq!(etcd.get(FENCE).await, Ok(None));
    }

    /// A helper is started again beside the one that runs, with the same
    /// config or another admin address: it ends at once, and the files and the
    /// registration of the first are as they were.
    #[tokio::test]
    async fn a_second_start_of_a_running_helper_ends_without_a_trace() {
        let dir = std::env::temp_dir().join(format!("plinth-second-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let data = dir.to_string_lossy().into_owned();
        files::reset_tmp(&data).await.unwrap();
        let part = files::tmp_path(&data, "part");
        std::fs::write(&part, b"being written").unwrap();
        let first = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut cfg = test_config();
        cfg.data_dir = data.clone();
        cfg.dc_etcd = vec!["http://127.0.0.1:1".into()];
        // Any variable that is set.
        (cfg.home_s3.access_key_env, cfg.home_s3.secret_key_env) = ("PATH".into(), "PATH".into());
        cfg.admin_addr = first.local_addr().unwrap().to_string();
        let start = async |cfg: &HelperConfig| tokio::time::timeout(Duration::from_secs(5), run::<plinth_kvtest::Kv>(cfg.clone())).await.expect("it goes on to etcd").unwrap_err();
        assert!(start(&cfg).await.contains("bind"));
        let _lock = disk::lock(&data).unwrap();
        cfg.admin_addr = "127.0.0.1:0".into();
        assert!(start(&cfg).await.contains("another helper runs"));
        assert!(part.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// True in a process whose open descriptors are capped at 128; in any other,
    /// runs `name` once in such a process and asserts it passes.
    fn without_fds(name: &str) -> bool {
        const LIMITED: &str = "PLINTH_TEST_LOW_NOFILE";
        if std::env::var_os(LIMITED).is_some() {
            return true;
        }
        let script = "ulimit -n 128 && exec \"$0\" --exact \"$1\" --test-threads=1";
        let run = std::process::Command::new("sh").args(["-c", script]).arg(std::env::current_exe().unwrap()).arg(name).env(LIMITED, "1").output().unwrap();
        let said = [run.stdout, run.stderr].concat();
        let said = String::from_utf8_lossy(&said);
        assert!(run.status.success() && said.contains("1 passed"), "without fds: {said}");
        false
    }

    /// A file that could not be checked for lack of descriptors is neither
    /// reported unhealed nor asked from the group's members, and stays free to
    /// be checked again once descriptors return.
    #[tokio::test]
    async fn an_unchecked_file_is_not_taken_for_damaged() {
        if !without_fds("tests::an_unchecked_file_is_not_taken_for_damaged") {
            return;
        }
        use plinth_core::cold::FileId;
        use plinth_core::{DcId, LogIndex};
        let dir = std::env::temp_dir().join(format!("plinth-heal-emfile-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let data = dir.to_string_lossy().into_owned();
        files::reset_tmp(&data).await.unwrap();
        let key = FileId::of(GroupId(1), LogIndex(3), b"whole").key();
        let path = dir.join(&key);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, b"whole").unwrap();
        let store = Arc::new(store::MemStore::new(DcId(1)));
        let (rt, mut reported) = runtime(&dir, vec![store.clone()]).await;
        let mut c = Core::new(vec![DcId(1)], 10);
        c.handle(CoreEvent::EngineUp);
        assert_eq!(c.handle(CoreEvent::Engine(FromEngine::Damaged { path: key.clone() })), vec![Action::Heal { path: key.clone() }]);
        tokio::task::spawn_blocking(|| ()).await.unwrap();
        let mut held = Vec::new();
        loop {
            match std::fs::File::open("/dev/null") {
                Ok(f) => held.push(f),
                Err(e) if e.raw_os_error() == Some(24) => break,
                Err(e) => panic!("open /dev/null: {e}"),
            }
        }
        rt.execute(Action::Heal { path: key.clone() });
        let event = tokio::time::timeout(Duration::from_secs(5), reported.recv()).await.expect("in time").unwrap();
        let mut replaced = Vec::new();
        let gap = heal::heal_into::<plinth_kvtest::Kv, _>(&[store], &data, key.clone(), &mut replaced).await;
        drop(held);
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(gap, None, "unchecked file must not ask members");
        assert!(replaced.is_empty());
        let actions = c.handle(event);
        assert!(!actions.iter().any(|a| matches!(a, Action::ToEngine(ToEngine::NotHealed { .. } | ToEngine::FileChanged { .. }) | Action::AskMembers(_))), "{actions:?}");
        assert_eq!(c.handle(CoreEvent::Engine(FromEngine::Damaged { path: key.clone() })), vec![Action::Heal { path: key }]);
    }

    /// Minimal `EngineFiles` for reindex tests: concatenates the old block
    /// head region and slice runs into the output block file.
    struct EchoFiles;

    impl EngineFiles for EchoFiles {
        type Old<'a> = &'a [u8];
        type Input<'a> = (Option<&'a [u8]>, &'a [Vec<u8>]);
        type Need = (String, u64, u64);
        type Built = plinth_core::engine::BlockDone;

        fn old_block(_file: plinth_core::cold::FileId, _at: u64, region: &[u8]) -> Self::Old<'_> {
            region
        }

        fn input<'a>(
            _group: GroupId,
            old: Option<Self::Old<'a>>,
            runs: &'a [Vec<u8>],
            _drain: &'a [plinth_core::LogIndex],
            _limits: plinth_core::control::BlockLimits,
        ) -> Self::Input<'a> {
            (old, runs)
        }

        fn need_range(need: &Self::Need) -> (&str, u64, u64) {
            (&need.0, need.1, need.2)
        }

        fn build(input: &Self::Input<'_>, _got: &std::collections::BTreeMap<Self::Need, Vec<u8>>, out: &mut Vec<u8>) -> Result<Self::Built, String> {
            let offset = out.len() as u64;
            if let Some(old) = input.0 {
                out.extend_from_slice(old);
            }
            for run in input.1 {
                out.extend_from_slice(run);
            }
            let len = out.len() as u64 - offset;
            Ok(plinth_core::engine::BlockDone { offset, len, sealed: 0, freed: Vec::new() })
        }

        fn built(built: Self::Built) -> Result<plinth_core::engine::BlockDone, Vec<Self::Need>> {
            Ok(built)
        }

        fn run_record(_run: &plinth_core::cmd::RunRef, _bytes: &[u8]) -> Result<Option<Self::Need>, String> {
            Ok(None)
        }

        fn carry_run(_run: &[u8], _record: Option<&[u8]>, _out: &mut Vec<u8>) -> Result<plinth_core::cmd::CarriedRun, String> {
            Err("unused".into())
        }

        fn carried_record(_run: &plinth_core::cmd::RunRef) -> Option<(Self::Need, Self::Need)> {
            None
        }

        fn finish_file(out: &mut Vec<u8>) -> (u64, u32) {
            (out.len() as u64, crc32c::crc32c(out))
        }

        fn check_file(_bytes: &[u8]) -> Result<(), String> {
            Ok(())
        }

        fn export_files(_unit: MoveUnit, _export: &[u8]) -> Result<Vec<plinth_core::engine::UnitFiles>, String> {
            Ok(Vec::new())
        }

        fn verify_side(_file: &mut dyn std::io::Read) -> std::io::Result<(plinth_core::LogIndex, plinth_core::LogTime)> {
            Err(std::io::Error::other("unused"))
        }

        fn unit_cold_files(_home: GroupId, _unit: &[u8], _f: &mut dyn FnMut(plinth_core::cold::FileId)) -> Result<(), String> {
            Ok(())
        }
    }

    /// A home-moved key's runs may still live in a foreign DC's S3 (for example
    /// after failover to a backup DC or loss/damage in `home_s3`): `Action::Reindex`
    /// falls back to that DC's store via `remote::stores_for`, and if a foreign
    /// file is absent everywhere it does not emit local `AskMembers` for the
    /// foreign group.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reindex_falls_back_to_remote_dc_s3_for_foreign_files() {
        use plinth_core::cmd::{ObjectRef, RunFile, RunRef};
        use plinth_core::cold::FileId;
        use plinth_core::control::BlockLimits;
        use plinth_core::{DcId, Key, LogIndex, LogTime};

        let dir = std::env::temp_dir().join(format!("plinth-reindex-remote-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        files::reset_tmp(&dir.to_string_lossy()).await.unwrap();

        let dc1_group = GroupId::in_dc(DcId(1), 1).unwrap();
        let dc3_group = GroupId::in_dc(DcId(3), 7).unwrap();
        let home = Arc::new(store::MemStore::new(DcId(1)));

        // Foreign block file (damaged in DC 1's home_s3) + foreign warm segment
        // (missing in DC 1's home_s3): both intact in DC 3's remote store.
        let blk_bytes = b"dc3-block-head";
        let blk_id = FileId::of(dc3_group, LogIndex(3), blk_bytes);
        home.insert(&blk_id.key(), blk_bytes.to_vec());
        home.damage(&blk_id.key());

        let seg_bytes = files::sealed(b"dc3-warm-slice");
        let seg_key = files::object_key(dc3_group, files::Kind::Warm, LogIndex(4));

        let mut cfg = test_config();
        cfg.data_dir = dir.to_string_lossy().into_owned();
        let (events, mut reported) = mpsc::channel(16);
        let etcd = EtcdCoord::connect(&["http://127.0.0.1:1".into()]).await.unwrap();
        let (_, view) = watch::channel(Arc::new(plinth_directory::ClusterView::default()));
        let remote = Arc::new(remote::RemoteStores::new(4));
        let dc3_cfg: config::S3Config = toml::from_str(
            "dc = 3\nendpoint = \"http://s3.3\"\nbucket = \"b\"\naccess_key_env = \"K\"\nsecret_key_env = \"S\"\n",
        )
        .unwrap();
        let blk_key = blk_id.key();
        let seg_bytes_copy = seg_bytes.clone();
        let held = remote
            .get(DcId(3), Some(dc3_cfg), move |_| {
                let (blk_key, seg_key, seg_bytes) = (blk_key.clone(), seg_key.clone(), seg_bytes_copy.clone());
                async move {
                    let s = store::MemStore::new(DcId(3));
                    s.insert(&blk_key, blk_bytes.to_vec());
                    s.insert(&seg_key, seg_bytes);
                    Ok::<_, String>(s)
                }
            })
            .await;
        assert!(held.is_some());

        let rt: Runtime<store::MemStore, EchoFiles> = Runtime {
            cfg: Arc::new(cfg),
            upload_slots: Arc::new(vec![Semaphore::new(4)]),
            move_slots: Arc::new(vec![Semaphore::new(MOVE_UPLOADS_MAX)]),
            moving: watch::channel(BTreeSet::new()).0,
            stores: Arc::new(vec![home.clone()]),
            remote,
            open_remote: |_| Box::pin(async { Err("no other DC".into()) }),
            discovery: None,
            events,
            out: mpsc::channel(16).0,
            statuses: watch::channel(Vec::new()).0,
            kept: jobs::KeptLists::default(),
            left: jobs::LeftGroups::new(KEEPERS),
            reindex_slots: Arc::new(Semaphore::new(1)),
            read_slots: jobs::read_slots(),
            merge_slots: Arc::new(Semaphore::new(MERGE_JOBS_MAX)),
            heal_slots: Arc::new(Semaphore::new(HEAL_JOBS_MAX)),
            store_slots: Arc::new(vec![Semaphore::new(STORE_JOBS_MAX)]),
            prune_slots: Arc::new(vec![Semaphore::new(PRUNE_JOBS_MAX)]),
            members: Arc::new(cluster::HelperCluster::new(view, Duration::from_secs(1))),
            moves: (etcd, EtcdKeys::default()),
            files: PhantomData,
        };

        let limits = BlockLimits {
            head_max: 4096,
            page_max: 1024,
            pts_since: LogTime(0),
            rid_since: LogTime(0),
            act_since: LogTime(0),
            compress: false,
        };
        let key = Key::new(7, 1);
        let runs = vec![
            RunRef {
                file: RunFile::Merged(ObjectRef { key: blk_id.key(), len: blk_id.len, crc: blk_id.crc }),
                offset: 0,
                len: blk_bytes.len() as u64,
            },
            RunRef {
                file: RunFile::Warm { group: dc3_group, seg: LogIndex(4) },
                offset: 0,
                len: 14,
            },
        ];
        rt.execute(Action::Reindex {
            group: dc1_group,
            gen: LogIndex(9),
            limits,
            drain: vec![],
            jobs: vec![(key, runs)],
            carry: vec![],
        });
        let done = tokio::time::timeout(Duration::from_secs(5), reported.recv()).await.expect("reindex in time");
        let Some(CoreEvent::ReindexDone { group, result, failed, lost }) = done else {
            panic!("expected ReindexDone");
        };
        assert_eq!(group, dc1_group);
        assert!(failed.is_empty(), "failed: {failed:?}");
        assert!(lost.is_empty(), "lost: {lost:?}");
        let built = result.expect("reindex should succeed via remote DC 3 store");
        assert_eq!(built.keys.len(), 1);
        let expected: Vec<u8> = [blk_bytes.as_slice(), &seg_bytes[..14]].concat();
        assert_eq!(home.get(&built.merged.key), Some(expected));

        // Missing in both local and remote stores: fails the key without
        // emitting local AskMembers for the foreign group.
        let missing_runs = vec![RunRef {
            file: RunFile::Warm { group: dc3_group, seg: LogIndex(99) },
            offset: 0,
            len: 4,
        }];
        rt.execute(Action::Reindex {
            group: dc1_group,
            gen: LogIndex(10),
            limits,
            drain: vec![],
            jobs: vec![(key, missing_runs)],
            carry: vec![],
        });
        let done = tokio::time::timeout(Duration::from_secs(5), reported.recv()).await.expect("reindex in time");
        let Some(CoreEvent::ReindexDone { result, failed, lost, .. }) = done else {
            panic!("expected ReindexDone");
        };
        assert!(result.is_err());
        assert_eq!(failed, vec![key]);
        assert!(lost.is_empty(), "foreign group must not be reported in local lost gaps: {lost:?}");

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `Action::NextSegment` requires `home_s3` to answer (so a lagging
    /// `backup_s3` never causes feed readers to skip warm segments absent from
    /// `backup_s3`), takes the lowest archived segment across `home_s3` and any
    /// answering `backup_s3`, and tolerates a `backup_s3` outage.
    #[tokio::test]
    async fn next_segment_falls_back_to_backup_store_and_takes_lowest_across_stores() {
        use crate::files::{object_key, object_prefix, Kind};
        use plinth_core::{DcId, LogIndex};

        let dir = std::env::temp_dir().join(format!("plinth-next-seg-backup-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let home = Arc::new(store::MemStore::new(DcId(1)));
        let backup = Arc::new(store::MemStore::new(DcId(2)));
        let g = GroupId(1);
        let prefix = object_prefix(g, Kind::Warm);
        // Segment 10 was lost from home_s3 (which only holds 20), while
        // backup_s3 still holds both 10 and 20.
        home.insert(&object_key(g, Kind::Warm, LogIndex(20)), b"seg20".to_vec());
        backup.insert(&object_key(g, Kind::Warm, LogIndex(10)), b"seg10".to_vec());
        backup.insert(&object_key(g, Kind::Warm, LogIndex(20)), b"seg20".to_vec());

        let (mut rt, _reported) = runtime(&dir, vec![home.clone(), backup.clone()]).await;
        let (out_tx, mut out_rx) = mpsc::channel(16);
        rt.out = out_tx;

        // Path A: home_s3 outage -> must return Err rather than trusting
        // backup_s3 alone (which may lag behind home_s3 and skip segments).
        *store::lock(&home.fail_lists) = u32::MAX;
        rt.execute(Action::NextSegment {
            request: 1,
            group: g,
            prefix: prefix.clone(),
            after: LogIndex(5),
            read: LogIndex(5),
            below: None,
        });
        let ans = tokio::time::timeout(Duration::from_secs(5), out_rx.recv()).await.expect("answered").unwrap();
        assert!(
            matches!(ans, ToEngine::NextSegment { request: 1, result: Err(_) }),
            "home_s3 outage must error instead of answering from backup_s3 alone: {ans:?}"
        );

        // Path B: home_s3 healthy but missing 10 (returns 20), backup_s3 has 10 ->
        // must return 10, never silently skipping to 20.
        *store::lock(&home.fail_lists) = 0;
        rt.execute(Action::NextSegment {
            request: 2,
            group: g,
            prefix: prefix.clone(),
            after: LogIndex(5),
            read: LogIndex(5),
            below: None,
        });
        let ans = tokio::time::timeout(Duration::from_secs(5), out_rx.recv()).await.expect("answered").unwrap();
        assert_eq!(ans, ToEngine::NextSegment { request: 2, result: Ok(Some(LogIndex(10))) });

        // Path C: backup_s3 outage while home_s3 is healthy -> home_s3 still answers.
        *store::lock(&backup.fail_lists) = u32::MAX;
        rt.execute(Action::NextSegment {
            request: 3,
            group: g,
            prefix,
            after: LogIndex(5),
            read: LogIndex(5),
            below: None,
        });
        let ans = tokio::time::timeout(Duration::from_secs(5), out_rx.recv()).await.expect("answered").unwrap();
        assert_eq!(ans, ToEngine::NextSegment { request: 3, result: Ok(Some(LogIndex(20))) });

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// On helper restart, the startup upload sweep must also sweep non-home
    /// (`backup_s3`) stores (uploading `Warm` and `Side` before `Snapshot`) so
    /// non-learner groups whose engine already dropped `Warm`/`Side` after
    /// `home_s3` verification still deliver prerequisites to `backup_s3`.
    #[tokio::test(flavor = "multi_thread")]
    async fn startup_sweep_uploads_backup_warm_and_side_before_snapshot() {
        use crate::files::{local_path, object_key, side_key, Kind};
        use plinth_core::{DcId, LogIndex, LogTime};

        let dir = std::env::temp_dir().join(format!("plinth-backup-sweep-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let data = dir.to_string_lossy().into_owned();
        files::reset_tmp(&data).await.unwrap();

        let g = GroupId(1);
        let seg = files::sealed(b"warm45");
        let mut st = plinth_state::State::<plinth_kvtest::Kv>::new(g, DcId(1), &plinth_core::config::Tune::default());
        st.apply(LogIndex(50), 1, LogTime(100), &[], &mut plinth_state::Effects::default());
        st.snapshot_begin().unwrap();
        let mut snap = Vec::new();
        while let Some(chunk) = st.snapshot_next(1 << 20) {
            snap.extend_from_slice(&chunk);
        }
        let (side_idx, side_time) = st.side_begin();
        assert_eq!((side_idx, side_time), (LogIndex(50), LogTime(100)));
        let mut side = Vec::new();
        while let Some(chunk) = st.side_next(1 << 20) {
            side.extend_from_slice(&chunk);
        }

        let write_rel = |rel: &str, bytes: &[u8]| {
            let p = dir.join(rel);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(p, bytes).unwrap();
        };
        write_rel(&local_path(g, Kind::Warm, LogIndex(45)), &seg);
        write_rel(&local_path(g, Kind::Sec, LogIndex(50)), &side);
        write_rel(&local_path(g, Kind::Snap, LogIndex(50)), &snap);

        let home = Arc::new(store::MemStore::new(DcId(1)));
        let backup = Arc::new(store::MemStore::new(DcId(2)));
        let warm_key = object_key(g, Kind::Warm, LogIndex(45));
        let sec_key = side_key(g, LogIndex(50), LogTime(100));
        let snap_key = object_key(g, Kind::Snap, LogIndex(50));
        // Home already verified Warm(45) and Side(50) before restart; backup lacks all three.
        home.insert(&warm_key, seg.clone());
        home.insert(&sec_key, side.clone());

        let mut cfg = test_config();
        cfg.data_dir = data;
        cfg.upload.retry_min_ms = 1;
        cfg.upload.retry_max_ms = 5;
        let slots = Arc::new(vec![Semaphore::new(2), Semaphore::new(2)]);
        let (_statuses, statuses) = watch::channel(Vec::new());
        let (events_tx, _events_rx) = mpsc::channel(16);
        spawn_background::<plinth_kvtest::Kv, _>(
            &cfg,
            &[home.clone(), backup.clone()],
            slots,
            statuses,
            jobs::KeptLists::default(),
            jobs::LeftGroups::new(KEEPERS),
            events_tx,
        );

        let began = std::time::Instant::now();
        while began.elapsed() < Duration::from_secs(2) {
            if backup.get(&warm_key).is_some() && backup.get(&sec_key).is_some() && backup.get(&snap_key).is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(backup.get(&warm_key), Some(seg), "backup startup sweep must upload Warm(45)");
        assert_eq!(backup.get(&sec_key), Some(side), "backup startup sweep must upload Side(50)");
        assert_eq!(backup.get(&snap_key), Some(snap), "backup startup sweep must upload Snapshot(50)");
    }

    /// A hanging `backup_s3` at startup must not delay `home_s3`'s startup
    /// sweep, and once `backup_s3` recovers its startup sweep notifies `Core`
    /// with `CoreEvent::BackupSweepDone`.
    #[tokio::test(flavor = "multi_thread")]
    async fn hanging_backup_store_does_not_block_home_startup_sweep() {
        use crate::files::{local_path, object_key, Kind};
        use plinth_core::{DcId, LogIndex};

        let dir = std::env::temp_dir().join(format!("plinth-home-sweep-indep-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let data = dir.to_string_lossy().into_owned();
        files::reset_tmp(&data).await.unwrap();

        let g = GroupId(1);
        let seg = files::sealed(b"warm10");
        let p = dir.join(local_path(g, Kind::Warm, LogIndex(10)));
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, &seg).unwrap();
        // A snapshot at index 10 marks segment 10 as closed (not open).
        let mut st = plinth_state::State::<plinth_kvtest::Kv>::new(g, DcId(1), &plinth_core::config::Tune::default());
        st.snapshot_begin().unwrap();
        let mut snap = Vec::new();
        while let Some(chunk) = st.snapshot_next(1 << 20) {
            snap.extend_from_slice(&chunk);
        }
        let sp = dir.join(local_path(g, Kind::Snap, LogIndex(10)));
        std::fs::create_dir_all(sp.parent().unwrap()).unwrap();
        std::fs::write(&sp, &snap).unwrap();

        let home = Arc::new(store::MemStore::new(DcId(1)));
        let backup = Arc::new(store::MemStore::new(DcId(2)));
        *store::lock(&backup.hangs) = true;
        let warm_key = object_key(g, Kind::Warm, LogIndex(10));

        let mut cfg = test_config();
        cfg.data_dir = data;
        cfg.upload.retry_min_ms = 1;
        cfg.upload.retry_max_ms = 5;
        let slots = Arc::new(vec![Semaphore::new(2), Semaphore::new(2)]);
        let (_statuses, statuses) = watch::channel(Vec::new());
        let (events_tx, events_rx) = mpsc::channel(16);
        spawn_background::<plinth_kvtest::Kv, _>(
            &cfg,
            &[home.clone(), backup.clone()],
            slots,
            statuses,
            jobs::KeptLists::default(),
            jobs::LeftGroups::new(KEEPERS),
            events_tx,
        );

        let began = std::time::Instant::now();
        while began.elapsed() < Duration::from_secs(2) && home.get(&warm_key).is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(home.get(&warm_key), Some(seg), "home startup sweep must finish even while backup hangs");
        assert!(backup.get(&warm_key).is_none());

        // Also confirm a healthy backup store emits BackupSweepDone { store: 1 }.
        let healthy_backup = Arc::new(store::MemStore::new(DcId(2)));
        let slots2 = Arc::new(vec![Semaphore::new(2), Semaphore::new(2)]);
        let (_statuses2, statuses2) = watch::channel(Vec::new());
        let (events_tx2, mut events_rx2) = mpsc::channel(16);
        spawn_background::<plinth_kvtest::Kv, _>(
            &cfg,
            &[home.clone(), healthy_backup.clone()],
            slots2,
            statuses2,
            jobs::KeptLists::default(),
            jobs::LeftGroups::new(KEEPERS),
            events_tx2,
        );
        let done = tokio::time::timeout(Duration::from_secs(2), async {
            while let Some(ev) = events_rx2.recv().await {
                if matches!(ev, CoreEvent::BackupSweepDone { store: 1, .. }) {
                    return true;
                }
            }
            false
        })
        .await;
        drop(events_rx);
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(done, Ok(true), "backup startup sweep must notify Core with BackupSweepDone");
    }

    /// When startup backup `upload_sweep` fails to upload a pre-restart `Warm`
    /// segment or `Side` part (e.g. damaged on local disk), `BackupSweepDone`
    /// must NOT release held dependent `Snapshot(50)`/`Base(50)` uploads to
    /// `backup_s3` without the missing prerequisite.
    #[tokio::test(flavor = "multi_thread")]
    async fn startup_backup_sweep_failures_do_not_release_held_snapshot_or_base() {
        use crate::core::{UploadJob, UploadWhat};
        use crate::files::{local_path, object_key, side_key, Kind};
        use plinth_core::{DcId, LogIndex, LogTime};

        let split = |actions: Vec<Action>| -> (Option<UploadJob>, Option<UploadJob>) {
            let mut home = None;
            let mut backup = None;
            for a in actions {
                let Action::Upload(j) = a else { continue };
                if j.store == 0 {
                    home = Some(j);
                } else if j.store == 1 {
                    backup = Some(j);
                }
            }
            (home, backup)
        };

        let g = GroupId(1);
        let good_warm = files::sealed(b"warm45");
        let mut st = plinth_state::State::<plinth_kvtest::Kv>::new(g, DcId(1), &plinth_core::config::Tune::default());
        st.apply(LogIndex(50), 1, LogTime(100), &[], &mut plinth_state::Effects::default());
        st.snapshot_begin().unwrap();
        let mut snap = Vec::new();
        while let Some(chunk) = st.snapshot_next(1 << 20) {
            snap.extend_from_slice(&chunk);
        }
        let (side_idx, side_time) = st.side_begin();
        assert_eq!((side_idx, side_time), (LogIndex(50), LogTime(100)));
        let mut good_side = Vec::new();
        while let Some(chunk) = st.side_next(1 << 20) {
            good_side.extend_from_slice(&chunk);
        }

        // Case 1: damaged local Warm(45) at restart; Side(50) and Snapshot(50) intact.
        {
            let dir = std::env::temp_dir().join(format!("plinth-backup-sweep-fail-warm-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            let data = dir.to_string_lossy().into_owned();
            files::reset_tmp(&data).await.unwrap();
            let write_rel = |rel: &str, bytes: &[u8]| {
                let p = dir.join(rel);
                std::fs::create_dir_all(p.parent().unwrap()).unwrap();
                std::fs::write(p, bytes).unwrap();
            };
            let warm_rel = local_path(g, Kind::Warm, LogIndex(45));
            write_rel(&warm_rel, b"corrupt warm bytes");
            write_rel(&local_path(g, Kind::Sec, LogIndex(50)), &good_side);
            write_rel(&local_path(g, Kind::Snap, LogIndex(50)), &snap);

            let home = Arc::new(store::MemStore::new(DcId(1)));
            let backup = Arc::new(store::MemStore::new(DcId(2)));
            home.insert(&object_key(g, Kind::Warm, LogIndex(45)), good_warm.clone());
            home.insert(&side_key(g, LogIndex(50), LogTime(100)), good_side.clone());

            let mut core = Core::new(vec![DcId(1), DcId(2)], 16);
            core.handle(CoreEvent::EngineUp);
            core.wait_for_backup_sweeps();
            let (snap_h, snap_b) = split(core.handle(CoreEvent::Engine(FromEngine::Upload {
                group: g,
                object: Uploaded::Snapshot { index: LogIndex(50) },
                path: local_path(g, Kind::Snap, LogIndex(50)),
                sum: Some((30, 50)),
            })));
            assert!(snap_b.is_none());
            core.handle(CoreEvent::UploadDone { job: snap_h.expect("snap home"), result: Ok((30, 50)) });
            let (base_h, base_b) = split(core.handle(CoreEvent::MergeDone { group: g, result: Ok(Some(LogIndex(50))) }));
            assert!(base_b.is_none());
            core.handle(CoreEvent::UploadDone { job: base_h.expect("base home"), result: Ok((40, 50)) });

            let mut cfg = test_config();
            cfg.data_dir = data;
            cfg.upload.retry_min_ms = 1;
            cfg.upload.retry_max_ms = 5;
            let slots = Arc::new(vec![Semaphore::new(2), Semaphore::new(2)]);
            let (_statuses, statuses) = watch::channel(Vec::new());
            let (events_tx, mut events_rx) = mpsc::channel(16);
            spawn_background::<plinth_kvtest::Kv, _>(
                &cfg,
                &[home.clone(), backup.clone()],
                slots,
                statuses,
                jobs::KeptLists::default(),
                jobs::LeftGroups::new(KEEPERS),
                events_tx,
            );
            let sweep_ev = tokio::time::timeout(Duration::from_secs(5), async {
                while let Some(ev) = events_rx.recv().await {
                    if matches!(ev, CoreEvent::BackupSweepDone { store: 1, .. }) {
                        return Some(ev);
                    }
                }
                None
            })
            .await
            .expect("backup sweep done")
            .expect("BackupSweepDone");
            let acts = core.handle(sweep_ev);
            assert!(
                !acts.iter().any(|a| matches!(
                    a,
                    Action::Upload(j)
                        if j.store == 1 && matches!(j.what, UploadWhat::Engine(Uploaded::Snapshot { .. }) | UploadWhat::Base(_))
                )),
                "BackupSweepDone must not release Snapshot(50)/Base(50) when Warm(45) failed sweep: {acts:?}"
            );
            assert!(acts.contains(&Action::Heal { path: warm_rel.clone() }), "must heal lacking Warm(45): {acts:?}");

            // Once Warm(45) heals and uploads to backup, Snapshot(50) and Base(50) release.
            let (_, warm_retry) = split(core.handle(CoreEvent::HealDone { path: warm_rel, result: Ok(()) }));
            let warm_retry = warm_retry.expect("HealDone must retry lacking Warm(45) on backup");
            assert_eq!(warm_retry.what, UploadWhat::Engine(Uploaded::Warm { index: LogIndex(45) }));
            let released = core.handle(CoreEvent::UploadDone { job: warm_retry, result: Ok((10, 45)) });
            assert!(
                released.iter().any(|a| matches!(a, Action::Upload(j) if j.store == 1 && j.what == UploadWhat::Engine(Uploaded::Snapshot { index: LogIndex(50) }))),
                "Snapshot(50) must release after Warm(45) succeeds: {released:?}"
            );
            assert!(
                released.iter().any(|a| matches!(a, Action::Upload(j) if j.store == 1 && j.what == UploadWhat::Base(LogIndex(50)))),
                "Base(50) must release after Warm(45) succeeds: {released:?}"
            );
            drop(events_rx);
            let _ = std::fs::remove_dir_all(&dir);
        }

        // Case 2: damaged local Side(50) at restart; Warm(45) and Snapshot(50) intact.
        {
            let dir = std::env::temp_dir().join(format!("plinth-backup-sweep-fail-side-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            let data = dir.to_string_lossy().into_owned();
            files::reset_tmp(&data).await.unwrap();
            let write_rel = |rel: &str, bytes: &[u8]| {
                let p = dir.join(rel);
                std::fs::create_dir_all(p.parent().unwrap()).unwrap();
                std::fs::write(p, bytes).unwrap();
            };
            write_rel(&local_path(g, Kind::Warm, LogIndex(45)), &good_warm);
            write_rel(&local_path(g, Kind::Sec, LogIndex(50)), b"corrupt side bytes");
            write_rel(&local_path(g, Kind::Snap, LogIndex(50)), &snap);

            let home = Arc::new(store::MemStore::new(DcId(1)));
            let backup = Arc::new(store::MemStore::new(DcId(2)));
            home.insert(&object_key(g, Kind::Warm, LogIndex(45)), good_warm.clone());
            home.insert(&side_key(g, LogIndex(50), LogTime(100)), good_side.clone());

            let mut core = Core::new(vec![DcId(1), DcId(2)], 16);
            core.handle(CoreEvent::EngineUp);
            core.wait_for_backup_sweeps();
            let (snap_h, snap_b) = split(core.handle(CoreEvent::Engine(FromEngine::Upload {
                group: g,
                object: Uploaded::Snapshot { index: LogIndex(50) },
                path: local_path(g, Kind::Snap, LogIndex(50)),
                sum: Some((30, 50)),
            })));
            assert!(snap_b.is_none());
            core.handle(CoreEvent::UploadDone { job: snap_h.expect("snap home"), result: Ok((30, 50)) });
            let (base_h, base_b) = split(core.handle(CoreEvent::MergeDone { group: g, result: Ok(Some(LogIndex(50))) }));
            assert!(base_b.is_none());
            core.handle(CoreEvent::UploadDone { job: base_h.expect("base home"), result: Ok((40, 50)) });

            let mut cfg = test_config();
            cfg.data_dir = data;
            cfg.upload.retry_min_ms = 1;
            cfg.upload.retry_max_ms = 5;
            let slots = Arc::new(vec![Semaphore::new(2), Semaphore::new(2)]);
            let (_statuses, statuses) = watch::channel(Vec::new());
            let (events_tx, mut events_rx) = mpsc::channel(16);
            spawn_background::<plinth_kvtest::Kv, _>(
                &cfg,
                &[home.clone(), backup.clone()],
                slots,
                statuses,
                jobs::KeptLists::default(),
                jobs::LeftGroups::new(KEEPERS),
                events_tx,
            );
            let sweep_ev = tokio::time::timeout(Duration::from_secs(5), async {
                while let Some(ev) = events_rx.recv().await {
                    if matches!(ev, CoreEvent::BackupSweepDone { store: 1, .. }) {
                        return Some(ev);
                    }
                }
                None
            })
            .await
            .expect("backup sweep done")
            .expect("BackupSweepDone");
            let acts = core.handle(sweep_ev);
            assert!(
                !acts.iter().any(|a| matches!(
                    a,
                    Action::Upload(j)
                        if j.store == 1 && matches!(j.what, UploadWhat::Engine(Uploaded::Snapshot { .. }) | UploadWhat::Base(_))
                )),
                "BackupSweepDone must not release Snapshot(50)/Base(50) when Side(50) failed sweep: {acts:?}"
            );
            // A subsequent engine retry of Snapshot(50) also must not upload without Side(50).
            let (snap50_retry_h, snap50_retry_b) = split(core.handle(CoreEvent::Engine(FromEngine::Upload {
                group: g,
                object: Uploaded::Snapshot { index: LogIndex(50) },
                path: local_path(g, Kind::Snap, LogIndex(50)),
                sum: Some((30, 50)),
            })));
            assert!(snap50_retry_b.is_none(), "retried Snapshot(50) must stay blocked while Side(50) is missing on backup");
            if let Some(h) = snap50_retry_h {
                core.handle(CoreEvent::UploadDone { job: h, result: Ok((30, 50)) });
            }

            // Later Side(60)/Snapshot(60)/Base(60) are not wedged and trigger Cleanup(60).
            let (s60_h, s60_b) = split(core.handle(CoreEvent::Engine(FromEngine::Upload {
                group: g,
                object: Uploaded::Side { index: LogIndex(60), time: LogTime(200) },
                path: local_path(g, Kind::Sec, LogIndex(60)),
                sum: Some((20, 60)),
            })));
            core.handle(CoreEvent::UploadDone { job: s60_h.expect("side60 home"), result: Ok((20, 60)) });
            core.handle(CoreEvent::UploadDone { job: s60_b.expect("side60 backup"), result: Ok((20, 60)) });
            let (snap60_h, snap60_b) = split(core.handle(CoreEvent::Engine(FromEngine::Upload {
                group: g,
                object: Uploaded::Snapshot { index: LogIndex(60) },
                path: local_path(g, Kind::Snap, LogIndex(60)),
                sum: Some((30, 60)),
            })));
            core.handle(CoreEvent::UploadDone { job: snap60_h.expect("snap60 home"), result: Ok((30, 60)) });
            core.handle(CoreEvent::UploadDone { job: snap60_b.expect("snap60 backup"), result: Ok((30, 60)) });
            let (base60_h, base60_b) = split(core.handle(CoreEvent::MergeDone { group: g, result: Ok(Some(LogIndex(60))) }));
            assert!(core.handle(CoreEvent::UploadDone { job: base60_h.expect("base60 home"), result: Ok((40, 60)) }).is_empty());
            assert_eq!(
                core.handle(CoreEvent::UploadDone { job: base60_b.expect("base60 backup"), result: Ok((40, 60)) }),
                vec![Action::Cleanup { group: g, base: LogIndex(60) }]
            );
            drop(events_rx);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}
