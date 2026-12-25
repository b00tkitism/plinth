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
use crate::jobs::Backoff;
use crate::store::{ObjectStore, S3Store};
use plinth_directory::keys::{node_key, EtcdKeys};
use plinth_core::control::{GroupStatus, Role, ToEngine};
use plinth_core::engine::EngineFiles;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;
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

/// How often a helper checks its DC's discovery entry.
const PUBLISH_EVERY: Duration = Duration::from_secs(10);

/// Keep this DC's discovery entry current: its front doors from its own
/// view, its S3 and feed relay. Every helper of the DC does it, by
/// compare-and-swap, so a lost race is simply retried next round. A view not
/// read from etcd yet does not name this helper, and would show no door.
async fn publish_entry<C: Coord>(found: Arc<discovery::Discovery<C>>, cfg: HelperConfig, mut view: watch::Receiver<Arc<plinth_directory::ClusterView>>) {
    let Some(d) = cfg.discovery.clone() else { return };
    let key = discovery::dc_key(&found.root, cfg.dc);
    loop {
        let v = view.borrow_and_update().clone();
        if v.helpers.contains_key(&cfg.node) {
            let entry = discovery::DcEntry { claim: d.claim.clone(), doors: discovery::doors_of(&v.peers, &v.helpers), s3: Some(cfg.home_s3.clone()), feed_relay: d.feed_relay.clone() };
            match discovery::publish(&found.coord, &key, &entry).await {
                Ok(discovery::Published::Claimed(other)) => eprintln!("plinth-helper: DC {} is claimed by {other:?} in discovery: not published", cfg.dc.0),
                Ok(_) => {}
                Err(e) => eprintln!("plinth-helper: discovery publish: {e}"),
            }
        }
        let _ = tokio::time::timeout(PUBLISH_EVERY, view.changed()).await;
    }
}

/// Run the helper until a fatal error.
pub async fn run<F: EngineFiles>(cfg: HelperConfig) -> Result<(), String> {
    files::reset_tmp(&cfg.data_dir).await.map_err(|e| format!("temp dir in {}: {e}", cfg.data_dir))?;
    let mut stores = vec![Arc::new(S3Store::new(&cfg.home_s3).await?)];
    if let Some(s) = &cfg.backup_s3 {
        stores.push(Arc::new(S3Store::new(s).await?));
    }
    let keys = EtcdKeys::new(F::ETCD_ROOT);
    let etcd = EtcdCoord::connect(&cfg.dc_etcd).await.map_err(|e| e.to_string())?;
    let (began, lease) = enroll(&etcd, &keys, &cfg).await?;
    let (renewed_tx, renewed) = watch::channel(Some(began));
    tokio::spawn(keep_registered(etcd.clone(), Registration::of(&keys, &cfg), lease, renewed_tx));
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
    let fence = link::Fence::for_restores(cfg.planner.restore_after_ms, renewed, etcd.clone(), keys.clone());
    let of_engine = (node_key(keys.fences_prefix(), cfg.node), node_key(keys.voters_prefix(), cfg.node));
    tokio::spawn(fence::record(etcd.clone(), of_engine, cfg.planner.restore_after_ms, fence.told.clone()));
    let marks = space::Marks { low_pct: cfg.disk_low_pct, stop_pct: cfg.disk_stop_pct };
    let (space_tx, space) = watch::channel(marks.first(&cfg.data_dir));
    tokio::spawn(space::watch(cfg.data_dir.clone(), marks, space_tx));
    tokio::spawn(space::publish(etcd.clone(), node_key(keys.space_prefix(), cfg.node), space.clone()));
    tokio::spawn(link::run(cfg.engine_control_addr.clone(), cfg.node, views, out_rx, events_tx.clone(), fence, space));

    let listener = tokio::net::TcpListener::bind(&cfg.admin_addr).await.map_err(|e| format!("bind {}: {e}", cfg.admin_addr))?;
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
    let (status_tx, status_rx) = watch::channel(Vec::<GroupStatus>::new());
    let (kept, left) = (jobs::KeptLists::default(), jobs::LeftGroups::default());
    spawn_background::<F, _>(&cfg, &stores, upload_slots.clone(), status_rx, kept.clone(), left.clone(), events_tx.clone());

    let store_dcs = stores.iter().map(|s| s.dc()).collect();
    let mut core = Core::new(store_dcs, cfg.upload.queue_max);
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
        reindex_slots: Arc::new(Semaphore::new(slots)),
        heal_slots: Arc::new(Semaphore::new(HEAL_JOBS_MAX)),
        store_slots,
        prune_slots,
        members,
        moves: (etcd.clone(), keys.clone()),
        files: PhantomData,
    };
    while let Some(ev) = events_rx.recv().await {
        for action in core.handle(ev) {
            rt.execute(action);
        }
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
            Ok::<_, disk::ClaimError>(register(etcd, keys, cfg).await?)
        };
        // A step cut short is done over: both only write what is not there.
        let why = match tokio::time::timeout(ENROLL_TRY, attempt).await {
            Ok(Ok(lease)) => return Ok((began, lease)),
            Ok(Err(disk::ClaimError::Disk(why))) => return Err(why),
            Ok(Err(disk::ClaimError::Etcd(e))) => e.to_string(),
            Err(_) => "no answer".into(),
        };
        if tries % ENROLL_LOG_EVERY == 0 {
            eprintln!("plinth-helper: waiting for etcd: {why}");
        }
        tries += 1;
        tokio::time::sleep(ENROLL_PAUSE).await;
    }
}

/// A helper's entry in its DC's etcd. It is leased: it goes away within
/// `HELPER_LEASE_SECS` of the helper dying. Which lease it was stays there: a
/// planner that waits for this helper sees that it was back meanwhile.
struct Registration {
    key: String,
    addr: String,
    lease_key: String,
}

impl Registration {
    fn of(keys: &EtcdKeys, cfg: &HelperConfig) -> Self {
        Self { key: node_key(keys.helpers_prefix(), cfg.node), addr: cfg.admin_addr.clone(), lease_key: node_key(keys.leases_prefix(), cfg.node) }
    }

    /// Write the entry under a new lease, which is returned.
    async fn write<K: Coord>(&self, etcd: &K) -> Result<i64, coord::CoordError> {
        etcd.put_leased(&self.key, &self.addr, &self.lease_key, HELPER_LEASE_SECS).await
    }
}

/// Register the engine's and helper's addresses in the DC's etcd, and how long
/// the engine may serve without this helper, before it hears of that. The
/// helper's entry goes with it ([`Registration`]), so placement stops counting
/// the node. The engine's entries stay (the engine outlives a helper
/// restart). Returns the lease.
async fn register<K: Coord>(etcd: &K, keys: &EtcdKeys, cfg: &HelperConfig) -> Result<i64, coord::CoordError> {
    fence::before(etcd, &node_key(keys.fences_prefix(), cfg.node), cfg.planner.restore_after_ms).await?;
    etcd.put(&node_key(keys.peers_prefix(), cfg.node), &cfg.engine_peer_addr).await?;
    etcd.put(&node_key(keys.clients_prefix(), cfg.node), &cfg.engine_client_addr).await?;
    let reader = node_key(keys.readers_prefix(), cfg.node);
    if cfg.engine_read_only {
        etcd.put(&reader, "").await?;
    } else {
        etcd.delete(&reader).await?;
    }
    Registration::of(keys, cfg).write(etcd).await
}

/// Keep the helper registered: renew its lease three times
/// per lease life, forever. `renewed` gets the start of each renewal that
/// succeeded (the lease lives at least until then: `link::Fence`).
async fn keep_registered<K: Coord>(etcd: K, entry: Registration, lease: i64, renewed: watch::Sender<Option<tokio::time::Instant>>) {
    let mut lease = Some(lease);
    loop {
        tokio::time::sleep(Duration::from_secs(HELPER_LEASE_SECS.unsigned_abs() / 3)).await;
        let began = tokio::time::Instant::now();
        let (next, ok) = renew(&etcd, &entry, lease).await;
        lease = next;
        if ok {
            renewed.send_replace(Some(began));
        }
    }
}

/// One renewal of the registration; returns the lease to renew next time
/// (`None`: register again next time) and whether the lease is known to
/// live. A lease that expired anyway (etcd unreachable too long) is granted
/// again with the entry written again.
async fn renew<K: Coord>(etcd: &K, entry: &Registration, lease: Option<i64>) -> (Option<i64>, bool) {
    if let Some(id) = lease {
        match etcd.keep_alive(id).await {
            Ok(true) => return (Some(id), true),
            Ok(false) => eprintln!("plinth-helper: registration lease expired; registering again"),
            // Not known to be gone: renewed next time.
            Err(e) => {
                eprintln!("plinth-helper: renewing the registration: {e}");
                return (Some(id), false);
            }
        }
    }
    match entry.write(etcd).await {
        Ok(id) => (Some(id), true),
        Err(e) => {
            eprintln!("plinth-helper: registering: {e}");
            (None, false)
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

    // The other stores get what they lack from the comparisons.
    let (data, home) = (cfg.data_dir.clone(), stores[..1].to_vec());
    tokio::spawn(async move {
        let n = jobs::upload_sweep::<F, S>(&home, &data, backoff, &upload_slots).await;
        if n > 0 {
            eprintln!("plinth-helper: start-up sweep uploaded {n} files");
        }
    });

    let data = cfg.data_dir.clone();
    let home = stores[0].clone();
    let every = Duration::from_millis(cfg.upload.keeper_sync_ms.max(100));
    let (gc_statuses, prune_statuses) = (statuses.clone(), statuses.clone());
    let keeper_events = events.clone();
    let keeper_window = Duration::from_millis(cfg.warm_window_ms);
    // Read live just before a removal: the pass's list may be older.
    let live = statuses.clone();
    let leads: jobs::Leads = Arc::new(move |g| live.borrow().iter().any(|s| s.group == g && s.role == Role::Leader));
    let mut keeper = jobs::Keeper::new(keeper_window).with_leads(leads);
    let mut collector = jobs::Collector::new(kept).with_keeper(&keeper);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(every).await;
            // First: a group on a list read after this is there again.
            keeper.forget(&std::mem::take(&mut *store::lock(&left)));
            let list = statuses.borrow().clone();
            if let Err(e) = keeper.sync(home.as_ref(), &data, &list).await {
                eprintln!("plinth-helper: keeper sync: {e}");
            }
            // Also after an error: files written before it count.
            tell_changed(&keeper_events, keeper.take_changed()).await;
            let gaps = keeper.take_gaps();
            if !gaps.is_empty() {
                let _ = keeper_events.send(CoreEvent::Gaps(gaps)).await;
            }
        }
    });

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

/// Damaged files checked at once (each is read whole).
const HEAL_JOBS_MAX: usize = 2;

/// Groups whose files are stored again in one store at once (each file is read
/// whole). A job waits as long as the store refuses writes.
const STORE_JOBS_MAX: usize = 2;

/// Groups whose old snapshots are deleted from one store at once (a busy one's
/// hour is more than a hundred deletes, one after another).
const PRUNE_JOBS_MAX: usize = 8;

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
    /// For the keeper's next pass: the groups this engine left.
    left: jobs::LeftGroups,
    /// Upload slots per store (index as `stores`); an upload holds one
    /// while it reads and sends, never while it waits to retry.
    upload_slots: Arc<Vec<Semaphore>>,
    /// Reindex jobs running at once (each holds up to
    /// `jobs::REINDEX_BYTES_MAX` of inputs in memory).
    reindex_slots: Arc<Semaphore>,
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
                let (cfg, events, slots) = (self.cfg.clone(), self.events.clone(), self.upload_slots.clone());
                tokio::spawn(async move {
                    let Some(slots) = slots.get(job.store) else { return };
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
                store::lock(&self.left).insert(group);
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
                    let result = match stores.first() {
                        Some(store) => jobs::next_segment(store.as_ref(), &cfg.data_dir, group, &prefix, (after, read, below)).await,
                        None => Err("no store".into()),
                    };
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
                // The leader here keeps a RAM cache: the base needs its sidecar.
                let pidx = self.statuses.borrow().iter().any(|s| s.group == group && s.snap_floor.is_some());
                tokio::spawn(async move {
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
                let ((etcd, keys), events) = (self.moves.clone(), self.events.clone());
                tokio::spawn(async move {
                    // On an error the next status asks again.
                    let undone = tokio::time::timeout(FIND_MOVE_MAX, homemove::was_undone(&etcd, &keys, unit)).await;
                    if let Ok(Ok(true)) = undone {
                        let _ = events.send(CoreEvent::MoveUndone { group, unit, epoch }).await;
                    }
                });
            }
            Action::Statuses(list) => {
                self.statuses.send_replace(list);
            }
            Action::KeptBlocks(group, list) => {
                store::lock(&self.kept).insert(group, list);
            }
            Action::Reindex { group, gen, limits, drain, jobs: work, carry } => {
                let (cfg, events, stores) = (self.cfg.clone(), self.events.clone(), self.stores.clone());
                let (permits, slots) = (self.reindex_slots.clone(), self.upload_slots.clone());
                tokio::spawn(async move {
                    // Its own pool; its uploads take the stores' slots too.
                    let Ok(_permit) = permits.acquire_owned().await else { return };
                    let job = jobs::Reindex { group, gen, limits, drain: &drain, jobs: &work, carry: &carry };
                    let mut unread = jobs::Unread::default();
                    let result = jobs::reindex::<F, S>(&stores, &cfg.data_dir, &job, backoff(&cfg), &slots, &mut unread).await;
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
        spawn_background::<plinth_kvtest::Kv, _>(&cfg, &stores, slots, statuses, jobs::KeptLists::default(), jobs::LeftGroups::default(), events);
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
            stores: Arc::new(stores),
            remote: Arc::new(remote::RemoteStores::new(1)),
            open_remote: |_| Box::pin(async { Err("no other DC".into()) }),
            discovery: None,
            events,
            out: mpsc::channel(16).0,
            statuses: watch::channel(Vec::new()).0,
            kept: jobs::KeptLists::default(),
            left: jobs::LeftGroups::default(),
            reindex_slots: Arc::new(Semaphore::new(1)),
            heal_slots: Arc::new(Semaphore::new(HEAL_JOBS_MAX)),
            store_slots: Arc::new((0..2).map(|_| Semaphore::new(STORE_JOBS_MAX)).collect()),
            prune_slots: Arc::new((0..2).map(|_| Semaphore::new(PRUNE_JOBS_MAX)).collect()),
            members: Arc::new(cluster::HelperCluster::new(view, Duration::from_secs(1))),
            moves: (etcd, EtcdKeys::default()),
            files: PhantomData,
        };
        (rt, reported)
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
    #[tokio::test]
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
        assert_eq!(*store::lock(&rt.left), [gone].into());
    }

    /// A helper that starts has not read its DC's view yet: the entry the
    /// others wrote keeps its front doors until it has.
    #[tokio::test]
    async fn a_dcs_entry_keeps_its_doors_while_a_helper_starts() {
        let mut cfg = test_config();
        cfg.discovery = Some(config::DiscoveryConfig { etcd: vec![], root: "root".into(), claim: "a".into(), memory_mib: 1, feed_relay: None });
        let found = Arc::new(discovery::Discovery::new(MemCoord::new(), "root".into(), 1));
        let held = discovery::DcEntry { claim: "a".into(), doors: vec![(9, "p:9".into())], s3: Some(cfg.home_s3.clone()), feed_relay: None };
        discovery::publish(&found.coord, &discovery::dc_key("root", cfg.dc), &held).await.unwrap();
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
        register(&c, &EtcdKeys::default(), &cfg).await.unwrap();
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
        assert!(register(&c, &EtcdKeys::default(), &cfg).await.is_err());
    }

    /// The engine hears of a longer time only from a registered helper.
    #[tokio::test]
    async fn a_longer_time_without_a_helper_is_recorded_with_the_registration() {
        let (c, cfg) = (MemCoord::new(), test_config());
        let key = "/plinth/fences/281474976710660";
        c.put(key, "30000").await.unwrap();
        register(&c, &EtcdKeys::default(), &cfg).await.unwrap();
        assert_eq!(c.get(key).await.unwrap(), Some(cfg.planner.restore_after_ms.to_string()));
    }

    #[tokio::test]
    async fn a_lost_registration_is_written_again() {
        let c = MemCoord::new();
        let entry = Registration { key: "/plinth/helpers/4".into(), addr: "a:1".into(), lease_key: "/plinth/leases/4".into() };
        let (lease, ok) = renew(&c, &entry, None).await;
        let lease = lease.expect("registered");
        assert!(ok);
        assert_eq!(renew(&c, &entry, Some(lease)).await, (Some(lease), true), "renewed");
        // Unreachable: the same lease is tried again later, not known alive
        // (no keep-alive to the engine counts on it).
        c.set_down(true);
        assert_eq!(renew(&c, &entry, Some(lease)).await, (Some(lease), false));
        assert_eq!(renew(&c, &entry, None).await, (None, false));
        c.set_down(false);
        // Expired meanwhile: the entry is gone and is written again.
        c.expire_leases();
        assert_eq!(c.get(&entry.key).await.unwrap(), None);
        let (again, ok) = renew(&c, &entry, Some(lease)).await;
        let again = again.expect("registered again");
        assert!(ok);
        assert_ne!(again, lease);
        assert_eq!(c.get(&entry.key).await.unwrap().as_deref(), Some("a:1"));
        assert_eq!(c.get(&entry.lease_key).await.unwrap(), Some(again.to_string()), "it was away");
    }
}
