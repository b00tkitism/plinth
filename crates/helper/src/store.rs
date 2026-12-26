//! Object stores: the trait the helper logic uses, the S3 implementation
//! (Ceph RGW through aws-sdk-s3) and an in-memory one for tests.
//!
//! Every object carries its length and CRC32C as user metadata
//! (`plinth-len`, `plinth-crc32c`; lowercase, because S3 returns user
//! metadata keys lowercased). Verification is a HEAD that must show both.

use crate::config::S3Config;
use crate::files::{sync_written, write_synced};
use plinth_core::DcId;
use std::collections::BTreeMap;
use std::future::Future;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::AsyncWriteExt;

/// Metadata key of the object length.
pub const META_LEN: &str = "plinth-len";
/// Metadata key of the object CRC32C (decimal).
pub const META_CRC: &str = "plinth-crc32c";

/// A store failure (network, permissions, missing bucket ...).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreError(pub String);

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "store: {}", self.0)
    }
}

/// What a HEAD shows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObjectMeta {
    /// Content length.
    pub len: u64,
    /// CRC32C from our metadata, if present.
    pub crc: Option<u32>,
    /// When it was stored, by the store's clock (ms since 1970), if told.
    pub modified_ms: Option<u64>,
}

/// An S3-like store. The core deletes only engine objects: old
/// snapshots with their side parts and the move exports from before them.
pub trait ObjectStore: Send + Sync + 'static {
    /// The DC this store is in.
    fn dc(&self) -> DcId;

    /// Upload a local file with its length and CRC as metadata. With
    /// `create_only`, an existing object is left as it is (no error): the
    /// caller's HEAD afterwards decides whether it is ours. Where the store
    /// supports it, the put is conditional (`If-None-Match: *`), so even a
    /// racing writer cannot replace an object.
    fn put_file(&self, key: &str, path: &Path, len: u64, crc: u32, create_only: bool) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// HEAD an object; `None` if it does not exist.
    fn head(&self, key: &str) -> impl Future<Output = Result<Option<ObjectMeta>, StoreError>> + Send;

    /// Download an object into `path` (created or truncated, then synced).
    /// Returns the length and CRC32C of what was written, and the CRC the
    /// object's metadata claims; `None` if there is no such object (then
    /// `path` is not touched). One request: no HEAD first.
    fn get_to_file(&self, key: &str, path: &Path) -> impl Future<Output = Result<Option<Downloaded>, StoreError>> + Send;

    /// Keys under `prefix` after `start_after`, in order, at most `max`;
    /// fewer only if there are no more.
    fn list(&self, prefix: &str, start_after: Option<&str>, max: usize)
        -> impl Future<Output = Result<Vec<String>, StoreError>> + Send;

    /// Delete an object; a missing one is no error.
    fn delete(&self, key: &str) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// Whether its requests fail without being sent ([`ForPass`]).
    fn is_away(&self) -> bool {
        false
    }
}

/// Result of a download.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Downloaded {
    /// Bytes written.
    pub len: u64,
    /// CRC32C of the bytes written.
    pub crc: u32,
    /// CRC32C from the object's metadata.
    pub meta_crc: Option<u32>,
}

impl Downloaded {
    /// True if the bytes match what the uploader recorded.
    pub fn intact(&self) -> bool {
        self.meta_crc == Some(self.crc)
    }
}

/// True if `meta` proves the object is the file with `len` and `crc`.
pub fn verifies(meta: Option<ObjectMeta>, len: u64, crc: u32) -> bool {
    matches!(meta, Some(m) if m.len == len && m.crc == Some(crc))
}

fn parse_meta(len: Option<i64>, crc: Option<&String>, modified_ms: Option<i64>) -> ObjectMeta {
    ObjectMeta {
        len: len.and_then(|l| u64::try_from(l).ok()).unwrap_or(0),
        crc: crc.and_then(|c| c.parse().ok()),
        modified_ms: modified_ms.and_then(|t| u64::try_from(t).ok()),
    }
}

/// Now, in ms since 1970.
pub(crate) fn unix_ms() -> Option<u64> {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).ok().and_then(|d| u64::try_from(d.as_millis()).ok())
}

/// How long the requests to another DC's store may fail in one pass.
const PASS_PATIENCE: Duration = Duration::from_secs(30);

/// A put may take longer: this much for each KiB of the file.
const PUT_TIME_PER_KIB: Duration = Duration::from_millis(1);

/// A store as one pass over the groups uses it. Requests to another DC's may
/// fail for [`PASS_PATIENCE`] in all; then it is away, and the rest of the
/// pass does not wait for it. The home store is always asked.
pub struct ForPass<S> {
    store: Arc<S>,
    /// The time left; `None`: the home store.
    patience: Option<Mutex<Duration>>,
}

impl<S: ObjectStore> ForPass<S> {
    /// The stores for a new pass; the first is the home store.
    pub fn of(stores: &[Arc<S>]) -> Vec<Arc<Self>> {
        let patience = |i| (i > 0).then(|| Mutex::new(PASS_PATIENCE));
        stores.iter().enumerate().map(|(i, store)| Arc::new(Self { store: store.clone(), patience: patience(i) })).collect()
    }

    /// The answer to `request`, which may take `extra` longer than others.
    async fn ask<T>(&self, extra: Duration, request: impl Future<Output = Result<T, StoreError>>) -> Result<T, StoreError> {
        let Some(patience) = &self.patience else { return request.await };
        let left = *lock(patience);
        if left.is_zero() {
            return Err(StoreError(format!("the store of DC {} does not answer", self.dc().0)));
        }
        let began = tokio::time::Instant::now();
        let answer = tokio::time::timeout(left + extra, request).await.unwrap_or_else(|_| Err(StoreError("no answer in time".into())));
        if answer.is_err() {
            *lock(patience) = left.saturating_sub(began.elapsed());
        }
        answer
    }
}

impl<S: ObjectStore> ObjectStore for ForPass<S> {
    fn dc(&self) -> DcId {
        self.store.dc()
    }

    async fn put_file(&self, key: &str, path: &Path, len: u64, crc: u32, create_only: bool) -> Result<(), StoreError> {
        let extra = PUT_TIME_PER_KIB.saturating_mul(u32::try_from(len / 1024).unwrap_or(u32::MAX));
        self.ask(extra, self.store.put_file(key, path, len, crc, create_only)).await
    }

    async fn head(&self, key: &str) -> Result<Option<ObjectMeta>, StoreError> {
        self.ask(Duration::ZERO, self.store.head(key)).await
    }

    async fn get_to_file(&self, key: &str, path: &Path) -> Result<Option<Downloaded>, StoreError> {
        self.ask(Duration::ZERO, self.store.get_to_file(key, path)).await
    }

    async fn list(&self, prefix: &str, start_after: Option<&str>, max: usize) -> Result<Vec<String>, StoreError> {
        self.ask(Duration::ZERO, self.store.list(prefix, start_after, max)).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.ask(Duration::ZERO, self.store.delete(key)).await
    }

    fn is_away(&self) -> bool {
        self.patience.as_ref().is_some_and(|left| lock(left).is_zero())
    }
}

/// An in-memory store (tests, and fault injection in them).
pub struct MemStore {
    dc: DcId,
    objects: Mutex<BTreeMap<String, (Vec<u8>, ObjectMeta)>>,
    /// Fail this many puts before succeeding.
    pub fail_puts: Mutex<u32>,
    /// Store a corrupted copy on the next put (metadata stays honest).
    pub corrupt_next: Mutex<bool>,
    /// Fail this many downloads before succeeding.
    pub fail_gets: Mutex<u32>,
    /// Fail the next download of this object.
    pub fail_get_of: Mutex<Option<String>>,
    /// Never answer a download of this object.
    pub hang_get_of: Mutex<Option<String>>,
    /// Fail this many listings before succeeding.
    pub fail_lists: Mutex<u32>,
    /// Listings answered.
    pub lists: Mutex<u32>,
    /// Deletes that still succeed; `None`: all.
    pub deletes_left: Mutex<Option<u32>>,
    /// Take every request and answer none.
    pub hangs: Mutex<bool>,
}

impl MemStore {
    /// An empty store in `dc`.
    pub fn new(dc: DcId) -> Self {
        Self {
            dc,
            objects: Mutex::new(BTreeMap::new()),
            fail_puts: Mutex::new(0),
            corrupt_next: Mutex::new(false),
            fail_gets: Mutex::new(0),
            fail_get_of: Mutex::new(None),
            hang_get_of: Mutex::new(None),
            fail_lists: Mutex::new(0),
            lists: Mutex::new(0),
            deletes_left: Mutex::new(None),
            hangs: Mutex::new(false),
        }
    }

    /// Put bytes directly (test setup).
    pub fn insert(&self, key: &str, bytes: Vec<u8>) {
        let meta = ObjectMeta { len: bytes.len() as u64, crc: Some(crc32c::crc32c(&bytes)), modified_ms: unix_ms() };
        lock(&self.objects).insert(key.to_string(), (bytes, meta));
    }

    /// Say when the object at `key` was stored (test setup).
    pub fn stored_at(&self, key: &str, modified_ms: Option<u64>) {
        if let Some((_, meta)) = lock(&self.objects).get_mut(key) {
            meta.modified_ms = modified_ms;
        }
    }

    /// Change a byte of the object at `key`; its metadata stays (test setup).
    pub fn damage(&self, key: &str) {
        if let Some(b) = lock(&self.objects).get_mut(key).and_then(|(bytes, _)| bytes.first_mut()) {
            *b ^= 0xff;
        }
    }

    /// Bytes of an object.
    pub fn get(&self, key: &str) -> Option<Vec<u8>> {
        lock(&self.objects).get(key).map(|(b, _)| b.clone())
    }

    /// The store loses `key`.
    pub fn remove(&self, key: &str) {
        lock(&self.objects).remove(key);
    }

    /// Every key.
    pub fn keys(&self) -> Vec<String> {
        lock(&self.objects).keys().cloned().collect()
    }

    /// Ready unless the store hangs.
    async fn answers(&self) {
        let hangs = *lock(&self.hangs);
        if hangs {
            std::future::pending().await
        }
    }
}

/// Lock ignoring poison (the protected data stays consistent).
pub(crate) fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl ObjectStore for MemStore {
    fn dc(&self) -> DcId {
        self.dc
    }

    async fn put_file(&self, key: &str, path: &Path, len: u64, crc: u32, create_only: bool) -> Result<(), StoreError> {
        self.answers().await;
        {
            let mut fails = lock(&self.fail_puts);
            if *fails > 0 {
                *fails -= 1;
                return Err(StoreError("injected put failure".into()));
            }
        }
        let mut bytes = tokio::fs::read(path).await.map_err(|e| StoreError(e.to_string()))?;
        if std::mem::take(&mut *lock(&self.corrupt_next)) {
            if let Some(b) = bytes.first_mut() {
                *b ^= 0xff;
            }
        }
        let mut objects = lock(&self.objects);
        // Conditional create, like `If-None-Match: *`: checked and written
        // under one lock.
        if !(create_only && objects.contains_key(key)) {
            objects.insert(key.to_string(), (bytes, ObjectMeta { len, crc: Some(crc), modified_ms: unix_ms() }));
        }
        Ok(())
    }

    async fn head(&self, key: &str) -> Result<Option<ObjectMeta>, StoreError> {
        self.answers().await;
        Ok(lock(&self.objects).get(key).map(|(b, m)| ObjectMeta { len: b.len() as u64, ..*m }))
    }

    async fn get_to_file(&self, key: &str, path: &Path) -> Result<Option<Downloaded>, StoreError> {
        self.answers().await;
        {
            let mut fails = lock(&self.fail_gets);
            if *fails > 0 {
                *fails -= 1;
                return Err(StoreError("injected get failure".into()));
            }
        }
        let hangs = lock(&self.hang_get_of).as_deref() == Some(key);
        if hangs {
            std::future::pending().await
        }
        if lock(&self.fail_get_of).take_if(|of| of == key).is_some() {
            return Err(StoreError("injected get failure".into()));
        }
        let Some((bytes, meta)) = lock(&self.objects).get(key).cloned() else {
            return Ok(None);
        };
        write_synced(path, &bytes).await.map_err(|e| StoreError(e.to_string()))?;
        Ok(Some(Downloaded { len: bytes.len() as u64, crc: crc32c::crc32c(&bytes), meta_crc: meta.crc }))
    }

    async fn list(&self, prefix: &str, start_after: Option<&str>, max: usize) -> Result<Vec<String>, StoreError> {
        self.answers().await;
        {
            let mut f = lock(&self.fail_lists);
            if *f > 0 {
                *f -= 1;
                return Err(StoreError("injected list failure".into()));
            }
        }
        *lock(&self.lists) += 1;
        let objects = lock(&self.objects);
        Ok(objects
            .keys()
            .filter(|k| k.starts_with(prefix) && start_after.is_none_or(|s| k.as_str() > s))
            .take(max)
            .cloned()
            .collect())
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.answers().await;
        if let Some(left) = lock(&self.deletes_left).as_mut() {
            *left = left.checked_sub(1).ok_or_else(|| StoreError("injected delete failure".into()))?;
        }
        lock(&self.objects).remove(key);
        Ok(())
    }
}

/// An S3 store through aws-sdk-s3.
pub struct S3Store {
    dc: DcId,
    bucket: String,
    send_checksum: bool,
    conditional_put: bool,
    /// For puts.
    client: aws_sdk_s3::Client,
    /// For all else: it waits at most `ANSWER_MAX` for an answer to start.
    asks: aws_sdk_s3::Client,
}

/// Longest wait for the start of an answer to a request that sends no file.
/// Then it is sent again on another connection (three times in all). Engines
/// have few downloads open at once: one that hangs holds up other reads.
const ANSWER_MAX: Duration = Duration::from_secs(10);

impl S3Store {
    /// Build the client. Credentials come from the environment variables
    /// the config names; their values are never logged.
    pub async fn new(cfg: &S3Config) -> Result<Self, String> {
        let key = std::env::var(&cfg.access_key_env).map_err(|_| format!("{} is not set", cfg.access_key_env))?;
        let side = std::env::var(&cfg.secret_key_env).map_err(|_| format!("{} is not set", cfg.secret_key_env))?;
        let (client, asks) = build_s3_clients(cfg, key, side).await;
        Ok(Self { dc: cfg.dc, bucket: cfg.bucket.clone(), send_checksum: cfg.send_checksum, conditional_put: cfg.conditional_put, client, asks })
    }
}

/// The one place that builds SDK clients (API written from the SDK's
/// documented builder pattern): the one for puts, and the one for all else.
async fn build_s3_clients(cfg: &S3Config, key: String, side: String) -> (aws_sdk_s3::Client, aws_sdk_s3::Client) {
    let creds = aws_sdk_s3::config::Credentials::new(key, side, None, None, "plinth-helper");
    let shared = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_sdk_s3::config::Region::new(cfg.region.clone()))
        .endpoint_url(cfg.endpoint.clone())
        .credentials_provider(creds)
        .load()
        .await;
    // RGW buckets are addressed by path, not by virtual host. Opt out of the
    // SDK's automatic flexible checksums (which add CRC32 + aws-chunked
    // trailers on PutObject and x-amz-checksum-mode on GetObject): older RGW
    // rejects them, `send_checksum` sets CRC32C explicitly when enabled, and
    // downloads verify `plinth-crc32c` metadata directly.
    let put_max = Duration::from_millis(cfg.read_timeout_ms);
    let client = |answer| {
        aws_sdk_s3::Client::from_conf(
            aws_sdk_s3::config::Builder::from(&shared)
                .force_path_style(true)
                .request_checksum_calculation(aws_sdk_s3::config::RequestChecksumCalculation::WhenRequired)
                .response_checksum_validation(aws_sdk_s3::config::ResponseChecksumValidation::WhenRequired)
                .timeout_config(timeouts(cfg, answer))
                .build(),
        )
    };
    (client(put_max), client(put_max.min(ANSWER_MAX)))
}

/// The store's request timeouts, with the longest wait until an answer
/// starts: no call may hang for good on a stalled connection (it would hold
/// its job, and its upload slot, forever).
fn timeouts(cfg: &S3Config, answer: Duration) -> aws_sdk_s3::config::timeout::TimeoutConfig {
    aws_sdk_s3::config::timeout::TimeoutConfig::builder()
        .connect_timeout(Duration::from_millis(cfg.connect_timeout_ms))
        .read_timeout(answer)
        .build()
}

/// CRC32C in the base64 big-endian form `x-amz-checksum-crc32c` wants.
pub fn checksum_header(crc: u32) -> String {
    base64_encode(&crc.to_be_bytes())
}

fn base64_encode(bytes: &[u8]) -> String {
    const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(T[((n >> (18 - 6 * i)) & 63) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

impl ObjectStore for S3Store {
    fn dc(&self) -> DcId {
        self.dc
    }

    async fn put_file(&self, key: &str, path: &Path, len: u64, crc: u32, create_only: bool) -> Result<(), StoreError> {
        let body = aws_sdk_s3::primitives::ByteStream::from_path(path).await.map_err(|e| StoreError(e.to_string()))?;
        let mut req = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .content_length(i64::try_from(len).map_err(|_| StoreError("file too large".into()))?)
            .metadata(META_LEN, len.to_string())
            .metadata(META_CRC, crc.to_string())
            .body(body);
        if self.send_checksum {
            req = req.checksum_crc32_c(checksum_header(crc));
        }
        let conditional = create_only && self.conditional_put;
        if conditional {
            req = req.if_none_match("*");
        }
        match req.send().await {
            Ok(_) => Ok(()),
            // 412: the object exists; 409: a conditional write raced ours.
            // Either way the caller's HEAD decides.
            Err(e) if conditional && e.raw_response().is_some_and(|r| matches!(r.status().as_u16(), 409 | 412)) => Ok(()),
            Err(e) => Err(StoreError(format!("put {key}: {e}"))),
        }
    }

    async fn head(&self, key: &str) -> Result<Option<ObjectMeta>, StoreError> {
        match self.asks.head_object().bucket(&self.bucket).key(key).send().await {
            Ok(out) => {
                let modified = out.last_modified().and_then(|t| t.to_millis().ok());
                Ok(Some(parse_meta(out.content_length(), out.metadata().and_then(|m| m.get(META_CRC)), modified)))
            }
            Err(e) => {
                if e.as_service_error().is_some_and(|s| s.is_not_found()) {
                    Ok(None)
                } else {
                    Err(StoreError(format!("head {key}: {e}")))
                }
            }
        }
    }

    async fn get_to_file(&self, key: &str, path: &Path) -> Result<Option<Downloaded>, StoreError> {
        let out = match self.asks.get_object().bucket(&self.bucket).key(key).send().await {
            Ok(out) => out,
            Err(e) if e.as_service_error().is_some_and(|s| s.is_no_such_key()) => return Ok(None),
            Err(e) => return Err(StoreError(format!("get {key}: {e}"))),
        };
        let meta_crc = out.metadata().and_then(|m| m.get(META_CRC)).and_then(|c| c.parse().ok());
        let mut body = out.body;
        let mut f = tokio::fs::File::create(path).await.map_err(|e| StoreError(e.to_string()))?;
        let (mut len, mut crc) = (0u64, 0u32);
        while let Some(chunk) = body.try_next().await.map_err(|e| StoreError(format!("get {key}: {e}")))? {
            crc = crc32c::crc32c_append(crc, &chunk);
            len += chunk.len() as u64;
            f.write_all(&chunk).await.map_err(|e| StoreError(e.to_string()))?;
        }
        sync_written(f).await.map_err(|e| StoreError(e.to_string()))?;
        Ok(Some(Downloaded { len, crc, meta_crc }))
    }

    async fn list(&self, prefix: &str, start_after: Option<&str>, max: usize) -> Result<Vec<String>, StoreError> {
        let mut pages = self
            .asks
            .list_objects_v2()
            .bucket(&self.bucket)
            .prefix(prefix)
            .set_start_after(start_after.map(str::to_string))
            .max_keys(i32::try_from(max.min(1000)).unwrap_or(1000))
            .into_paginator()
            .send();
        // A page may hold fewer keys than asked for, even none, with more
        // to come.
        let mut keys = Vec::new();
        while keys.len() < max {
            let Some(page) = pages.next().await else { break };
            let page = page.map_err(|e| StoreError(format!("list {prefix}: {e}")))?;
            keys.extend(page.contents().iter().filter_map(|o| o.key().map(str::to_string)));
        }
        keys.truncate(max);
        Ok(keys)
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.asks.delete_object().bucket(&self.bucket).key(key).send().await.map_err(|e| StoreError(format!("delete {key}: {e}")))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checksum_header_is_base64_big_endian() {
        // CRC32C("123456789") = 0xE3069283
        assert_eq!(crc32c::crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(checksum_header(0xE306_9283), "4waSgw==");
        assert_eq!(base64_encode(b"Man"), "TWFu");
        assert_eq!(base64_encode(b"Ma"), "TWE=");
        assert_eq!(base64_encode(b""), "");
    }

    #[test]
    fn verify_needs_len_and_crc() {
        let m = |len, crc| Some(ObjectMeta { len, crc, modified_ms: None });
        assert!(verifies(m(3, Some(7)), 3, 7));
        assert!(!verifies(m(3, Some(8)), 3, 7));
        assert!(!verifies(m(4, Some(7)), 3, 7));
        assert!(!verifies(m(3, None), 3, 7));
        assert!(!verifies(None, 3, 7));
    }

    /// The time that another DC's store may fail in a pass is for all its
    /// requests together. Failures that come fast use up little of it.
    #[tokio::test(start_paused = true)]
    async fn another_dcs_store_that_does_not_answer_is_away_for_the_rest_of_a_pass() {
        let stores = [1, 2].map(|dc| Arc::new(MemStore::new(DcId(dc))));
        let [home, other] = ForPass::of(&stores).try_into().ok().expect("two stores");
        *lock(&stores[1].fail_lists) = 100;
        for _ in 0..100 {
            assert!(other.list("", None, 1).await.is_err());
        }
        assert_eq!(other.list("", None, 1).await, Ok(vec![]));
        assert!(!other.is_away());
        *lock(&stores[1].hangs) = true;
        let began = tokio::time::Instant::now();
        assert!(other.head("k").await.unwrap_err().0.contains("no answer"));
        assert!(other.is_away());
        assert!(other.get_to_file("k", Path::new("/nowhere")).await.unwrap_err().0.contains("DC 2 does not answer"));
        assert!(other.put_file("k", Path::new("/nowhere"), 1 << 20, 0, true).await.is_err());
        assert!(other.delete("k").await.is_err());
        assert_eq!(began.elapsed(), PASS_PATIENCE);
        // A large file may take longer; the home store as long as it likes.
        let [_, other] = ForPass::of(&stores).try_into().ok().expect("two stores");
        assert!(other.put_file("k", Path::new("/nowhere"), 60 << 20, 0, true).await.is_err());
        assert!(began.elapsed() > PASS_PATIENCE * 3);
        *lock(&stores[0].hangs) = true;
        assert!(tokio::time::timeout(PASS_PATIENCE * 100, home.head("k")).await.is_err());
        assert!(!home.is_away());
    }

    /// Without them a half-open connection hangs a request for good.
    #[tokio::test]
    async fn store_requests_have_timeouts() {
        for (set, put, ask) in [("", 300, 10), ("read_timeout_ms = 7000", 7, 7)] {
            let text = format!("dc = 1\nendpoint = \"http://x\"\nbucket = \"b\"\naccess_key_env = \"K\"\nsecret_key_env = \"S\"\n{set}\n");
            let (client, asks) = build_s3_clients(&toml::from_str(&text).unwrap(), "k".into(), "s".into()).await;
            for (client, answer) in [(client, put), (asks, ask)] {
                let limits = client.config().timeout_config().expect("limits").clone();
                assert_eq!(limits.connect_timeout(), Some(Duration::from_secs(10)));
                assert_eq!(limits.read_timeout(), Some(Duration::from_secs(answer)));
            }
        }
    }

    /// The request is taken, and the connection stays open.
    const NO_ANSWER: &str = "no answer";

    /// An S3 store on a loopback server that answers each request with the
    /// next of `answers`, and the requests' first lines.
    async fn answering(answers: Vec<String>) -> (S3Store, std::sync::Arc<Mutex<Vec<String>>>) {
        use tokio::io::{AsyncBufReadExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let text = format!("dc = 1\nendpoint = \"http://{}\"\nbucket = \"b\"\naccess_key_env = \"K\"\nsecret_key_env = \"S\"\n", listener.local_addr().unwrap());
        let cfg: S3Config = toml::from_str(&text).unwrap();
        let asked = std::sync::Arc::new(Mutex::new(Vec::new()));
        let seen = asked.clone();
        tokio::spawn(async move {
            let mut answers = answers.into_iter();
            let mut silent = Vec::new();
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let mut socket = BufReader::new(socket);
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    assert!(socket.read_until(b'\n', &mut request).await.unwrap() > 0, "a whole request");
                }
                lock(&seen).push(String::from_utf8_lossy(&request).lines().next().unwrap_or_default().to_string());
                let body = answers.next().expect("one request per answer");
                if body == NO_ANSWER {
                    silent.push(socket);
                    continue;
                }
                let head = format!("HTTP/1.1 200 OK\r\ncontent-type: application/xml\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len());
                socket.write_all((head + &body).as_bytes()).await.unwrap();
                socket.shutdown().await.unwrap();
            }
        });
        let (client, asks) = build_s3_clients(&cfg, "k".into(), "s".into()).await;
        (S3Store { dc: cfg.dc, bucket: cfg.bucket, send_checksum: false, conditional_put: false, client, asks }, asked)
    }

    fn page(keys: &[&str], next: Option<&str>) -> String {
        let keys: String = keys.iter().map(|k| format!("<Contents><Key>{k}</Key></Contents>")).collect();
        let next = next.map_or(String::new(), |t| format!("<NextContinuationToken>{t}</NextContinuationToken>"));
        format!("<ListBucketResult><IsTruncated>{}</IsTruncated>{keys}{next}</ListBucketResult>", !next.is_empty())
    }

    /// S3 may end a page before it is full, or send an empty one, and say
    /// that there is more: a listing taken as whole then hides the newest
    /// snapshots from a restore.
    #[tokio::test]
    async fn a_short_page_is_not_the_end_of_a_listing() {
        let (s, asked) = answering(vec![page(&["k/1", "k/2"], Some("t1")), page(&[], Some("t2")), page(&["k/3"], None)]).await;
        assert_eq!(s.list("k/", None, 1000).await.unwrap(), vec!["k/1", "k/2", "k/3"]);
        assert_eq!(lock(&asked).iter().map(|l| l.contains("continuation-token=")).collect::<Vec<_>>(), [false, true, true]);
    }

    #[tokio::test]
    async fn a_listing_reads_no_page_past_the_keys_asked_for() {
        let (s, asked) = answering(vec![page(&["k/1"], Some("t1"))]).await;
        assert_eq!(s.list("k/", Some("k/0"), 1).await.unwrap(), vec!["k/1"]);
        assert_eq!(lock(&asked).len(), 1);
    }

    /// What `request` gives if S3 takes it and never answers, and answers the
    /// next one with `body`. `None`: it still waits after 11 s.
    async fn after_no_answer<T, F: Future<Output = T>>(body: &str, request: impl FnOnce(S3Store) -> F) -> Option<T> {
        let (s, asked) = answering(vec![NO_ANSWER.into(), body.into()]).await;
        let mut request = std::pin::pin!(request(s));
        while lock(&asked).is_empty() {
            let _ = tokio::time::timeout(Duration::from_millis(1), &mut request).await;
        }
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(11)).await;
        tokio::time::resume();
        tokio::time::timeout(Duration::from_secs(5), request).await.ok()
    }

    /// A gateway that went away with a request open never ends the
    /// connection. What reads or deletes asks again soon. A put has the time
    /// that its file needs.
    #[tokio::test]
    async fn a_request_that_s3_never_answers_is_sent_again() {
        let dir = std::env::temp_dir().join(format!("plinth-no-answer-{}", std::process::id()));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let file = dir.join("file");
        let got = after_no_answer("body", async |s| s.get_to_file("k", &file).await).await;
        assert_eq!(got.expect("in time").unwrap().map(|d| d.len), Some(4));
        assert_eq!(tokio::fs::read(&file).await.unwrap(), b"body");
        assert_eq!(after_no_answer("", async |s| s.head("k").await).await, Some(Ok(Some(ObjectMeta { len: 0, crc: None, modified_ms: None }))));
        assert_eq!(after_no_answer(&page(&["k/1"], None), async |s| s.list("k/", None, 9).await).await, Some(Ok(vec!["k/1".into()])));
        assert_eq!(after_no_answer("", async |s| s.delete("k").await).await, Some(Ok(())));
        assert_eq!(after_no_answer("", async |s| s.put_file("k", &file, 4, 0, false).await).await, None);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Only the last write fails: the body comes in one piece.
    #[tokio::test]
    async fn a_download_that_the_disk_has_no_room_for_fails() {
        if !crate::files::without_room("store::tests::a_download_that_the_disk_has_no_room_for_fails") {
            return;
        }
        let dir = std::env::temp_dir().join(format!("plinth-store-full-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let mem = MemStore::new(DcId(1));
        mem.insert("k", b"body".to_vec());
        let (s3, _) = answering(vec!["body".into()]).await;
        let got = [mem.get_to_file("k", &dir.join("mem")).await, s3.get_to_file("k", &dir.join("s3")).await];
        let _ = std::fs::remove_dir_all(&dir);
        for got in got {
            assert!(matches!(&got, Err(e) if e.0.contains("too large")), "{got:?}");
        }
    }

    #[test]
    fn meta_parsing() {
        let crc = "42".to_string();
        assert_eq!(parse_meta(Some(5), Some(&crc), Some(9)), ObjectMeta { len: 5, crc: Some(42), modified_ms: Some(9) });
        let bad = "x".to_string();
        assert_eq!(parse_meta(Some(-1), Some(&bad), Some(-9)), ObjectMeta { len: 0, crc: None, modified_ms: None });
        assert_eq!(parse_meta(None, None, None), ObjectMeta { len: 0, crc: None, modified_ms: None });
    }

    #[tokio::test]
    async fn mem_store_put_head_get_list() {
        let dir = std::env::temp_dir().join(format!("plinth-store-{}", std::process::id()));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let src = dir.join("src");
        tokio::fs::write(&src, b"abc").await.unwrap();
        let s = MemStore::new(DcId(1));
        let crc = crc32c::crc32c(b"abc");
        s.put_file("k/1", &src, 3, crc, false).await.unwrap();
        assert!(verifies(s.head("k/1").await.unwrap(), 3, crc));
        assert_eq!(s.head("k/2").await.unwrap(), None);
        let dst = dir.join("dst");
        let d = s.get_to_file("k/1", &dst).await.unwrap().unwrap();
        assert!(d.intact());
        assert_eq!(tokio::fs::read(&dst).await.unwrap(), b"abc");
        assert_eq!(s.get_to_file("nope", &dst).await, Ok(None), "missing is not an error");
        assert_eq!(tokio::fs::read(&dst).await.unwrap(), b"abc", "and leaves the file alone");
        *lock(&s.fail_gets) = 1;
        assert!(s.get_to_file("k/1", &dst).await.is_err());
        assert!(s.get_to_file("k/1", &dst).await.unwrap().is_some(), "one failure only");
        s.insert("k/2", vec![1]);
        s.insert("x/1", vec![1]);
        assert_eq!(s.list("k/", None, 10).await.unwrap(), vec!["k/1", "k/2"]);
        assert_eq!(s.list("k/", Some("k/1"), 10).await.unwrap(), vec!["k/2"]);
        assert_eq!(s.list("k/", None, 1).await.unwrap(), vec!["k/1"]);
        *lock(&s.fail_puts) = 1;
        assert!(s.put_file("k/3", &src, 3, crc, false).await.is_err());
        assert!(s.put_file("k/3", &src, 3, crc, false).await.is_ok());
        *lock(&s.corrupt_next) = true;
        s.put_file("k/4", &src, 3, crc, false).await.unwrap();
        assert!(!s.get_to_file("k/4", &dst).await.unwrap().unwrap().intact());
        // Create-only leaves an existing object alone; a plain put replaces it.
        tokio::fs::write(&src, b"xyz").await.unwrap();
        let crc2 = crc32c::crc32c(b"xyz");
        s.put_file("k/1", &src, 3, crc2, true).await.unwrap();
        assert_eq!(s.get("k/1").unwrap(), b"abc");
        s.put_file("k/5", &src, 3, crc2, true).await.unwrap();
        assert_eq!(s.get("k/5").unwrap(), b"xyz");
        s.put_file("k/1", &src, 3, crc2, false).await.unwrap();
        assert_eq!(s.get("k/1").unwrap(), b"xyz");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    /// `send_checksum = false` (the default for older Ceph RGW) must not let
    /// aws-sdk-s3 inject automatic `x-amz-sdk-checksum-algorithm` / `aws-chunked`
    /// trailer framing on `PutObject` or `x-amz-checksum-mode` on `GetObject`.
    /// When `send_checksum = true`, `PutObject` sends `x-amz-checksum-crc32c`
    /// with raw body bytes.
    #[tokio::test]
    async fn put_without_send_checksum_omits_flexible_checksum_and_chunked_framing() {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let captured: Arc<Mutex<Vec<(String, Vec<u8>)>>> = Arc::new(Mutex::new(Vec::new()));
        let seen = captured.clone();
        let server = tokio::spawn(async move {
            for _ in 0..3 {
                let (socket, _) = listener.accept().await.unwrap();
                let mut socket = BufReader::new(socket);
                let mut raw = Vec::new();
                while !raw.ends_with(b"\r\n\r\n") {
                    assert!(socket.read_until(b'\n', &mut raw).await.unwrap() > 0, "a whole request");
                }
                let head = String::from_utf8_lossy(&raw).into_owned();
                let lower = head.to_ascii_lowercase();
                if lower.contains("expect: 100-continue") {
                    socket.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await.unwrap();
                    socket.flush().await.unwrap();
                }
                let content_len: usize = lower
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length:"))
                    .and_then(|v| v.trim().parse().ok())
                    .unwrap_or(0);
                let mut body = vec![0u8; content_len];
                if content_len > 0 {
                    socket.read_exact(&mut body).await.unwrap();
                }
                let is_get = head.starts_with("GET ");
                lock(&seen).push((lower, body));
                let resp = if is_get {
                    let payload = b"hello world";
                    format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nx-amz-meta-{}: {}\r\nconnection: close\r\n\r\n{}",
                        payload.len(),
                        META_CRC,
                        crc32c::crc32c(payload),
                        std::str::from_utf8(payload).unwrap(),
                    )
                } else {
                    "HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".to_string()
                };
                socket.write_all(resp.as_bytes()).await.unwrap();
                socket.shutdown().await.unwrap();
            }
        });

        let dir = std::env::temp_dir().join(format!("plinth-s3-checksum-{}", std::process::id()));
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let src = dir.join("payload");
        let dst = dir.join("downloaded");
        let payload: &[u8] = b"hello world";
        let crc = crc32c::crc32c(payload);
        tokio::fs::write(&src, payload).await.unwrap();

        let make_store = |send_checksum: bool| async move {
            let text = format!(
                "dc = 1\nendpoint = \"http://{addr}\"\nbucket = \"b\"\naccess_key_env = \"K\"\nsecret_key_env = \"S\"\nsend_checksum = {send_checksum}\n"
            );
            let cfg: S3Config = toml::from_str(&text).unwrap();
            let (client, asks) = build_s3_clients(&cfg, "k".into(), "s".into()).await;
            S3Store { dc: cfg.dc, bucket: cfg.bucket, send_checksum: cfg.send_checksum, conditional_put: false, client, asks }
        };

        let plain = make_store(false).await;
        plain.put_file("k/plain", &src, payload.len() as u64, crc, false).await.unwrap();
        let got = plain.get_to_file("k/plain", &dst).await.unwrap().unwrap();
        assert!(got.intact());

        let checked = make_store(true).await;
        checked.put_file("k/checked", &src, payload.len() as u64, crc, false).await.unwrap();

        server.await.unwrap();
        let _ = tokio::fs::remove_dir_all(&dir).await;

        let reqs = lock(&captured);
        assert_eq!(reqs.len(), 3);

        let (put_plain_hdrs, put_plain_body) = &reqs[0];
        assert!(!put_plain_hdrs.contains("x-amz-sdk-checksum-algorithm"), "unexpected checksum algorithm header:\n{put_plain_hdrs}");
        assert!(!put_plain_hdrs.contains("x-amz-checksum-"), "unexpected checksum header:\n{put_plain_hdrs}");
        assert!(!put_plain_hdrs.contains("x-amz-trailer"), "unexpected trailer header:\n{put_plain_hdrs}");
        assert!(!put_plain_hdrs.contains("aws-chunked"), "unexpected aws-chunked encoding:\n{put_plain_hdrs}");
        assert_eq!(put_plain_body.as_slice(), payload);

        let (get_plain_hdrs, _) = &reqs[1];
        assert!(!get_plain_hdrs.contains("x-amz-checksum-mode"), "unexpected checksum-mode header:\n{get_plain_hdrs}");

        let (put_checked_hdrs, put_checked_body) = &reqs[2];
        let expected_hdr = format!("x-amz-checksum-crc32c: {}", checksum_header(crc).to_ascii_lowercase());
        assert!(put_checked_hdrs.contains(&expected_hdr), "missing {expected_hdr}:\n{put_checked_hdrs}");
        assert!(!put_checked_hdrs.contains("x-amz-trailer"), "unexpected trailer header:\n{put_checked_hdrs}");
        assert!(!put_checked_hdrs.contains("aws-chunked"), "unexpected aws-chunked encoding:\n{put_checked_hdrs}");
        assert_eq!(put_checked_body.as_slice(), payload);
    }
}
