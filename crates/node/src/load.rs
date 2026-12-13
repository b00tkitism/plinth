//! In-process load generator (`[load]` in the engine config; benchmarks
//! only). By design, throughput measures the store, not the client
//! network. So the engine feeds requests into itself as a fake local client
//! (`LOAD_CONN`): no client TCP, but Raft still replicates to the other
//! engines over the real network.
//!
//! Life cycle:
//! 1. **Waiting** until the cluster is set up (the node decides, see
//!    `Node::load_ready`): this DC's map covers every vshard, and every
//!    vshard it gives to a group led here is active in that group. The
//!    bootstrap can take minutes after start.
//! 2. **Delay** of `start_delay_secs` with no traffic.
//! 3. **Warm-up** of `warmup_secs`: traffic that is not measured.
//! 4. **Measure** for `duration_secs`: replies to requests sent in this
//!    window are counted, with latency from submit to reply.
//! 5. **Done**: exactly one `LOAD result ...` line. Nothing more is
//!    generated; the engine keeps serving.
//!
//! Requests only go to keys whose vshard a group led here serves (the set
//! is refreshed every tick). When it leads none, generation pauses.

use hdrhistogram::Histogram;
use plinth_core::config::LoadConfig;
use plinth_core::engine::ReplyClass;
use plinth_core::io::ConnId;
use plinth_core::{DcId, FastMap, Mono, NodeId, VShardId};
use std::collections::BTreeMap;

use crate::NodeEngine;

/// The connection id of the load generator's replies. The runtime numbers
/// real connections from 1 upwards and never reaches this.
pub(crate) const LOAD_CONN: ConnId = ConnId(u64::MAX);
/// Highest latency the histogram holds, in microseconds.
const LATENCY_MAX_US: u64 = 60_000_000;

/// The measured window, once known.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Window {
    /// Traffic starts.
    send_from: Mono,
    /// Measuring starts.
    measure_from: Mono,
    /// Measuring and traffic end.
    end: Mono,
}

/// The generator; the engine builds the requests (`LeaderEngine::load_next`).
pub struct LoadGen<E: NodeEngine> {
    cfg: LoadConfig,
    me: NodeId,
    window: Option<Window>,
    done_printed: bool,
    /// The engine's request source.
    source: E::Load,
    /// Vshards served here that can take requests (`load_serving`).
    targets: usize,
    /// Requests in flight: id -> submit time. At most `concurrency`.
    inflight: FastMap<u64, Mono>,
    next_id: u64,
    /// The last `next_requests` call was inside the traffic window.
    sending: bool,
    /// A `RetryLater` asked to wait until then: nothing is sent before
    /// (the engine is shedding load; asking again at once only spins).
    retry_at: Mono,
    hist: Histogram<u64>,
    ok: u64,
    errors: BTreeMap<String, u64>,
}

impl<E: NodeEngine> LoadGen<E> {
    /// A generator for `cfg`, on node `me` in `dc`.
    pub fn new(cfg: LoadConfig, me: NodeId, dc: DcId) -> Self {
        // Proven invariant: constant bounds hdrhistogram accepts (low >= 1,
        // high >= 2 * low, 3 significant digits).
        let hist = Histogram::new_with_bounds(1, LATENCY_MAX_US, 3).expect("valid histogram bounds");
        Self {
            source: E::load_new(&cfg, me, dc),
            cfg,
            me,
            window: None,
            done_printed: false,
            targets: 0,
            inflight: FastMap::default(),
            next_id: 1,
            sending: false,
            retry_at: Mono(0),
            hist,
            ok: 0,
            errors: BTreeMap::new(),
        }
    }

    /// True once the clock started (the node stops checking readiness).
    pub fn started(&self) -> bool {
        self.window.is_some()
    }

    /// Every tick: time, whether the cluster is ready (see the module doc;
    /// only looked at before the start) and the vshards served here as
    /// leader. Returns the lines to print: one at the start, one result
    /// line once the measured window has ended.
    pub fn tick(&mut self, now: Mono, ready: bool, serving: &[VShardId]) -> Vec<String> {
        if self.window.is_none() && !ready {
            return Vec::new();
        }
        self.targets = E::load_serving(&mut self.source, serving);
        if self.window.is_none() {
            let send_from = now.plus_ms(self.cfg.start_delay_secs.saturating_mul(1_000));
            let measure_from = send_from.plus_ms(self.cfg.warmup_secs.saturating_mul(1_000));
            let end = measure_from.plus_ms(self.cfg.duration_secs.saturating_mul(1_000));
            self.window = Some(Window { send_from, measure_from, end });
            return vec![format!(
                "LOAD start op={} node={} vshards_led={} delay_s={} warmup_s={} duration_s={}",
                self.cfg.op.name(),
                self.me.0,
                self.targets,
                self.cfg.start_delay_secs,
                self.cfg.warmup_secs,
                self.cfg.duration_secs
            )];
        }
        match self.window {
            Some(w) if now >= w.end && !self.done_printed => {
                self.done_printed = true;
                self.sending = false;
                self.result_lines()
            }
            _ => Vec::new(),
        }
    }

    /// True if a call to `next_requests` at `now` would likely produce
    /// requests (the node then wakes itself instead of waiting for the next
    /// tick).
    pub fn wants_more(&self, now: Mono) -> bool {
        self.has_room() && now >= self.retry_at
    }

    /// When to call `next_requests` again if a `RetryLater` holds back
    /// requests that have room now (the node sets a timer for it); `None`
    /// if nothing waits for a refusal's hint.
    pub fn retry_at(&self, now: Mono) -> Option<Mono> {
        (self.has_room() && now < self.retry_at).then_some(self.retry_at)
    }

    fn has_room(&self) -> bool {
        self.sending && self.targets > 0 && self.inflight.len() < self.concurrency()
    }

    /// Requests to submit now, filling the free slots.
    pub fn next_requests(&mut self, now: Mono) -> Vec<(u64, E::Request)> {
        self.sending = self.window.is_some_and(|w| now >= w.send_from && now < w.end) && !self.done_printed;
        if !self.sending || self.targets == 0 || now < self.retry_at {
            return Vec::new();
        }
        let free = self.concurrency().saturating_sub(self.inflight.len());
        let mut out = Vec::with_capacity(free);
        for _ in 0..free {
            let Some(request) = E::load_next(&mut self.source) else { break };
            let id = self.next_id;
            self.next_id += 1;
            self.inflight.insert(id, now);
            out.push((id, request));
        }
        out
    }

    /// The reply to request `id`. A `RetryLater` holds back new requests
    /// for the wait it suggests (also in the warm-up, which is not counted).
    pub fn on_reply(&mut self, id: u64, reply: &E::Reply, now: Mono) {
        let Some(at) = self.inflight.remove(&id) else { return };
        if let ReplyClass::RetryLater { ms } = E::reply_class(reply) {
            self.retry_at = self.retry_at.max(now.plus_ms(u64::from(ms)));
        }
        let Some(w) = self.window else { return };
        if self.done_printed || at < w.measure_from || at >= w.end {
            return;
        }
        match E::reply_error(reply) {
            None => {
                self.ok += 1;
                self.hist.saturating_record((now.since(at) / 1_000).max(1));
            }
            Some(debug) => {
                let kind: String = debug.chars().take_while(|c| c.is_ascii_alphanumeric()).collect();
                *self.errors.entry(kind).or_insert(0) += 1;
            }
        }
    }

    fn concurrency(&self) -> usize {
        usize::try_from(self.cfg.concurrency).unwrap_or(usize::MAX).max(1)
    }

    fn result_lines(&self) -> Vec<String> {
        let errors: u64 = self.errors.values().sum();
        let secs = self.cfg.duration_secs.max(1);
        let empty = self.hist.is_empty();
        let q = |p: f64| if empty { 0 } else { self.hist.value_at_quantile(p) };
        let kinds: Vec<String> = self.errors.iter().map(|(k, n)| format!("{}:{}", k, n)).collect();
        let kinds = if kinds.is_empty() { "none".to_string() } else { kinds.join(",") };
        vec![format!(
            "LOAD result op={} done={} errors={} ops_per_s={} p50_us={} p99_us={} p999_us={} max_us={} error_kinds={}",
            self.cfg.op.name(),
            self.ok,
            errors,
            self.ok / secs,
            q(0.5),
            q(0.99),
            q(0.999),
            if empty { 0 } else { self.hist.max() },
            kinds
        )]
    }

    /// Requests in flight (for tests and traces).
    #[cfg(any(test, feature = "testkit"))]
    pub fn inflight(&self) -> usize {
        self.inflight.len()
    }
}

