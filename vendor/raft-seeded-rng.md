# Patch: seeded election timeouts in raft 0.7.0

Why: the deterministic simulator must replay any seed exactly.
raft-rs draws every randomized election timeout from `rand::thread_rng()`,
which is seeded by the OS. This patch makes the draw come from an RNG owned by
each `Raft`, seeded from a new `Config` field. Nothing else changes.

The seed must be in `Config`, not set later: `Raft::new` ends with
`become_follower` -> `reset` -> `reset_randomized_election_timeout`, so the
first timeout is drawn inside the constructor.

`plinth-node` sets `Config::election_seed` to a value derived from
`(node seed, group id)` (see `crates/node/src/group.rs`, `raft_config`).

How to apply: vendor raft 0.7.0 under `vendor/raft`, apply the diff below, and
add to the root `Cargo.toml`:

```toml
[patch.crates-io]
raft = { path = "vendor/raft" }
```

`rand` 0.8 is already a dependency of raft with default features, so
`rand::rngs::StdRng` (ChaCha12, deterministic for a fixed rand version) is
available. No new dependency.

## Diff (against raft 0.7.0 as published)

```diff
--- a/src/config.rs
+++ b/src/config.rs
@@ pub struct Config {
     /// Max size for committed entries in a `Ready`.
     pub max_committed_size_per_ready: u64,
+
+    /// Seed of the RNG that picks randomized election timeouts. The same
+    /// seed gives the same sequence of timeouts (deterministic simulation).
+    pub election_seed: u64,
 }
@@ impl Default for Config {
             max_uncommitted_size: NO_LIMIT,
             max_committed_size_per_ready: NO_LIMIT,
+            election_seed: 0,
         }
     }
 }
--- a/src/raft.rs
+++ b/src/raft.rs
@@
 use protobuf::Message as _;
 use raft_proto::ConfChangeI;
-use rand::{self, Rng};
+use rand::rngs::StdRng;
+use rand::{Rng, SeedableRng};
 use slog::{self, Logger};
@@ pub struct RaftCore<T: Storage> {
     /// Max size per committed entries in a `Read`.
     pub(crate) max_committed_size_per_ready: u64,
+
+    /// Source of randomized election timeouts, seeded from
+    /// `Config::election_seed`.
+    election_rng: StdRng,
 }
@@ impl<T: Storage> Raft<T> {  (in `Raft::new`, inside `r: RaftCore { .. }`)
                 max_committed_size_per_ready: c.max_committed_size_per_ready,
+                election_rng: StdRng::seed_from_u64(c.election_seed),
             },
         };
@@ impl<T: Storage> Raft<T> {  (`reset_randomized_election_timeout`)
     pub fn reset_randomized_election_timeout(&mut self) {
         let prev_timeout = self.randomized_election_timeout;
-        let timeout =
-            rand::thread_rng().gen_range(self.min_election_timeout..self.max_election_timeout);
+        let (min, max) = (self.min_election_timeout, self.max_election_timeout);
+        let timeout = self.election_rng.gen_range(min..max);
         debug!(
```

Notes:
- `self.election_rng` and the two bounds are fields of `RaftCore`, reached
  through `Raft`'s `DerefMut`; the bounds are copied first so the mutable
  borrow of the RNG does not overlap them.
- `RaftCore` derives only `Getters`; `StdRng` needs no extra derive.
- raft's own tests that build `Config { .. }` with all fields spelled out (if
  any) need `election_seed: 0` added; tests using `..Default::default()` or
  `Config::new` are unaffected.
