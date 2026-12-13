# Patch: `timeout_now_sent` flag in raft 0.7.0

Why (leader read lease): a follower acts on `MsgTimeoutNow` whenever it
arrives (`step_follower`, if promotable) and campaigns with
`CAMPAIGN_TRANSFER`, which voters grant past their lease (`in_lease` is
skipped for transfers). The leader aborts a transfer after an election
timeout (`tick_heartbeat`), but a late `MsgTimeoutNow` can still elect the
transferee. So once a leader sent `MsgTimeoutNow` in a term, its lease must
stay off for the rest of that term. `lead_transferee` alone cannot tell
(it is cleared on abort). The node reads the new flag in
`crates/node/src/leader.rs` (`lease_allowed`).

Applied on top of `vendor/raft-seeded-rng.md`. Nothing else changes.

## Diff (src/raft.rs)

```diff
@@ pub struct RaftCore<T: Storage> {
     pub lead_transferee: Option<u64>,
+
+    /// True once this node sent `MsgTimeoutNow` in its current term (patch:
+    /// vendor/raft-timeout-now-flag.md). The receiver campaigns past the
+    /// voters' lease whenever the message arrives, even after the transfer
+    /// was aborted here, so a leader read lease must not be used for the
+    /// rest of the term.
+    pub timeout_now_sent: bool,
@@ impl<T: Storage> Raft<T> {  (in `Raft::new`, inside `r: RaftCore { .. }`)
                 lead_transferee: None,
+                timeout_now_sent: false,
                 term: Default::default(),
@@ pub fn reset(&mut self, term: u64) {
         self.abort_leader_transfer();
+        self.timeout_now_sent = false;
@@ pub fn send_timeout_now(&mut self, to: u64) {
+        self.timeout_now_sent = true;
         let msg = new_message(to, MessageType::MsgTimeoutNow, None);
```

`reset` runs on every role change (`become_follower`/`candidate`/`leader`), so
the flag covers exactly one leadership term.
