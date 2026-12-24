# Patch: a probed peer is probed until it answers in raft 0.7.0

Why (sim seed 365326765): with periodic sync a member can lose entries it
acknowledged. The leader still counts them (`matched`), so when the member
says it lacks them and the one append that brings them back is lost too (the
member stopped again), nothing sends them again: a heartbeat response asks
only whether `matched` is behind the log. In a group without new writes the
member lacks them for good. It cannot take over the lead, and the entry is on
fewer members than the leader counts.

Both rules are those of etcd's raft (`MsgHeartbeatResp`, `MsgAppResp`):

- a heartbeat response from a peer being probed sends the append again;
- an answer that a probed peer has exactly `matched` ends the probe, so a
  group at rest sends no more than that.

Test: `an_entry_a_member_lost_is_sent_until_it_arrives` in
`crates/node/src/lost_tail_tests.rs`.

Applied on top of the other patches here. Nothing else changes.

## Diff (src/raft.rs)

```diff
@@ fn handle_append_response(&mut self, m: &Message) {
-        if !pr.maybe_update(m.index) {
+        // A probed peer that has what it had before is probed no more (patch:
+        // vendor/raft-probe-again.md).
+        let probed = pr.state == ProgressState::Probe && pr.matched == m.index;
+        if !pr.maybe_update(m.index) && !probed {
             return;
         }
@@ fn handle_heartbeat_response(&mut self, m: &Message) {
-        // Does it request snapshot?
-        if pr.matched < self.r.raft_log.last_index() || pr.pending_request_snapshot != INVALID_INDEX
+        // Does it request snapshot? A probed peer may lack what it had (patch:
+        // vendor/raft-probe-again.md).
+        if pr.matched < self.r.raft_log.last_index()
+            || pr.state == ProgressState::Probe
+            || pr.pending_request_snapshot != INVALID_INDEX
         {
```
