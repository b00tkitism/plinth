# Patch: verify committed/compacted terms before acknowledging `m.index < committed` in raft 0.7.0

Why (periodic sync, allowed loss): after two members lose committed entries in
one power loss and elect a new leader without the third member
(`vendor/raft-lost-commit.md`), the third member may already have compacted a
prefix (`first_index = 101`, `prev_term(100) = 2`, `committed >= 100`) that
conflicts with the new leader's entries (`99..=101` in term 3).

When the leader backs up and sends `MsgAppend(prev=98, log_term=2,
entries=[99(t3), 100(t3), 101(t3)])`, `handle_append_entries` took the
`m.index < self.raft_log.committed` fast path and unconditionally sent a
non-rejecting `MsgAppendResponse { index: min(committed, m.index + len) }`
(`100`) without checking whether `m` agreed with the follower's log up to
`committed`. That caused the leader to advance `matched = 100` (falsely
committing `99..=100` on a single replica) and then permanently drop subsequent
rejections at `100` as stale in `Progress::maybe_decr_to` (`rejected ==
matched` in `Replicate`).

Likewise, a mismatching uncompacted probe (`m.index < committed`, `m.index >=
first_index`, `m.log_term != term(m.index)`) forced the node to lower
`committed`/`applied` before `step()` even though the probe carried no
replacing entries, breaking `RamTail`'s `(applied, committed]` invariant if
commit later advanced without overwriting the probed index.

Fix:
1. Add `conflicts_with_committed(index, term)` and `first_committed_conflict(m)`
   checking `(m.index, m.log_term)` and `m.entries` up to `committed`,
   including the compacted boundary `base = first_index - 1` (`!match_term`)
   and compacted indexes `< base` whose term exceeds `term(base)`.
2. In `handle_append_entries` (`m.index < self.raft_log.committed`):
   - If the first conflict is at or below `base` (compacted): reply with
     `reject: true`, `index: m.index`, `request_snapshot: max(base, 1)`, and
     `commit: self.raft_log.committed` so the leader never falsely advances
     `matched` and sends a snapshot once one `>= base` is available.
   - If the first conflict is uncompacted at `m.index`: reject via
     `find_conflict_by_term` so the leader backs up without lowering
     `committed`/`applied` on a rejected probe.
   - If the first conflict is uncompacted after `m.index`: acknowledge only
     the matching prefix `conflict - 1` so the leader next appends starting at
     `conflict`.
3. In `handle_snapshot` (`restore` returned `false`): if `sindex < committed`
   and `(sindex, sterm)` conflicts with `committed`, reject with
   `request_snapshot` instead of acknowledging `sindex`.

Tests: `compacted_boundary_conflict_does_not_false_ack_or_wedge` and
`rejected_append_probe_does_not_lower_commit_below_ram_tail` in
`crates/node/src/group.rs`.

Applied on top of `vendor/raft-lost-commit.md` (and the patches it is applied
on). Nothing else changes.

## Diff (src/raft.rs)

```diff
@@ impl<T: Storage> Raft<T>
+    fn conflicts_with_committed(&self, index: u64, term: u64) -> bool {
+        if index > self.raft_log.committed {
+            return false;
+        }
+        let base = self.raft_log.first_index().saturating_sub(1);
+        if index >= base {
+            !self.raft_log.match_term(index, term)
+        } else {
+            self.raft_log
+                .term(base)
+                .is_ok_and(|base_term| term > base_term)
+        }
+    }
+
+    fn first_committed_conflict(&self, m: &Message) -> Option<u64> {
+        [(m.index, m.log_term)]
+            .into_iter()
+            .chain(m.entries.iter().map(|e| (e.index, e.term)))
+            .find_map(|(i, t)| self.conflicts_with_committed(i, t).then_some(i))
+    }
+
     pub fn handle_append_entries(&mut self, m: &Message) {
@@
         if m.index < self.raft_log.committed {
             let mut to_send = Message::default();
             to_send.set_msg_type(MessageType::MsgAppendResponse);
             to_send.to = m.from;
+            if let Some(conflict) = self.first_committed_conflict(m) {
+                let base = self.raft_log.first_index().saturating_sub(1);
+                if conflict <= base {
+                    to_send.index = m.index;
+                    to_send.reject = true;
+                    to_send.request_snapshot = cmp::max(base, 1);
+                } else if conflict == m.index {
+                    let hint_index = cmp::min(m.index, self.raft_log.last_index());
+                    let (hint_index, hint_term) =
+                        self.raft_log.find_conflict_by_term(hint_index, m.log_term);
+                    if hint_term.is_none() {
+                        fatal!(self.logger, "term({index}) must be valid", index = hint_index)
+                    }
+                    to_send.index = m.index;
+                    to_send.reject = true;
+                    to_send.reject_hint = hint_index;
+                    to_send.log_term = hint_term.unwrap();
+                    if self.lost_tail {
+                        to_send.context = LOST_TAIL_CONTEXT.to_vec().into();
+                    }
+                } else {
+                    to_send.index = conflict.saturating_sub(1);
+                }
+                to_send.commit = self.raft_log.committed;
+                self.r.send(to_send, &mut self.msgs);
+                return;
+            }
             to_send.index = cmp::min(self.raft_log.committed, m.index + m.entries.len() as u64);
@@ fn handle_snapshot(&mut self, mut m: Message) {
             let mut to_send = Message::default();
             to_send.set_msg_type(MessageType::MsgAppendResponse);
             to_send.to = m.from;
-            // Only what this snapshot shows (patch: vendor/raft-lost-commit.md).
-            to_send.index = cmp::min(self.raft_log.committed, sindex);
+            if sindex < self.raft_log.committed && self.conflicts_with_committed(sindex, sterm) {
+                let base = self.raft_log.first_index().saturating_sub(1);
+                to_send.index = sindex;
+                to_send.reject = true;
+                to_send.request_snapshot = if sindex <= base {
+                    cmp::max(base, 1)
+                } else {
+                    self.raft_log.committed
+                };
+                to_send.commit = self.raft_log.committed;
+            } else {
+                // Only what this snapshot shows (patch: vendor/raft-lost-commit.md).
+                to_send.index = cmp::min(self.raft_log.committed, sindex);
+            }
             self.r.send(to_send, &mut self.msgs);
```
