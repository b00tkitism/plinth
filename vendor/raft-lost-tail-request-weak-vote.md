# Patch: a lost-tail candidate weakens its own vote when a longer log asks in raft 0.7.0

Why: `vendor/raft-lost-tail-longer-log.md` records `lost_tail_longer` when a
member with `lost_tail` receives a (pre-)vote request from a longer log, so
that member defers to a reachable peer holding committed entries it lacks (even
one outside its cut configuration). When the member is already campaigning as a
`Candidate` with `lost_tail_may_vote` set, its own vote was cast strong at
`campaign()` time:

- a future-term `MsgRequestPreVote` or equal-term `MsgRequestVote` from a
  longer log updated `lost_tail_longer` without calling
  `self.prs.record_weak_vote(self.id)` (unlike the refusal path in
  `step_candidate`), so a grant from a peer with an equally short log still
  elected this candidate and lost the longer log's committed entries;
- a lower-term `MsgRequestPreVote` or `MsgRequestVote` from a longer log
  returned early in the `m.term < self.term` branch without updating
  `lost_tail_longer` or weakening our own vote.

Fix: record `lost_tail_longer` and call `self.prs.record_weak_vote(self.id)` in
both paths whenever `self.lost_tail` is set and the requesting peer's
`(m.log_term, m.index)` is ahead of ours.

Test: `a_candidate_that_hears_a_longer_log_ask_does_not_win` in
`crates/node/src/lost_tail_tests.rs`.

Applied on top of `vendor/raft-lost-tail-longer-log.md` (and the patches it is
applied on). Nothing else changes.

## Diff (src/raft.rs)

```diff
@@ fn step(&mut self, m: Message) -> Result<()> {
             } else {
                 // ignore other cases
                 info!(
                     self.logger,
                     "ignored a message with lower term from {from}",
                     from = m.from;
                     "term" => self.term,
                     "msg type" => ?m.get_msg_type(),
                     "msg term" => m.term
                 );
             }
+            if self.lost_tail
+                && (m.get_msg_type() == MessageType::MsgRequestVote
+                    || m.get_msg_type() == MessageType::MsgRequestPreVote)
+                && (m.log_term, m.index) > (self.raft_log.last_term(), self.raft_log.last_index())
+            {
+                // A lower-term member holding more may still be catching up to
+                // our term (patch: vendor/raft-lost-tail-request-weak-vote.md).
+                self.lost_tail_longer = cmp::max(self.lost_tail_longer, (m.log_term, m.index));
+                self.prs.record_weak_vote(self.id);
+            }
             return Ok(());
         }
 
         #[cfg(feature = "failpoints")]
         fail_point!("before_step");
 
         match m.get_msg_type() {
             MessageType::MsgHup => self.hup(false),
             MessageType::MsgRequestVote | MessageType::MsgRequestPreVote => {
                 let last = (self.raft_log.last_term(), self.raft_log.last_index());
                 if self.lost_tail && (m.log_term, m.index) > last {
                     // It may be no voter this member knows, so never refuse it
                     // (patch: vendor/raft-lost-tail-longer-log.md).
                     self.lost_tail_longer = cmp::max(self.lost_tail_longer, (m.log_term, m.index));
+                    // Weaken our own vote in an active election too (patch:
+                    // vendor/raft-lost-tail-request-weak-vote.md).
+                    self.prs.record_weak_vote(self.id);
                 }
```
