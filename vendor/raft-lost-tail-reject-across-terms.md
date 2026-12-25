# Patch: a lost-tail member records longer-log and marked vote rejections across terms and roles in raft 0.7.0

Why: `vendor/raft-lost-tail-longer-log.md` and
`vendor/raft-lost-tail-request-weak-vote.md` keep `lost_tail_longer` and weaken
this member's vote when it hears from a peer holding a longer log, and
`vendor/raft-lost-tail.md` sets `lost_tail_peer_seen` on a marked refusal.
Vote rejections (`MsgRequestPreVoteResponse` and `MsgRequestVoteResponse` with
`reject == true`) only updated those fields inside `step_candidate()` when the
response matched the current term and role:

- a higher-term rejection (`m.term > self.term`) called `become_follower()` and
  was dropped in `step_follower()`, leaving `lost_tail_longer` at `(0, 0)` and
  `lost_tail_peer_seen` unset;
- a lower-term `MsgRequestPreVote` rejection (`m.term < self.term` at the
  responder) omitted `index`, `log_term`, and `LOST_TAIL_CONTEXT`;
- a lower-term rejection (`m.term < self.term` at the candidate, e.g. a
  pre-vote rejection arriving after a faster grant promoted `PreCandidate` to
  `Candidate`) returned early without updating `lost_tail_longer` or calling
  `self.prs.record_weak_vote(self.id)`;
- a stale equal-term `MsgRequestPreVoteResponse` arriving in `Candidate` (or a
  response arriving in `Follower`) returned early before recording
  `lost_tail_longer`, weakening `self.id`, or setting `lost_tail_peer_seen`.

Fix:
1. Call `self.note_lost_tail_vote_response(&m)` at the start of `Raft::step()`
   for `MsgRequestVoteResponse | MsgRequestPreVoteResponse` so a `lost_tail`
   member records `lost_tail_longer`, weakens `self.id`, and sets
   `lost_tail_peer_seen` regardless of term or role transitions.
2. Populate `index`, `log_term`, and (when `self.weak_votes()`)
   `LOST_TAIL_CONTEXT` on the `m.term < self.term` `MsgRequestPreVote`
   rejection path.

Tests: `a_lost_tail_candidate_defers_to_longer_log_rejections_across_terms` and
`a_lost_tail_member_sees_marked_rejection_across_terms` in
`crates/node/src/lost_tail_tests.rs`.

Applied on top of `vendor/raft-lost-tail-request-weak-vote.md` (and the patches
it is applied on). Nothing else changes.

## Diff (src/raft.rs)

```diff
@@ fn step(&mut self, m: Message) -> Result<()> {
     /// Steps the raft along via a message. This should be called everytime your raft receives a
     /// message from a peer.
     pub fn step(&mut self, m: Message) -> Result<()> {
+        if matches!(
+            m.get_msg_type(),
+            MessageType::MsgRequestVoteResponse | MessageType::MsgRequestPreVoteResponse
+        ) {
+            self.note_lost_tail_vote_response(&m);
+        }
+
         // Handle the message term, which may result in our stepping down to a follower.
@@
                 let mut to_send = new_message(m.from, MessageType::MsgRequestPreVoteResponse, None);
                 to_send.term = self.term;
                 to_send.reject = true;
+                // Where this log ends: a candidate that lost its tail learns of
+                // a longer one even when this member is at a higher term
+                // (patch: vendor/raft-lost-tail-reject-across-terms.md).
+                to_send.index = self.raft_log.last_index();
+                to_send.log_term = self.raft_log.last_term();
+                if self.weak_votes() {
+                    // Marked like a weak grant: the candidate learns another
+                    // member lost its tail too.
+                    to_send.context = LOST_TAIL_CONTEXT.to_vec().into();
+                }
                 self.r.send(to_send, &mut self.msgs);
@@ impl<T: Storage> Raft<T>
+    /// Record a longer log or weak-vote mark from a vote response regardless
+    /// of term or role (patch: vendor/raft-lost-tail-reject-across-terms.md).
+    fn note_lost_tail_vote_response(&mut self, m: &Message) {
+        if !self.lost_tail {
+            return;
+        }
+        let last = (self.raft_log.last_term(), self.raft_log.last_index());
+        if m.reject && (m.log_term, m.index) > last {
+            self.lost_tail_longer = cmp::max(self.lost_tail_longer, (m.log_term, m.index));
+            self.prs.record_weak_vote(self.id);
+        }
+        if m.get_context() == LOST_TAIL_CONTEXT {
+            self.lost_tail_peer_seen = true;
+        }
+    }
+
     /// This member's votes are weak (`lost_tail`, not given up waiting).
```
