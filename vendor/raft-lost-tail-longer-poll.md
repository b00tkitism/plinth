# Patch: block `Raft::poll` election win while `lost_tail` defers to `lost_tail_longer` in raft 0.7.0

Why: `vendor/raft-lost-tail-longer-log.md` and
`vendor/raft-lost-tail-request-weak-vote.md` record `lost_tail_longer` whenever
a `lost_tail` member sees a vote refusal or (pre-)vote request from a peer with
a longer log (which may be outside this member's stale configuration), and mark
its self-vote as weak. However, `ProgressTracker::tally_votes` still returns
`VoteResult::Won` whenever every voter in the candidate's (possibly stale)
configuration grants (or whenever a strong quorum of peers unaware of the
longer log grants), and `Raft::poll` never checked `lost_tail_longer`. A
`lost_tail` candidate could therefore win immediately at its shorter log and
discard committed entries held by the longer-log peer.

Fix: in `Raft::poll`, demote `VoteResult::Won` to `VoteResult::Pending`
whenever `self.lost_tail && (self.raft_log.last_term(), self.raft_log.last_index()) < self.lost_tail_longer`.

Test: `lost_tail_candidate_does_not_win_poll_while_deferring_to_longer_log` in
`crates/node/src/group.rs`.

Applied on top of `vendor/raft-lost-tail-request-weak-vote.md`. Nothing else
changes.

## Diff (src/raft.rs)

```diff
@@ fn poll(&mut self, from: u64, t: MessageType, vote: bool) -> VoteResult {
         if res == VoteResult::Won && self.prs.won_by_weak_votes() && !self.removed_members_granted() {
             // Every voter granted, but a member the newest change removed
             // may hold an entry none of them does (patch:
             // vendor/raft-lost-tail.md, rule 8).
             res = VoteResult::Pending;
             self.ask_removed_members();
         }
+        if res == VoteResult::Won
+            && self.lost_tail
+            && (self.raft_log.last_term(), self.raft_log.last_index()) < self.lost_tail_longer
+        {
+            // A reachable peer holds a longer log: defer to it even if every
+            // voter of our (possibly stale) configuration granted (patch:
+            // vendor/raft-lost-tail-longer-poll.md).
+            res = VoteResult::Pending;
+        }
```
