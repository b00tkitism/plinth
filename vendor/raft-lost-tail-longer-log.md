# Patch: a lost tail defers to a longer log in raft 0.7.0

Why (sim seed 1555, periodic sync): entry 84 of a group removed member 1
and was committed on members 1 and 2; member 3 never had it. Member 2 then
lost it in a power loss, and member 1 lost power 15 s later (keeping it).
Member 2 restarted with `lost_tail`. Member 1's refusals were marked, so
member 2 set `lost_tail_peer_seen`, gave up after the grace and won with
member 3's vote: a leader without a committed entry, while the only
member holding it was reachable. `vendor/raft-lost-tail.md` promises
nothing is lost then.

A refusal from a longer log must not let the shorter one win, but it must
still count as "another member lost its tail too", or two members that
lost their tails with the third down would wait `lost_tail_alone_ms`
instead of the grace (`a_candidate_learns_that_another_member_lost_its_tail`).
So the two effects of giving up are split by log position:

1. A vote refusal carries where the refuser's log ends (`index`,
   `log_term`).
2. A candidate with `lost_tail` keeps the longest log that refused it in
   `lost_tail_longer`, and its own vote turns weak at once.
3. Its votes for itself or for any log below `lost_tail_longer` stay weak
   even with `lost_tail_may_vote`. Its votes for that log or a longer one
   count in full once it gave up, so the longer log can win.
   A (pre-)vote request from a longer log counts like a refusal: its
   sender may be no voter of the configuration this member's log ends with,
   so it is never asked and never refuses. In sim seed 3114 (`--copies
   --nodes 5`) a voter's log was damaged and cut to a point two changes of
   members ago, another voter was gone for good, and the third asked for the
   vote with every entry; an old voter with fewer asked first and won.
4. The node resets `lost_tail_longer` `Tune::lost_tail_grace_ms` after
   `Tune::lost_tail_alone_ms` (the member holding more may be gone for
   good; the vote counts in full only since the latter, and that member
   needs time to ask for it), logs it and counts it
   in `GroupStatus::tail_unguarded` (`crates/node/src/group.rs`,
   `stops_deferring`).
5. A member its configuration removed (or demoted to learner) may hold
   the entries the voters lost (in seed 1555 the removal itself). raft
   never lets it campaign; the node does when a voter whose log is behind
   it asks for a vote (`removed_and_ahead`), and hands
   leadership over once it won (`hand_over_if_removed`). `become_leader`
   no longer unwraps its own progress, which the removal deleted.

Tests: `a_member_that_gave_up_does_not_win_over_a_longer_log`,
`a_member_that_gave_up_votes_weakly_for_a_log_below_a_longer_one`,
`a_member_that_gave_up_defers_to_a_longer_log_that_asked`,
`a_removed_member_holding_what_the_voters_lack_campaigns_and_hands_it_on`
and `a_voter_or_an_equal_log_does_not_make_a_removed_member_campaign` in
`crates/node/src/lost_tail_tests.rs`;
`seed_1555_keeps_the_entry_only_a_removed_member_held` in
`crates/simrun/src/lib.rs`.

Applied on top of `vendor/raft-lost-tail.md` (and the patches it is applied
on). Nothing else changes.

## Diff (from the vendor tree, `patch -p1` in vendor/raft)

```diff
--- a/src/raft.rs
+++ b/src/raft.rs
@@ -238,6 +238,14 @@ pub struct RaftCore<T: Storage> {
     /// longer before `lost_tail_may_vote`.
     pub lost_tail_peer_seen: bool,
 
+    /// With `lost_tail`: the longest log (term, index) that refused a
+    /// (pre-)vote of this one (patch: vendor/raft-lost-tail-longer-log.md).
+    /// That member holds entries this one lacks, committed ones maybe, so
+    /// its own vote and its votes for a log below that one stay weak even
+    /// with `lost_tail_may_vote`. The node resets it after
+    /// `Tune::lost_tail_alone_ms`.
+    pub lost_tail_longer: (u64, u64),
+
     /// Elections this member won with weak votes (by every voter, some
     /// of which may have lost acknowledged writes): the node counts them.
     pub lost_tail_weak_wins: u64,
@@ -399,6 +407,7 @@ impl<T: Storage> Raft<T> {
                 lost_tail_verified: 0,
                 lost_tail_may_vote: false,
                 lost_tail_peer_seen: false,
+                lost_tail_longer: (0, 0),
                 lost_tail_weak_wins: 0,
                 term: Default::default(),
                 election_elapsed: Default::default(),
@@ -1277,8 +1286,13 @@ impl<T: Storage> Raft<T> {
         // (perhaps after having received a snapshot as a result). The leader is
         // trivially in this state. Note that r.reset() has initialized this
         // progress with the last index already.
+        // A member its configuration removed has no progress of its own: it
+        // may still win to hand on entries only it holds (patch:
+        // vendor/raft-lost-tail-longer-log.md).
         let id = self.id;
-        self.mut_prs().get_mut(id).unwrap().become_replicate();
+        if let Some(pr) = self.mut_prs().get_mut(id) {
+            pr.become_replicate();
+        }
 
         // Conservatively set the pending_conf_index to the last index in the
         // log. There may or may not be a pending config change, but it's
@@ -1324,7 +1338,7 @@ impl<T: Storage> Raft<T> {
             (MessageType::MsgRequestVote, self.term)
         };
         let self_id = self.id;
-        if self.weak_votes() {
+        if self.weak_vote_for(self.raft_log.last_term(), self.raft_log.last_index()) {
             self.prs.record_weak_vote(self_id);
         }
         if VoteResult::Won == self.poll(self_id, vote_msg, true) {
@@ -1544,7 +1558,7 @@ impl<T: Storage> Raft<T> {
                         new_message(m.from, vote_resp_msg_type(m.get_msg_type()), None);
                     to_send.reject = false;
                     to_send.term = m.term;
-                    if self.weak_votes() {
+                    if self.weak_vote_for(m.log_term, m.index) {
                         // ...a weak vote if we lost a tail we acknowledged
                         // (patch: vendor/raft-lost-tail.md).
                         to_send.context = LOST_TAIL_CONTEXT.to_vec().into();
@@ -1564,6 +1578,11 @@ impl<T: Storage> Raft<T> {
                     let (commit, commit_term) = self.raft_log.commit_info();
                     to_send.commit = commit;
                     to_send.commit_term = commit_term;
+                    // Where this log ends: a candidate that lost its tail
+                    // learns of a longer one (patch:
+                    // vendor/raft-lost-tail-longer-log.md).
+                    to_send.index = self.raft_log.last_index();
+                    to_send.log_term = self.raft_log.last_term();
                     if self.weak_votes() {
                         // Marked like a weak grant: the candidate learns
                         // another member lost its tail too.
@@ -2398,6 +2417,13 @@ impl<T: Storage> Raft<T> {
                     return Ok(());
                 }
 
+                let last = (self.raft_log.last_term(), self.raft_log.last_index());
+                if m.reject && self.lost_tail && (m.log_term, m.index) > last {
+                    // A member holding more refused: it must win, not this
+                    // one (patch: vendor/raft-lost-tail-longer-log.md).
+                    self.lost_tail_longer = cmp::max(self.lost_tail_longer, (m.log_term, m.index));
+                    self.prs.record_weak_vote(self.id);
+                }
                 if m.get_context() == LOST_TAIL_CONTEXT {
                     self.lost_tail_peer_seen = true;
                     if !m.reject {
@@ -2673,6 +2699,13 @@ impl<T: Storage> Raft<T> {
         self.lost_tail && !self.lost_tail_may_vote
     }
 
+    /// A vote of this member for a log ending at (`term`, `index`) is weak:
+    /// `weak_votes`, or that log is below the longest one that refused this
+    /// member (patch: vendor/raft-lost-tail-longer-log.md).
+    fn weak_vote_for(&self, term: u64, index: u64) -> bool {
+        self.weak_votes() || (self.lost_tail && (term, index) < self.lost_tail_longer)
+    }
+
     /// Clear `lost_tail` once this member's commit reached the leader's
     /// (`leader_commit`), through entries an append of this term verified,
     /// at an entry of the leader's term: every entry committed before, the
```

The part for requests (rule 3), on top of every other patch:

```diff
--- a/src/raft.rs
+++ b/src/raft.rs
@@ -244,10 +244,11 @@
     pub lost_tail_peer_seen: bool,
 
     /// With `lost_tail`: the longest log (term, index) that refused a
-    /// (pre-)vote of this one (patch: vendor/raft-lost-tail-longer-log.md).
+    /// (pre-)vote of this one or asked for one (patch:
+    /// vendor/raft-lost-tail-longer-log.md).
     /// That member holds entries this one lacks, committed ones maybe, so
     /// its own vote and its votes for a log below that one stay weak even
-    /// with `lost_tail_may_vote`. The node resets it after
+    /// with `lost_tail_may_vote`. The node resets it some time after
     /// `Tune::lost_tail_alone_ms`.
     pub lost_tail_longer: (u64, u64),
 
@@ -1549,6 +1550,12 @@
         match m.get_msg_type() {
             MessageType::MsgHup => self.hup(false),
             MessageType::MsgRequestVote | MessageType::MsgRequestPreVote => {
+                let last = (self.raft_log.last_term(), self.raft_log.last_index());
+                if self.lost_tail && (m.log_term, m.index) > last {
+                    // It may be no voter this member knows, so never refuse it
+                    // (patch: vendor/raft-lost-tail-longer-log.md).
+                    self.lost_tail_longer = cmp::max(self.lost_tail_longer, (m.log_term, m.index));
+                }
                 // We can vote if this is a repeat of a vote we've already cast...
                 let can_vote = (self.vote == m.from) ||
                     // ...we haven't voted and we don't think there's a leader yet in this term...
@@ -2768,8 +2775,8 @@
     }
 
     /// A vote of this member for a log ending at (`term`, `index`) is weak:
-    /// `weak_votes`, or that log is below the longest one that refused this
-    /// member (patch: vendor/raft-lost-tail-longer-log.md).
+    /// `weak_votes`, or that log is below the longest one this member heard
+    /// of (patch: vendor/raft-lost-tail-longer-log.md).
     fn weak_vote_for(&self, term: u64, index: u64) -> bool {
         self.weak_votes() || (self.lost_tail && (term, index) < self.lost_tail_longer)
     }
```
