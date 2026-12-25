# Patch: lost-tail guard in raft 0.7.0

Why: with `sync_on_commit = false` a
member reports entries persisted before they are synced. A power loss can
take the last `periodic_sync_ms` of them, so the member may lack entries
it acknowledged. In both sync modes, so may a member whose log was damaged
and cut in front of the damage. Plain raft then goes wrong in two ways, both seen in the
simulator:

- The leader still believes the old `matched`. Its heartbeat carries
  `commit = min(matched, committed)` past the member's last index, and
  `RaftLog::commit_to` panics ("to_commit N is out of range"). A
  rejection at or below `matched` is dropped as stale, so the member never
  catches up.
- The member votes as if it still held the tail. A quorum of it and a
  member that never had the write can elect a leader without an
  acknowledged entry (lost write, replicas diverge from what clients saw).

The node sets `lost_tail` on a member whose log was cut at damage
(`crates/node/src/group.rs`, `RaftLog::is_cut`), and in periodic-sync mode
on one whose log was last opened in another machine boot
(`RaftLog::rebooted`). With it:

1. Its votes (and pre-votes) are weak: the response carries
   `LOST_TAIL_CONTEXT`. A candidate wins only if the votes of the other
   members make a quorum on their own, or if every voter granted (then the
   winner's log is at least as long as each member's, so it holds every
   write that survived). It may campaign; its own vote is weak too.
2. It commits on a heartbeat only up to what an append of this term
   verified, and while nothing is verified it answers a heartbeat with a
   marked append rejection.
3. A leader that receives a marked rejection, while it believes the
   member matches past its commit (or replicates to it), sets `matched` to
   at most the member's commit and probes from there. A snapshot on its way
   carries on, and a probe already at or below the commit takes the
   rejection as an ordinary one: restarting either at every heartbeat
   answer would never finish it (sim seed 5745).
4. It is cleared when its commit reaches the leader's through verified
   entries at an entry of the leader's term, or when it becomes leader.
   The leader's commit is the one its appends name (`lost_tail_commit`).
   A heartbeat names a lower one, `min(matched, commit)`: it was 0 in one
   sent before the leader first heard from the member, and the end of the
   first part when the lost entries came back in parts. Compared with
   that, the guard ended while acknowledged entries were still missing
   (sim seed 5509 of the merged 1.6 fixes). A heartbeat still clears it
   once its commit gets there: in a group without writes nothing else
   carries the last commit.
5. `lost_tail_may_vote` makes its votes count in full again; 2 and 3
   still hold. The node sets it once `Tune::lost_tail_grace_ms` ran out
   and `lost_tail_peer_seen`, else once `Tune::lost_tail_alone_ms` ran out.
6. `lost_tail_weak_wins` counts elections won only through weak votes;
   the node reports them in `GroupStatus::tail_unguarded`.
7. A member with weak votes marks its vote refusals too, and a candidate
   that gets a marked answer (grant or refusal) sets `lost_tail_peer_seen`:
   another member lost its tail as well. Without it the writes this member
   lost are held by members that may only be away; giving up early lost an
   acknowledged write after ONE power loss (sim seed 5745).
8. `lost_tail_removed` (set by the node: the voters
   the newest configuration change removed or demoted, while the log keeps
   the configuration before it). raft counts a member by the
   configuration it applied, so the old quorum may commit an entry with
   the help of a member a change removes: a leader counting it while the
   removal is pending, or that member leading while it holds its removal
   unapplied. A voter of the new configuration that held the entry can
   lose it to one power loss and keep the change; then every voter of the
   new configuration may lack it (sim seed 1460). So a win only through
   weak votes ("every voter granted") also needs the votes of these
   members. The same goes for a voter added by a change that this member
   holds but has not applied: the leader may have committed entries with
   its help, and it alone holds them once the leader lost them. The node
   adds those voters to the list before each campaign. Only then does a
   candidate send them its (pre-)vote request, and `RawNode::step`
   lets their vote answers through (it drops other answers from members
   the configuration lacks). One that
   holds more refuses (rule 7 and `vendor/raft-lost-tail-longer-log.md`
   then let it win and hand its entries on); one that is gone for good
   leaves the election to the guard's timeouts (rule 5). Nothing changes
   while the list is empty. The list empties once a committed trim passes
   the change, also while the member still owes the compaction. A trim passes it only below a snapshot at or above the
   change that the proposing leader wrote itself (a leader tracks only
   its own snapshots), so its proposer applied the change: it commits
   the trim with the new configuration and never sends it to the removed
   member, whose log then stays below this member's (the compaction
   syncs it). A trim committed while the change was still pending stops
   below it. The leader snapshots as soon as it applies such a change,
   or once it leads with a non-empty list, so the trim follows within
   seconds of the upload (`Leader::snapshot_soon`; a snapshot is taken
   at the last applied batch, so in an idle group an empty batch is
   proposed past the change first); learners and change-stream cursors
   can still hold it back. The diff is below the main one.

9. A member that nothing told of a loss (a disk that lost writes it had
   synced) learns it from the leader's heartbeat: a commit past its log is
   one it acknowledged. It sets `lost_tail` itself instead of the panic,
   which came back at every start.
10. An append from in front of its commit verifies the entries it holds
   too (same index, same term). A member that lost nothing comes back with
   its commit at its last entry, answers a heartbeat with a rejection there,
   and the leader probes from in front of that entry: always the same append,
   so in a group without writes the guard never ended (sim seed 47 of
   `--copies --nodes 5`). The diff is the last one below.

Tests: `crates/node/src/lost_tail_tests.rs` (raft with `MemStorage`) and
the simulator seeds pinned in `crates/sim/src/lib.rs`.

Applied on top of the other vendor/raft-*.md patches. Nothing else changes.
`vendor/raft-lost-tail-longer-log.md` extends it (sim seed 1555).

## Diff (from the vendor tree, `patch -p1` in vendor/raft)

```diff
--- a/src/lib.rs
+++ b/src/lib.rs
@@ -521,7 +521,7 @@
 
 pub use crate::raft::{
     vote_resp_msg_type, Raft, SoftState, StateRole, CAMPAIGN_ELECTION, CAMPAIGN_PRE_ELECTION,
-    CAMPAIGN_TRANSFER, INVALID_ID, INVALID_INDEX,
+    CAMPAIGN_TRANSFER, INVALID_ID, INVALID_INDEX, LOST_TAIL_CONTEXT,
 };
 pub use confchange::{Changer, MapChange};
 pub use config::Config;
--- a/src/raft.rs
+++ b/src/raft.rs
@@ -158,6 +158,10 @@
     }
 }
 
+/// Context of an append rejection from a member that may have lost an
+/// acknowledged log tail (patch: vendor/raft-lost-tail.md).
+pub const LOST_TAIL_CONTEXT: &[u8] = b"lost-tail";
+
 /// The core struct of raft consensus.
 ///
 /// It's a helper struct to get around rust borrow checks.
@@ -210,6 +214,34 @@
     /// rest of the term.
     pub timeout_now_sent: bool,
 
+    /// This member may have lost a log tail it had acknowledged (patch:
+    /// vendor/raft-lost-tail.md; set by the node after a power loss in
+    /// periodic-sync mode). Until cleared its votes are weak (they win an
+    /// election only with every voter's, or beside a quorum of others),
+    /// it commits only entries an append of this term verified, and it
+    /// marks its append rejections so the leader drops its stale match.
+    /// Cleared once its commit reaches the leader's, through entries an
+    /// append of this term verified, at an entry of the leader's term.
+    pub lost_tail: bool,
+
+    /// With `lost_tail`: the last index an append of the current term
+    /// verified (0 = none yet).
+    pub lost_tail_verified: u64,
+
+    /// With `lost_tail`: its votes count in full again (the node gave up
+    /// waiting to catch up); the rest of `lost_tail` still holds.
+    pub lost_tail_may_vote: bool,
+
+    /// With `lost_tail`: another member answered a (pre-)vote of this one
+    /// as one that lost its tail too. Without that, a quorum of members
+    /// that hold every acknowledged write may still form; the node waits
+    /// longer before `lost_tail_may_vote`.
+    pub lost_tail_peer_seen: bool,
+
+    /// Elections this member won with weak votes (by every voter, some
+    /// of which may have lost acknowledged writes): the node counts them.
+    pub lost_tail_weak_wins: u64,
+
     /// Only one conf change may be pending (in the log, but not yet
     /// applied) at a time. This is enforced via `pending_conf_index`, which
     /// is set to a value >= the log index of the latest pending
@@ -363,6 +395,11 @@
                 leader_id: Default::default(),
                 lead_transferee: None,
                 timeout_now_sent: false,
+                lost_tail: false,
+                lost_tail_verified: 0,
+                lost_tail_may_vote: false,
+                lost_tail_peer_seen: false,
+                lost_tail_weak_wins: 0,
                 term: Default::default(),
                 election_elapsed: Default::default(),
                 pending_conf_index: Default::default(),
@@ -1009,6 +1046,7 @@
 
         self.abort_leader_transfer();
         self.timeout_now_sent = false;
+        self.lost_tail_verified = 0;
 
         self.prs.reset_votes();
 
@@ -1286,6 +1324,9 @@
             (MessageType::MsgRequestVote, self.term)
         };
         let self_id = self.id;
+        if self.weak_votes() {
+            self.prs.record_weak_vote(self_id);
+        }
         if VoteResult::Won == self.poll(self_id, vote_msg, true) {
             // We won the election after voting for ourselves (which must mean that
             // this is a single-node cluster).
@@ -1503,6 +1544,11 @@
                         new_message(m.from, vote_resp_msg_type(m.get_msg_type()), None);
                     to_send.reject = false;
                     to_send.term = m.term;
+                    if self.weak_votes() {
+                        // ...a weak vote if we lost a tail we acknowledged
+                        // (patch: vendor/raft-lost-tail.md).
+                        to_send.context = LOST_TAIL_CONTEXT.to_vec().into();
+                    }
                     self.r.send(to_send, &mut self.msgs);
                     if m.get_msg_type() == MessageType::MsgRequestVote {
                         // Only record real votes.
@@ -1518,6 +1564,11 @@
                     let (commit, commit_term) = self.raft_log.commit_info();
                     to_send.commit = commit;
                     to_send.commit_term = commit_term;
+                    if self.weak_votes() {
+                        // Marked like a weak grant: the candidate learns
+                        // another member lost its tail too.
+                        to_send.context = LOST_TAIL_CONTEXT.to_vec().into();
+                    }
                     self.r.send(to_send, &mut self.msgs);
                     self.maybe_commit_by_vote(&m);
                 }
@@ -1743,6 +1794,28 @@
         // update followers committed index via append response
         pr.update_committed(m.commit);
 
+        // The follower may have lost a tail it had acknowledged (patch:
+        // vendor/raft-lost-tail.md): its match may be stale. Fall back to
+        // its commit (entries it holds for sure) and probe from there; a
+        // rejection at or below the match would otherwise be dropped as
+        // out of order and the follower would never catch up. The probe
+        // also verifies its log for it when nothing was lost. A snapshot
+        // on its way carries on (restarting it at every heartbeat would
+        // never finish it); a probe already at or below its commit takes
+        // the rejection as usual.
+        if m.reject && m.get_context() == LOST_TAIL_CONTEXT {
+            if pr.state == ProgressState::Snapshot {
+                return;
+            }
+            if pr.matched > m.commit || pr.state == ProgressState::Replicate {
+                pr.matched = cmp::min(pr.matched, m.commit);
+                pr.become_probe();
+                pr.next_idx = m.commit + 1;
+                self.send_append(m.from);
+                return;
+            }
+        }
+
         if m.reject {
             // RejectHint is the suggested next base entry for appending (i.e.
             // we try to append entry RejectHint+1 next), and LogTerm is the
@@ -2256,6 +2329,21 @@
                 if self.state == StateRole::PreCandidate {
                     self.campaign(CAMPAIGN_ELECTION);
                 } else {
+                    if self.prs.won_by_weak_votes() {
+                        self.lost_tail_weak_wins += 1;
+                        warn!(
+                            self.logger,
+                            "elected by every voter, some of which may have lost acknowledged writes";
+                            "term" => self.term,
+                        );
+                    }
+                    // Its log is at least as long as a quorum of intact
+                    // members' (or as every member's): it holds every
+                    // acknowledged write that survived.
+                    self.lost_tail = false;
+                    self.lost_tail_verified = 0;
+                    self.lost_tail_may_vote = false;
+                    self.lost_tail_peer_seen = false;
                     self.become_leader();
                     self.bcast_append();
                 }
@@ -2310,6 +2398,12 @@
                     return Ok(());
                 }
 
+                if m.get_context() == LOST_TAIL_CONTEXT {
+                    self.lost_tail_peer_seen = true;
+                    if !m.reject {
+                        self.prs.record_weak_vote(m.from);
+                    }
+                }
                 self.poll(m.from, m.get_msg_type(), !m.reject);
                 self.maybe_commit_by_vote(&m);
             }
@@ -2495,6 +2589,10 @@
             .maybe_append(m.index, m.log_term, m.commit, &m.entries)
         {
             to_send.set_index(last_idx);
+            if self.lost_tail {
+                self.lost_tail_verified = cmp::max(self.lost_tail_verified, last_idx);
+                self.maybe_clear_lost_tail(m.commit);
+            }
         } else {
             debug!(
                 self.logger,
@@ -2523,6 +2621,9 @@
             to_send.reject = true;
             to_send.reject_hint = hint_index;
             to_send.log_term = hint_term.unwrap();
+            if self.lost_tail {
+                to_send.context = LOST_TAIL_CONTEXT.to_vec().into();
+            }
         }
         to_send.set_commit(self.raft_log.committed);
         self.r.send(to_send, &mut self.msgs);
@@ -2531,7 +2632,30 @@
     // TODO: revoke pub when there is a better way to test.
     /// For a message, commit and send out heartbeat.
     pub fn handle_heartbeat(&mut self, mut m: Message) {
-        self.raft_log.commit_to(m.commit);
+        // The leader knows this member held more (patch:
+        // vendor/raft-lost-tail.md, rule 9).
+        self.lost_tail |= m.commit > self.raft_log.last_index();
+        if self.lost_tail {
+            // Only what an append of this term verified may commit: the
+            // surviving tail may hold entries the leader replaced.
+            let verified = cmp::min(self.lost_tail_verified, self.raft_log.last_index());
+            self.raft_log.commit_to(cmp::min(m.commit, verified));
+            if self.lost_tail_verified == 0 {
+                // The leader may believe this member holds more than it
+                // does and send nothing: tell it (see handle_append_response).
+                let last = self.raft_log.last_index();
+                let mut reject = Message::default();
+                reject.set_msg_type(MessageType::MsgAppendResponse);
+                reject.to = m.from;
+                reject.index = last;
+                reject.reject = true;
+                reject.reject_hint = last;
+                reject.log_term = self.raft_log.term(last).unwrap_or(0);
+                reject.commit = self.raft_log.committed;
+                reject.context = LOST_TAIL_CONTEXT.to_vec().into();
+                self.r.send(reject, &mut self.msgs);
+            }
+            self.maybe_clear_lost_tail(m.commit);
+        } else {
+            self.raft_log.commit_to(m.commit);
+        }
         if self.pending_request_snapshot != INVALID_INDEX {
             self.send_request_snapshot();
             return;
@@ -2544,6 +2668,37 @@
         self.r.send(to_send, &mut self.msgs);
     }
 
+    /// This member's votes are weak (`lost_tail`, not given up waiting).
+    fn weak_votes(&self) -> bool {
+        self.lost_tail && !self.lost_tail_may_vote
+    }
+
+    /// Clear `lost_tail` once this member's commit reached the leader's
+    /// (`leader_commit`), through entries an append of this term verified,
+    /// at an entry of the leader's term: every entry committed before, the
+    /// acknowledged ones it lost included, is then in its log again
+    /// (patch: vendor/raft-lost-tail.md).
+    fn maybe_clear_lost_tail(&mut self, leader_commit: u64) {
+        let committed = self.raft_log.committed;
+        // Verified by an append of this term, not merely recovered: the
+        // recovered commit may sit at a stale tail the leader replaced.
+        if self.lost_tail_verified >= leader_commit
+            && committed >= leader_commit
+            && self.raft_log.term(committed).ok() == Some(self.term)
+        {
+            info!(
+                self.logger,
+                "caught up after a possible log tail loss";
+                "commit" => committed,
+                "term" => self.term,
+            );
+            self.lost_tail = false;
+            self.lost_tail_verified = 0;
+            self.lost_tail_may_vote = false;
+            self.lost_tail_peer_seen = false;
+        }
+    }
+
     fn handle_snapshot(&mut self, mut m: Message) {
         let metadata = m.get_snapshot().get_metadata();
         let (sindex, sterm) = (metadata.index, metadata.term);
--- a/src/tracker.rs
+++ b/src/tracker.rs
@@ -198,6 +198,9 @@
     #[doc(hidden)]
     #[get = "pub"]
     votes: HashMap<u64, bool>,
+    /// Granted votes from members that may have lost an acknowledged log
+    /// tail (patch: vendor/raft-lost-tail.md).
+    weak_votes: Vec<u64>,
     #[get = "pub(crate)"]
     max_inflight: usize,
 
@@ -219,6 +222,7 @@
             ),
             conf: Configuration::with_capacity(voters, learners),
             votes: HashMap::with_capacity_and_hasher(voters, DefaultHashBuilder::default()),
+            weak_votes: Vec::new(),
             max_inflight,
             group_commit: false,
         }
@@ -290,6 +294,30 @@
     /// Prepares for a new round of vote counting via recordVote.
     pub fn reset_votes(&mut self) {
         self.votes.clear();
+        self.weak_votes.clear();
+    }
+
+    /// Records that `id` granted its vote but may have lost an
+    /// acknowledged log tail (patch: vendor/raft-lost-tail.md): such votes
+    /// win an election only together with every other voter's.
+    pub fn record_weak_vote(&mut self, id: u64) {
+        if !self.weak_votes.contains(&id) {
+            self.weak_votes.push(id);
+        }
+    }
+
+    /// The election was won only through weak votes: by every voter.
+    pub fn won_by_weak_votes(&self) -> bool {
+        !self.weak_votes.is_empty() && self.strong_vote_result() != VoteResult::Won
+    }
+
+    /// The vote result without weak votes.
+    fn strong_vote_result(&self) -> VoteResult {
+        let weak = &self.weak_votes;
+        self.conf.voters.vote_result(|id| match self.votes.get(&id) {
+            Some(true) if weak.contains(&id) => None,
+            v => v.cloned(),
+        })
     }
 
     /// Records that the node with the given id voted for this Raft
@@ -316,7 +344,18 @@
                 rejected += 1;
             }
         }
-        let result = self.vote_result(&self.votes);
+        let mut result = self.vote_result(&self.votes);
+        if result == VoteResult::Won && !self.weak_votes.is_empty() {
+            // A member that lost its tail may lack writes it acknowledged:
+            // it counts only if a quorum of the others won anyway, or if
+            // every voter granted (then the winner's log is at least as
+            // long as each of theirs, so it holds every surviving write).
+            let strong = self.strong_vote_result();
+            let all = self.conf.voters.ids().iter().all(|id| self.votes.get(&id) == Some(&true));
+            if strong != VoteResult::Won && !all {
+                result = VoteResult::Pending;
+            }
+        }
         (granted, rejected, result)
     }
 
```

## Diff of rule 8 (on top of the above and vendor/raft-lost-tail-longer-log.md)

```diff
diff --git a/src/raft.rs b/src/raft.rs
index e63ba81..347bba4 100644
--- a/src/raft.rs
+++ b/src/raft.rs
@@ -250,6 +250,14 @@ pub struct RaftCore<T: Storage> {
     /// of which may have lost acknowledged writes): the node counts them.
     pub lost_tail_weak_wins: u64,
 
+    /// Members the newest configuration change removed from the voters,
+    /// while the node still counts them (patch: vendor/raft-lost-tail.md,
+    /// rule 8). One of them may hold an entry the old quorum committed
+    /// with its help, and may not have applied its removal: an election
+    /// won only through weak votes needs their votes too, and a candidate
+    /// asks them.
+    pub lost_tail_removed: Vec<u64>,
+
     /// Only one conf change may be pending (in the log, but not yet
     /// applied) at a time. This is enforced via `pending_conf_index`, which
     /// is set to a value >= the log index of the latest pending
@@ -409,6 +417,7 @@ impl<T: Storage> Raft<T> {
                 lost_tail_peer_seen: false,
                 lost_tail_longer: (0, 0),
                 lost_tail_weak_wins: 0,
+                lost_tail_removed: Vec::new(),
                 term: Default::default(),
                 election_elapsed: Default::default(),
                 pending_conf_index: Default::default(),
@@ -2328,7 +2337,14 @@ impl<T: Storage> Raft<T> {
 
     fn poll(&mut self, from: u64, t: MessageType, vote: bool) -> VoteResult {
         self.prs.record_vote(from, vote);
-        let (gr, rj, res) = self.prs.tally_votes();
+        let (gr, rj, mut res) = self.prs.tally_votes();
+        if res == VoteResult::Won && self.prs.won_by_weak_votes() && !self.removed_members_granted() {
+            // Every voter granted, but a member the newest change removed
+            // may hold an entry none of them does (patch:
+            // vendor/raft-lost-tail.md, rule 8).
+            res = VoteResult::Pending;
+            self.ask_removed_members();
+        }
         // Unlike etcd, we log when necessary.
         if from != self.id {
             info!(
@@ -2706,6 +2722,35 @@ impl<T: Storage> Raft<T> {
         self.weak_votes() || (self.lost_tail && (term, index) < self.lost_tail_longer)
     }
 
+    /// Every member in `lost_tail_removed` granted its vote.
+    fn removed_members_granted(&self) -> bool {
+        self.lost_tail_removed.iter().all(|id| self.prs.votes().get(id) == Some(&true))
+    }
+
+    /// Send this campaign's (pre-)vote request to the members in
+    /// `lost_tail_removed` that have not answered it: only an election
+    /// won through weak votes needs them, so only such a one asks.
+    fn ask_removed_members(&mut self) {
+        let (vote_msg, term) = if self.state == StateRole::PreCandidate {
+            (MessageType::MsgRequestPreVote, self.term + 1)
+        } else {
+            (MessageType::MsgRequestVote, self.term)
+        };
+        let (commit, commit_term) = self.raft_log.commit_info();
+        for id in self.lost_tail_removed.clone() {
+            if id == self.id || self.prs.votes().contains_key(&id) {
+                continue;
+            }
+            let mut m = new_message(id, vote_msg, None);
+            m.term = term;
+            m.index = self.raft_log.last_index();
+            m.log_term = self.raft_log.last_term();
+            m.commit = commit;
+            m.commit_term = commit_term;
+            self.r.send(m, &mut self.msgs);
+        }
+    }
+
     /// Clear `lost_tail` once this member's commit reached the leader's
     /// (`leader_commit`), through entries an append of this term verified,
     /// at an entry of the leader's term: every entry committed before, the
diff --git a/src/raw_node.rs b/src/raw_node.rs
index 34115dc..48cac4e 100644
--- a/src/raw_node.rs
+++ b/src/raw_node.rs
@@ -407,6 +407,13 @@ impl<T: Storage> RawNode<T> {
         if self.raft.prs().get(m.from).is_some() || !is_response_msg(m.get_msg_type()) {
             return self.raft.step(m);
         }
+        let vote = matches!(m.get_msg_type(), MessageType::MsgRequestVoteResponse | MessageType::MsgRequestPreVoteResponse);
+        if vote && self.raft.lost_tail_removed.contains(&m.from) {
+            // An answer of a member the newest change removed, which an
+            // election won through weak votes asked (patch:
+            // vendor/raft-lost-tail.md, rule 8).
+            return self.raft.step(m);
+        }
         Err(Error::StepPeerNotFound)
     }
 
```

## Diff of rule 4's commit (on top of the above)

```diff
--- a/src/raft.rs
+++ b/src/raft.rs
@@ -228,6 +228,11 @@
     /// verified (0 = none yet).
     pub lost_tail_verified: u64,
 
+    /// With `lost_tail`: the leader's commit index, as the appends of the
+    /// current term named it (the highest). A heartbeat does not name it:
+    /// its commit is at most what the leader knows this member holds.
+    pub lost_tail_commit: u64,
+
     /// With `lost_tail`: its votes count in full again (the node gave up
     /// waiting to catch up); the rest of `lost_tail` still holds.
     pub lost_tail_may_vote: bool,
@@ -413,6 +418,7 @@
                 timeout_now_sent: false,
                 lost_tail: false,
                 lost_tail_verified: 0,
+                lost_tail_commit: 0,
                 lost_tail_may_vote: false,
                 lost_tail_peer_seen: false,
                 lost_tail_longer: (0, 0),
@@ -1065,6 +1071,7 @@
         self.abort_leader_transfer();
         self.timeout_now_sent = false;
         self.lost_tail_verified = 0;
+        self.lost_tail_commit = 0;
 
         self.prs.reset_votes();
 
@@ -2377,6 +2384,7 @@
                     // acknowledged write that survived.
                     self.lost_tail = false;
                     self.lost_tail_verified = 0;
+                    self.lost_tail_commit = 0;
                     self.lost_tail_may_vote = false;
                     self.lost_tail_peer_seen = false;
                     self.become_leader();
@@ -2645,7 +2653,8 @@
             to_send.set_index(last_idx);
             if self.lost_tail {
                 self.lost_tail_verified = cmp::max(self.lost_tail_verified, last_idx);
-                self.maybe_clear_lost_tail(m.commit);
+                self.lost_tail_commit = cmp::max(self.lost_tail_commit, m.commit);
+                self.maybe_clear_lost_tail();
             }
         } else {
             debug!(
@@ -2705,8 +2714,10 @@
                 reject.commit = self.raft_log.committed;
                 reject.context = LOST_TAIL_CONTEXT.to_vec().into();
                 self.r.send(reject, &mut self.msgs);
+            } else {
+                // Only heartbeats tell an idle group of the last commit.
+                self.maybe_clear_lost_tail();
             }
-            self.maybe_clear_lost_tail(m.commit);
         } else {
             self.raft_log.commit_to(m.commit);
         }
@@ -2764,11 +2775,12 @@
     }
 
     /// Clear `lost_tail` once this member's commit reached the leader's
-    /// (`leader_commit`), through entries an append of this term verified,
+    /// (`lost_tail_commit`), through entries an append of this term verified,
     /// at an entry of the leader's term: every entry committed before, the
     /// acknowledged ones it lost included, is then in its log again
     /// (patch: vendor/raft-lost-tail.md).
-    fn maybe_clear_lost_tail(&mut self, leader_commit: u64) {
+    fn maybe_clear_lost_tail(&mut self) {
+        let leader_commit = self.lost_tail_commit;
         let committed = self.raft_log.committed;
         // Verified by an append of this term, not merely recovered: the
         // recovered commit may sit at a stale tail the leader replaced.
@@ -2784,6 +2796,7 @@
             );
             self.lost_tail = false;
             self.lost_tail_verified = 0;
+            self.lost_tail_commit = 0;
             self.lost_tail_may_vote = false;
             self.lost_tail_peer_seen = false;
         }
```

Rule 10:

```diff
--- a/vendor/raft/src/raft.rs
+++ b/vendor/raft/src/raft.rs
@@ -2652,6 +2652,19 @@ impl<T: Storage> Raft<T> {
             to_send.index = cmp::min(self.raft_log.committed, m.index + m.entries.len() as u64);
             to_send.commit = self.raft_log.committed;
             self.r.send(to_send, &mut self.msgs);
+            if self.lost_tail {
+                // An idle leader sends no other append to a member that came
+                // back with its commit (patch: vendor/raft-lost-tail.md,
+                // rule 10).
+                let held = m.entries.iter().rev();
+                let held = held.map(|e| (e.index, e.term)).chain([(m.index, m.log_term)]);
+                let mut held = held.filter(|(i, t)| self.raft_log.match_term(*i, *t));
+                if let Some((verified, _)) = held.next() {
+                    self.lost_tail_verified = cmp::max(self.lost_tail_verified, verified);
+                    self.lost_tail_commit = cmp::max(self.lost_tail_commit, m.commit);
+                    self.maybe_clear_lost_tail();
+                }
+            }
             return;
         }
 
```
