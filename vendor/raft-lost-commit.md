# Patch: a member lowers a commit the leader lacks, in raft 0.7.0

Why (sim seed 723, periodic sync): entry 105 of a group committed on its
three members in term 2. Two of them lost it in one power loss and, once
the lost-tail guard gave up (`vendor/raft-lost-tail.md` rule 5, an
allowed loss), elected a leader of term 3 without the third member, which
wrote its own entry 105. The third member came back still holding entry
105 of term 2 as committed. raft answers an append below the commit as
matched at the commit (`handle_append_entries`), so the leader took the
member to hold its entry 105, every append above it was refused, and the
group (voters: the leader and that member) never committed again.

raft cannot replace committed entries: a conflict at or below the commit
is fatal in `RaftLog::maybe_append`. So:

1. `Raft::lower_commit(index)` lowers the commit and the applied index to
   `index` (nothing at or above the commit).
2. `RawNode::lower_commit(index)` does that and lowers the index up to
   which committed entries were handed out (`commit_since_index`), so the
   leader's entries above `index` are handed out as committed once they
   commit.
3. `Raft::lower_conf(cs)` goes back to the configuration `cs`, the one in
   effect at that index: a configuration change can be among the lost
   entries (sim seed 83704342: the member that had applied one
   stopped its process on the leader's append, after every restart).
4. A member answers an append that starts below its commit, and a
   snapshot below it, with what that message showed to be the same on both
   sides, not with its commit: the leader may lack what lies between. Told
   of the commit, a leader whose own log ended below it believed the member
   to hold entries it does not have itself, sent an append from beyond its
   end, and the member panicked (or, once the leader's log had grown past
   it, counted for entries it did not hold).

The node (`crates/node/src/group.rs`, `lost_commit_at` and
`Group::lower_lost_commit`) calls it before stepping an append or a
snapshot of the current or a newer term that holds another term at or below
this member's commit, at an index it still holds: below the first such
index. raft then replaces the stale entries like any uncommitted tail. It also
ends a follower copy that applied the entries, lowers its durable index,
and lowers the plinth log's commit, applied floor and configuration
history first (`RaftLog::lower_floors`, one record written before the
replacing entries).

Tests: `lowering_the_commit_hands_the_entries_above_it_again` and
`a_member_holding_a_committed_entry_the_leader_lost_takes_the_leaders_log`
in `crates/node/src/lost_tail_tests.rs`;
`a_member_back_with_a_lost_membership_change_goes_back_before_it` in
`crates/sim/src/world/lost_window_tests.rs`; seed 723 in
`a_lost_window_leaves_nothing_but_its_own_writes_lost`.

Applied on top of `vendor/raft-lost-tail.md` (and the patches it is
applied on). Nothing else changes.

## Diff (from the vendor tree, `patch -p1` in vendor/raft)

```diff
--- a/src/raft.rs
+++ b/src/raft.rs
@@ -2560,6 +2560,30 @@
         Ok(())
     }
 
+    /// Lower this member's commit and applied index to `index` (no-op at
+    /// or above the commit). Only for a member whose committed entries
+    /// above `index` the current leader does not hold: a lost write the
+    /// node allowed (patch: vendor/raft-lost-commit.md). The leader's
+    /// entries then replace them like any uncommitted tail.
+    pub fn lower_commit(&mut self, index: u64) {
+        if index < self.raft_log.committed {
+            self.raft_log.committed = index;
+            self.raft_log.applied = cmp::min(self.raft_log.applied, index);
+        }
+    }
+
+    /// Go back to the configuration `cs`, the one in effect at the index
+    /// `lower_commit` lowered to: the changes above it are lost with their
+    /// entries (patch: vendor/raft-lost-commit.md). Only for a member that
+    /// steps an append of another leader next.
+    pub fn lower_conf(&mut self, cs: &ConfState) -> Result<()> {
+        let last_index = self.raft_log.last_index();
+        self.prs.clear();
+        confchange::restore(&mut self.prs, last_index, cs)?;
+        self.promotable = self.prs.conf().voters.contains(self.id);
+        Ok(())
+    }
+
     /// Request a snapshot from a leader.
     pub fn request_snapshot(&mut self) -> Result<()> {
         if self.state == StateRole::Leader {
@@ -2648,7 +2648,8 @@
             let mut to_send = Message::default();
             to_send.set_msg_type(MessageType::MsgAppendResponse);
             to_send.to = m.from;
-            to_send.index = self.raft_log.committed;
+            // Only what this append shows (patch: vendor/raft-lost-commit.md).
+            to_send.index = cmp::min(self.raft_log.committed, m.index + m.entries.len() as u64);
             to_send.commit = self.raft_log.committed;
             self.r.send(to_send, &mut self.msgs);
             return;
@@ -2842,7 +2846,8 @@
             let mut to_send = Message::default();
             to_send.set_msg_type(MessageType::MsgAppendResponse);
             to_send.to = m.from;
-            to_send.index = self.raft_log.committed;
+            // Only what this snapshot shows (patch: vendor/raft-lost-commit.md).
+            to_send.index = cmp::min(self.raft_log.committed, sindex);
             self.r.send(to_send, &mut self.msgs);
         }
     }
--- a/src/raw_node.rs
+++ b/src/raw_node.rs
@@ -20,7 +20,7 @@
 //! nodes but not the raft consensus itself. Generally, you'll interact with the
 //! RawNode first and use it to access the inner workings of the consensus protocol.
 
-use std::{collections::VecDeque, mem};
+use std::{cmp, collections::VecDeque, mem};
 
 use protobuf::Message as PbMessage;
 use raft_proto::ConfChangeI;
@@ -749,6 +749,13 @@
         let _ = self.raft.step(m);
     }
 
+    /// `Raft::lower_commit`, and hand the entries committed above `index`
+    /// again (patch: vendor/raft-lost-commit.md).
+    pub fn lower_commit(&mut self, index: u64) {
+        self.raft.lower_commit(index);
+        self.commit_since_index = cmp::min(self.commit_since_index, index);
+    }
+
     /// Request a snapshot from a leader.
     /// The snapshot's index must be greater or equal to the request_index (last_index) or
     /// the leader's term must be greater than the request term (last_index's term).
```
