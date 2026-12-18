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

The node (`crates/node/src/group.rs`, `lost_commit_at` and
`Group::lower_lost_commit`) calls it before stepping an append of the
current or a newer term that holds another term at or below this member's
commit, at an index it still holds: below the first such index. raft then
replaces the stale entries like any uncommitted tail. Only in
periodic-sync mode; with sync on commit, or past an applied configuration
change (which cannot be taken back), the node fails instead. It also ends
a follower copy that applied the entries, lowers its durable index, and
lowers the plinth log's commit and applied floor first
(`RaftLog::lower_floors`, written before the replacing entries).

Tests: `lowering_the_commit_hands_the_entries_above_it_again` and
`a_member_holding_a_committed_entry_the_leader_lost_takes_the_leaders_log`
in `crates/node/src/lost_tail_tests.rs`; seed 723 in msgstore's
`a_lost_window_leaves_nothing_but_its_own_writes_lost`.

Applied on top of `vendor/raft-lost-tail.md` (and the patches it is
applied on). Nothing else changes.

## Diff (from the vendor tree, `patch -p1` in vendor/raft)

```diff
--- a/src/raft.rs
+++ b/src/raft.rs
@@ -2560,6 +2560,18 @@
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
     /// Request a snapshot from a leader.
     pub fn request_snapshot(&mut self) -> Result<()> {
         if self.state == StateRole::Leader {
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
