# Patch: lower `prev_hs.commit` in `RawNode::lower_commit` in raft 0.7.0

Why: `vendor/raft-lost-commit.md` added `RawNode::lower_commit(index)` to
lower `raft_log.committed`, `raft_log.applied`, and `commit_since_index` when a
new leader's replacing append conflicts at or below the follower's commit. It
left `RawNode::prev_hs.commit` unchanged. If a follower had already processed a
higher-term heartbeat so `prev_hs` carried `(new_term, vote=0, commit=C)`, and
the leader's replacing append lowered the commit to `C - 1` and immediately
re-committed at `C` in the same term, `RawNode::ready()` compared
`raft.hard_state() == self.prev_hs`, emitted `rd.hs = None`, and left the
storage hard state commit stuck at `C - 1` below `raft_log.committed` and
`applied`.

Fix: also clamp `self.prev_hs.commit = cmp::min(self.prev_hs.commit, index)` in
`RawNode::lower_commit`.

Test: `lower_commit_lowers_prev_hs_so_recommit_at_same_index_emits_hs` in
`crates/node/src/group.rs`.

Applied on top of `vendor/raft-lost-commit.md`. Nothing else changes.

## Diff (src/raw_node.rs)

```diff
@@ fn lower_commit(&mut self, index: u64) {
     pub fn lower_commit(&mut self, index: u64) {
         self.raft.lower_commit(index);
         self.commit_since_index = cmp::min(self.commit_since_index, index);
+        self.prev_hs.commit = cmp::min(self.prev_hs.commit, index);
     }
```
