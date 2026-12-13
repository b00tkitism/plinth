# Patch: a removed leader has no progress of its own in raft 0.7.0

Why (sim seed 5000462): raft keeps a leader that applied its own removal
leading (TODO in `post_conf_change`); the node hands leadership over
(`hand_over_if_removed` in `crates/node/src/group.rs`), which takes a few
ticks. Meanwhile the removal deleted the leader's own `Progress`, but two
leader paths unwrap it:

- `on_persist_entries`: the write of the leader's own entries (appended
  before the removal applied, persisted after it) completes;
- `maybe_commit`: the voters' answers commit an entry.

Both panicked (`Option::unwrap()` on `None`; seen at raft.rs:1069 and in
`maybe_commit`). A node that is not in the configuration does not
count towards a commit, so its own persisted index needs no tracking: the
patch skips the update when the progress is missing. Commits by the voters
proceed as before. Test: `a_removed_leader_survives_its_writes_and_commits`
in `crates/node/src/group.rs`.

Applied on top of `vendor/raft-seeded-rng.md` and
`vendor/raft-timeout-now-flag.md`. Nothing else changes.

## Diff (src/raft.rs)

```diff
@@ pub fn maybe_commit(&mut self) -> bool {
         let mci = self.mut_prs().maximal_committed_index().0;
         if self.r.raft_log.maybe_commit(mci, self.r.term) {
             let (self_id, committed) = (self.id, self.raft_log.committed);
-            self.mut_prs()
-                .get_mut(self_id)
-                .unwrap()
-                .update_committed(committed);
+            // A leader its configuration removed has no progress of its own
+            // (patch: vendor/raft-removed-leader-progress.md).
+            if let Some(pr) = self.mut_prs().get_mut(self_id) {
+                pr.update_committed(committed);
+            }
             return true;
         }
         false
@@ pub fn on_persist_entries(&mut self, index: u64, term: u64) {
                 );
             }
             let self_id = self.id;
-            let pr = self.mut_prs().get_mut(self_id).unwrap();
+            // A leader its configuration removed has no progress of its own:
+            // its log does not count towards a commit (patch:
+            // vendor/raft-removed-leader-progress.md).
+            let Some(pr) = self.mut_prs().get_mut(self_id) else { return };
             if pr.maybe_update(index) && self.maybe_commit() && self.should_bcast_commit() {
                 self.bcast_append();
             }
```
