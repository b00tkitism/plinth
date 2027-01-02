# Upgrading from 1.9 to 1.10

The core keeps the 1.8 directory marker, log and snapshot formats.
Leave `PLINTH-FORMAT` in place. No adoption flag is needed. For 1.7
data, complete the [1.8 upgrade](upgrade-1.8.md) first.

1. Check the engine's compatibility rules for mixed deployments. Finish
   moves, verify replica health and test a consistent backup of the data,
   directory service and object storage.
2. Record commit positions. For a planned restart of a three-voter group,
   transfer leadership to a healthy, caught-up voter on another server
   if the engine being stopped leads the group. Confirm the new leader
   is serving. Repeat for every group the engine leads, then check again
   before stopping it. If a transfer fails or a group loses a healthy
   voter, pause the rollout and restore replica health.
3. Restart one voter and its helper at a time using the existing
   configuration and storage. Keep a quorum available in every group.
   A single voter needs downtime.
4. Before proceeding, check the version in admin status, verify that each
   group has a serving leader and wait for its commit positions to reach the
   recorded values. Check applied positions on serving replicas. Repeat for remaining voters, learners,
   helpers and recovery hosts.
5. Read old data, write and retry a request, and restore a new snapshot
   separately before resuming moves.

The first assignment of empty shards sends up to four independent
activations at once, after all ownership entries exist. On failure,
some activations in that window may already have completed. Repeat the
same assignment to the same group. The existing ownership check
rejects a conflicting assignment. Later moves retain their existing
ordering.
