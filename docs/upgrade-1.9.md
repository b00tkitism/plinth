# Upgrading from 1.8 to 1.9

The core keeps the 1.8 directory marker, log and snapshot formats.
Leave `PLINTH-FORMAT` in place. No adoption flag is needed. For 1.7
data, complete the [1.8 upgrade](upgrade-1.8.md) first.

1. Check the engine's compatibility rules for mixed deployments. Finish
   moves, verify replica health and test a consistent backup of the data,
   directory service and object storage.
2. Record commit positions and restart one voter and its helper at a time
   using the existing configuration and storage. Keep a quorum available
   in every group. A single voter needs downtime.
3. Before proceeding, check the version in admin status, verify that each
   group has a serving leader and wait for its commit positions to reach the
   recorded values. Check applied positions on serving replicas. Repeat for remaining voters, learners,
   helpers and recovery hosts.
4. Read old data, write and retry a request, and restore a new snapshot
   separately before resuming moves.

For unchanged keys the encoder now writes the payload into the output
chunk directly. Keys modified during a snapshot still preserve the
earlier value. Each key is encoded in one step, so an individual record
can still exceed the target chunk size.
