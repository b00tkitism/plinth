# Upgrading from 1.7 to 1.8

The supported starting point is a healthy 1.7 data directory. Back up
the directory, object storage and directory service together. Verify
that the backup can be restored separately. Finish moves first.

1. Check that the engine implementation reads the previous release's commands,
   snapshots, indexes and side records. A format marker cannot establish this.
2. On the first start of the upgraded engine and helper set
   `PLINTH_UPGRADE_FROM=1.7` for existing, unmarked state. The engine
   publishes `PLINTH-FORMAT` under its lock with an atomic rename and
   directory sync. Remove the environment setting after adoption. An unknown
   or truncated marker stops startup even with the setting.
3. For an online change, deploy readers of both formats to **every**
   voter, learner, helper and recovery host before enabling new writes.
   Keep the engine's original wire and apply rules during this pass.
   Restart one voter at a time and wait for it to catch up before proceeding.
   Keep a quorum available in every group. A lone voter needs downtime.
4. Engines can then opt in to `ShellEngine::VERSIONED_BATCHES`. The
   surrounding log and network versions stay the same. A batch tag of 2
   invokes the old apply rules and 3 invokes the new ones. The decision
   follows the entry on replay and on followers. Follow the engine's
   instructions for switching clients and readers.
5. Check applied positions, read representative data, write and retry a
   request, and restore a new snapshot separately before resuming moves.
   To roll back, restore a consistent backup to separate directories.
   Old binaries predate the guard and must never open adopted directories.

## Operational changes

Source cleanup after a move waits for durable progress from every voter
in the destination configuration, including both halves of a joint
configuration. A missing voter can delay cleanup. Ordinary writes retain
their existing quorum rule.

The helper checks a deterministic subset of local history each hour.
Files are assigned to one of 720 hours and verified one at a time.
The open warm segment is excluded. The scan waits for spare upload
capacity and paces reads to about 4 MiB/s on average. A damaged file
goes through the existing repair path. A missed window waits for the
next cycle. This check covers local files, not object-store-only history.

Per-key eviction remains optional. With eviction off, the 64-bit cache
structure occupies 288 bytes per group and adding 10,000 keys allocates
no cache table entries. The same test estimates 480,000 bytes for the
resident tables in either enabled mode before eviction. Unit data is
accounted separately.
