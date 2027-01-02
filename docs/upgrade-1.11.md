# Upgrading to Plinth 1.11

You can upgrade directly from 1.9 or 1.10. The core keeps the 1.8
directory marker and the existing Raft log and snapshot formats. Leave
`PLINTH-FORMAT` and all data directories in place. There is no conversion
or adoption flag for these upgrades. Check the application engine's
mixed-version rules before enabling any newer client operations.

For older data, follow the [1.8](upgrade-1.8.md) and
[1.9](upgrade-1.9.md) instructions as applicable before this rollout.
If coming from 1.9, review the [1.10 assignment changes](upgrade-1.10.md).
You can skip installing 1.10.

## Rolling upgrade

1. Finish moves. Check replica health, record commit positions per group
   and test a consistent backup of the directories, directory service and
   object store in isolation.
2. Use the normal 1.11 build. For each three-voter group led here, transfer
   leadership to a caught-up voter on a different server. Wait for it to
   serve before stopping the old leader. Recheck every group on the server.
   Stop the rollout if a group loses a healthy voter. A single voter needs
   a maintenance window.
3. Restart one voter and its helper on the same storage and configuration.
   Preserve a quorum for every group. Check the version and wait for the
   restarted voter to reach the saved commit positions. Verify leadership
   and applied positions on serving replicas. Repeat one voter at a time.
4. Update remaining helpers, read replicas, recovery hosts and clients.
   Read old data, perform and retry a write, check feed replay and restore
   a fresh snapshot with its side file in isolation before resuming moves.

For rollback, disable any client operations unsupported by the old engine
and reverse the rollout one voter at a time with the same health checks.
Keep the existing directories. Never restore an old backup over live data.

## Optional disk log growth

The default build keeps ordinary appends. The `log-grow` Cargo feature on
`plinth-runtime` extends a new disk log in chunks of up to 1 MiB within
its reservation. It keeps sync and quorum rules unchanged. A zero tail
can remain on disk. Both versions already recognize that tail on restart.
A reopened segment uses ordinary appends until rollover.

Test this separately after the upgrade. Small synchronized appends on
ext4 can benefit, but heavily concurrent workloads can regress. Compare
completed writes, refusals and tail latency through a snapshot cycle.
To disable it, roll back to the default 1.11 build.
