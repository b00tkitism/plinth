<p align="center">
  <img width="256" height="256" alt="image" src="https://github.com/user-attachments/assets/52269bd2-e8de-48d9-9107-87484d116a58" />
</p>

---

plinth is a Rust core for building replicated storage engines. You write the
part that knows your data: what a key holds, which commands change it, how it
is laid out on disk. plinth runs everything underneath that: the event loop,
replication, the log, snapshots, moving data between machines, and getting
messages from one shard to another without losing or duplicating them.

It grew out of a production storage engine serving millions of keys, which
still runs on plinth and is the main thing it is tested against. The core
itself knows nothing about the data an engine stores.

plinth is not a general database. There is no query language, no secondary
index across keys and no transaction that spans keys. Every operation touches
one key, and the engine decides what that operation does. That restriction is
the reason it can be fast.

## Features

- One single-threaded loop per CPU core, built on io_uring for network and disk.
  Nothing is shared between cores, so there are no locks on the request path.
- Data is split into 16,384 virtual shards. Each shard belongs to a raft group of
  three replicas, and a write is committed when two of them have it. Groups of
  one replica are a config setting, for data that can be rebuilt.
- Two durability modes, chosen per engine: sync to disk before every
  acknowledgement, or acknowledge from RAM on two replicas and sync every 10 ms.
- Snapshots are written as a base plus deltas and uploaded to S3 compatible
  storage. New or rebuilt replicas restore from them.
- Live shard moves between groups, coordinated through etcd, with one etcd key
  per shard.
- An outbox for items sent between groups: each stream is ordered, deduplicated
  and acknowledged, and survives crashes, failover and moves.
- A warm tier on local disk and a cold tier of sealed page files on S3, with garbage collection of files nothing refers to any more. The page
  layout, and any compression, belongs to the engine.
- An applied-change feed: engines may add records to what they write at each
  slice, and readers follow every group from its first change, from local disk
  or S3, resuming from positions they keep themselves. Writes that a power loss
  takes back are reported to the reader, never served as if they stood. An
  optional feed relay (`plinth-feedrelay`), one per datacenter, reads each
  leader once and serves every reader, from S3 where it can.
- An optional RAM cache for engines whose keys do not all fit in memory: clean
  units leave RAM under a budget and are read back from the snapshot files.
- Admission control that refuses work early when a node is overloaded instead
  of letting queues grow.
- Failures it handles alone: an engine that answers nothing for 10 minutes is
  replaced in its groups, a full disk stops writes before it breaks the log, a
  damaged file is recognized by its checksum and fetched again from another
  copy, and a server whose clock is wrong does not date what it writes with it.
- A group that lost two of its three replicas for good goes on from the last
  one when an operator says so (a rescue): with all that copy had, its log
  included, and a report of the last entry it knew.
- A deterministic simulator that runs whole clusters in one process, with fake
  disks that can lose power, crash points at every durable step, network faults
  and shard moves. Any failing run can be replayed from its seed.
- Fuzz targets for every decoder that reads bytes from disk or the network.

## Architecture

A deployment is a set of machines, each running one engine process per core.
Every process owns a slice of the raft groups. For each group it holds, it is
either the leader, which takes writes and serves reads, or one of two
followers, which keep a copy of the log.

```
 client ──► leader (engine process, one core)
              │  admission
              │  engine.prepare(request)  -> command
              │  batch commands, append to raft log
              ├──────► follower  (log append)
              └──────► follower  (log append)
              │  commit at 2 of 3
              │  engine.apply(command)    -> state change, replies, outbox items
              ▼
            reply
```

The code is split into crates along the same lines.

| Crate | What it does |
|---|---|
| `plinth-core` | Shared types: keys, shards, groups, log times, the `Engine` and `EngineFiles` traits |
| `plinth-wire` | Framing and codecs for client and peer traffic |
| `plinth-runtime` | The io_uring loop, timers, the periodic sync thread, stats |
| `plinth-log` | The raft log: segment files, the in-memory tail, recovery |
| `plinth-state` | The shell around an engine's state: the key map, snapshots, streams, moves, inbound delivery bookkeeping |
| `plinth-node` | Raft groups, leaders, the outbox, the read cache budget, admission |
| `plinth-helper` | A separate process, one per engine process, that does all etcd and S3 work: maps, moves, snapshot and page uploads, fetches, merges, GC |
| `plinth-directory` | What clients and the helper share about a cluster: the etcd key formats, the view of the vshard map and members, the directory of key homes |
| `plinth-feedrelay` | The feed relay: one process per datacenter that serves every feed reader |
| `plinth-sim` | The deterministic simulator and its harness |
| `simrun` | The `plinth-sim` command: seed sweeps of the simulator over the kv engine |
| `kvtest` | A small key-value engine: the worked example, and the engine the core tests run on |

An engine is a type that implements the `Engine` trait and a few related ones.
They are generic, not trait objects, so the compiler produces one copy of the
core specialised for your engine. There is no dynamic dispatch on the request
path and the hooks are expected not to allocate.

By default the core keeps every key's state in RAM. Whatever the engine keeps
inside its per-key unit stays there, unless the engine turns on the RAM cache
(`Unit::EVICT`): then units already in a snapshot file may leave RAM under a
budget (`units_ram_mib`) and are read back when a step needs them. Whatever it writes out through warm slices and cold
pages leaves RAM and is read back on demand. A typical engine keeps small headers and
indexes in RAM and pushes large values out to disk. An engine whose keys are all small can keep everything in memory and use
only the log and snapshots.

## Quick start

You need a recent Linux kernel with io_uring enabled, a recent stable Rust
toolchain, and for a local cluster, etcd and an S3 compatible store
(SeaweedFS works).

```sh
git clone https://github.com/b00tkitism/plinth
cd plinth
cargo build --release
cargo test --workspace --release
```

The simulator is a good first thing to run. It needs nothing installed:

```sh
cargo test --release -p plinth-sim
./target/release/plinth-sim --seed 1 --count 100
```

The simulator tests run many seeds with faults. The `plinth-sim` command
runs a sweep of whole-cluster seeds over the kv test engine, with faults,
vshard moves and member changes, and prints one line per seed: `seed N: ok`
with the seed's sync mode, operation and key counts, or `seed N: FAILED`
with the violations, the run's settings and its last notes. Any failing seed
makes the exit status non-zero. Runs are deterministic, so the same seed
always replays the exact same run: replay a failing seed with
`--seed N --count 1 --trace` and the same other flags to print every note of
that run. `plinth-sim --help` lists the knobs (sync mode, moves, member
changes, nodes, groups and more).

### Release builds

plinth is a library, so the release settings are those of the workspace that
builds your engine binary. Use `opt-level = 3`, `lto = "thin"`,
`codegen-units = 1` and `panic = "abort"` (as in this `Cargo.toml`), and
profile-guided optimisation (PGO) on top: the engine is one thread that runs
the same few paths over and over, and PGO is the build option that saves the
most CPU there.

1. `rustup component add llvm-tools` (for `llvm-profdata`).
2. Build with `RUSTFLAGS=-Cprofile-generate` and `--target <host triple>`
   (so the flag does not reach build scripts), and run your own load on it:
   full load and part load, with snapshots, a restart and follower reads. A
   process writes its counters when it exits normally, so end it with a signal
   that leads to `exit`, not with `kill -9`.
3. `llvm-profdata merge -o engine.profdata *.profraw`
4. Build again with `RUSTFLAGS=-Cprofile-use=/abs/path/engine.profdata`, the
   same `--target`, toolchain, directory and release settings.

A profile changes only inlining and code layout, never what the code does. A
stale one costs speed, not correctness. Keep the profile you built a release
with: builds with it are repeatable, a new training run gives other bytes.

### Settings of a deployment

Each engine process has a config file, and so has the helper beside it. The
fields without a default (`EngineConfig` in `crates/core/src/config.rs`,
`HelperConfig` in `crates/helper/src/config.rs`) are addresses, the data
directory, the memory budget, etcd and the S3 store. The defaults of the others
are for three servers or more on hosts with disks that keep what was synced.
Look at these before the first start:

- `voters` (engine, default 3): set 1 on every engine while there are fewer than
  three servers. The helpers and the planner learn it from the engines. With
  three servers set 3 everywhere, and restart one engine after the other.
- `sync_on_commit` (engine, default `true`): every write is on the disks of a
  majority before it is answered. For what `false` may lose see
  [docs/DESIGN.md](docs/DESIGN.md).
- `[planner] enabled` (helper, default `true`): leave it. Every helper of a DC
  may run the planner, and one at a time does. It alone replaces a lost server,
  restores the groups it had, empties an engine, places read replicas and
  carries out a rescue. Where no planner is at work a drain or a rescue is
  refused at once.
- `[planner] restore_after_ms` (helper, default 10 minutes, for engines with
  `voters = 1`): a server that is away for longer counts as lost. If there is
  another one its groups go on there from their newest snapshots in S3, without
  the writes since. If a server is to be off for longer and come back, set 0 in
  its helper and restart the helper first.
- `[planner] replace_after_ms` (helper, default 10 minutes, for three voters): a
  server that is away for longer loses its copies to others. No write is lost.
  So does one that the other servers do not reach for as long, or whose engine
  ends again and again.
- `[planner] max_group_state_mib` (helper, default 512): a bigger group gives
  shards to others, or to new groups. 0 switches that off.
- `[backup_s3]` (helper, default none): without it the S3 store of the DC has the
  only copy of old snapshots, and of values that left the local disks. Its
  objects must survive the loss of a disk by the store's own means, or name the
  store of another DC here. Added later, it gets only what is still on the local
  disks: copy the home bucket into it first, the objects' metadata too. So also
  before `[home_s3]` names another bucket.
- `admin_addr` (helper): where this helper both listens for the planner and
  admin tools and registers itself in etcd for the other helpers to reach it —
  so a local interface address reachable by the other servers, not `0.0.0.0`,
  not a non-local NAT address, and with more than one server not `127.0.0.1`.
- `engine_client_addr` and `engine_peer_addr` (helper): where clients and other
  servers reach this engine, registered in etcd (not where the engine listens,
  which is set in the engine's config). With more than one server neither is
  `127.0.0.1`.
- The same on every helper of a DC: `[home_s3]`, `[backup_s3]`, `[planner]`
  (the helper that holds the lock plans for all), `[discovery] claim` and
  `feed_relay`.
- The same on both sides: `node`, `dc` and `data_dir`; `read_only` of the engine
  and `engine_read_only` of its helper; `warm_window_ms` in the engine's `[tune]`
  and in the helper's file, if you change it.

Nothing between the processes is encrypted or asks who connects: keep the client,
peer and admin ports, and etcd, on a network where only your own servers are.

### Host setup

- Log and data disks: xfs. io_uring writes buffered data on it inline; on a
  filesystem without async buffered writes each write goes through an io-wq
  worker thread on the engine's core.
- Keep room on the data disks. Below 10 % free (`disk_low_pct` in the helper's
  config; at most 100 and 50 GiB for the two marks) the helper logs an alarm and
  nothing new is placed on the engine; below 5 % (`disk_stop_pct`) the engine gives its leaderships away, and a
  group takes no new writes once most of its voters are that full. It heals
  by itself when there is space again.
- A node id belongs to one disk. An engine whose data directory was lost or
  replaced must start under a node id never used before; the planner replaces
  the old node in its groups after 10 minutes (`replace_after_ms` in the
  helper's config). The others still count a member by what it promised
  before, so an empty one under its old id could help elect a leader that
  lacks committed writes. The helper writes a random `disk-id` into the data
  directory at its first start, once the engine runs on it, keeps it in etcd
  under `disks/<node>`, and does not start on another disk.
- With one voter per group, an engine needs its helper, and that needs etcd:
  after 7.5 minutes without etcd, or 5 without the helper, it stops serving
  until they are back, because the planner gives its groups to another engine
  after 10 (`restore_after_ms` in the helper's config). An engine that is the
  only one of its datacenter serves on. See "Self-fence" in
  [docs/DESIGN.md](docs/DESIGN.md).
- Back etcd up. It says which groups there are and which has which vshard. If its
  data is lost, put the newest copy back and see "An older etcd" in
  [docs/DESIGN.md](docs/DESIGN.md). A cluster on an empty etcd starts with empty
  disks and an empty bucket.
- To move etcd to other machines, add its new members and remove the old ones.
  Never start helpers on a copy while others still use the old etcd: each side
  misses the other's helpers and gives their one-voter groups to its own
  engines, while the old ones still serve them.
- Start etcd with `--auto-compaction-mode=periodic --auto-compaction-retention=1h`.
  By default it keeps every old value for ever, and stops taking writes once
  they fill its quota (2 GiB).
- Connection tracking: engines talk over many short TCP sends, and netfilter's
  connection tracking costs a few percent of engine CPU wherever the
  `nf_conntrack` module is loaded (about 3 % on loopback in our benchmark).
  Skip it for the engines' client and peer ports in the raw table, for
  example for a peer port range 7000-7999:

  ```sh
  iptables -t raw -A PREROUTING -p tcp --dport 7000:7999 -j NOTRACK
  iptables -t raw -A PREROUTING -p tcp --sport 7000:7999 -j NOTRACK
  iptables -t raw -A OUTPUT -p tcp --dport 7000:7999 -j NOTRACK
  iptables -t raw -A OUTPUT -p tcp --sport 7000:7999 -j NOTRACK
  ```

  (the same with `ip6tables` for IPv6; nftables: a `notrack` rule in a
  `raw`-priority chain). Rules that match on connection state then no longer
  see these ports: a firewall that accepts only established connections drops
  the replies and cuts the engines off from each other. Accept the ports by
  number, by source and destination port, before you add these rules.
- Virtual machines that may be paused or live-migrated: set
  `read_lease = false` in the engine's `[tune]`. A leader answers reads from a
  lease timed by the machine's clock; if that clock stands still while the
  others run on, the leader may return old values for up to half an election
  timeout after it wakes. With leases off every read waits for a round to the
  followers. With `voters = 1` set `restore_after_ms = 0` too, in the helper's
  `[planner]`: an engine that is to stop serving before its groups are restored
  elsewhere trusts the same clock. Physical hosts, containers and stopped
  processes are fine.

## Usage

Writing an engine means deciding four things: what a key holds, what a request
turns into, what applying a command does, and what the engine stores outside
RAM, if anything.

Below is the shape of it, shortened. The full traits are in
`crates/core/src/engine.rs` and `crates/state/src/hooks.rs`, and `kvtest` is a
complete engine, tests included, that you can read in one sitting.

```rust
impl Engine for Counters {
    const NAME: &'static str = "counters";

    type Request = CounterRequest; // Get, Add
    type Reply = CounterReply;
    type Cmd = CounterCmd;         // what goes into the raft log
    type Item = CounterItem;       // what one group sends another
    // ...

    fn route(req: &Self::Request) -> Route {
        Route::Key(req.key())      // which key, and so which shard
    }

    fn cost(req: &Self::Request) -> Cost {
        Cost { write: req.is_write() }
    }
}
```

On the leader, `prepare` turns a request into a command, an early reply, or a
list of disk reads to do first. After the command commits on two replicas,
`apply` runs on the leader in log order and records its effects: the reply,
changes for the read cache, and outbox items for other groups. Apply must be
deterministic. It gets the log time from the core and must not read the clock,
use randomness or do I/O. Followers keep only the log; a new leader rebuilds
its state from the latest snapshot plus the log, so apply must give the same
result when it is replayed.

A few rules matter more than the rest. A unit can exist for a key that was
never written (a move or a freeze can create a blank one), so check the version
rather than presence. Delivery bookkeeping (applied marks, blocking behind a
bounce, pruning) is done by the shell; the engine only answers whether it took
an item or bounced it. Snapshot side files are framed and checked by the shell;
the engine only decodes its own records.

Each engine runs as its own process with its own config file, so the warm
window, sync mode, snapshot interval and memory budget can differ per engine.
Each process locks its data folder (`LOCK`, holding its PID) at start, so a
second process given the same folder refuses to start and names the one that
holds it; the lock goes away when the process exits.
Engines never call each other. If one engine needs another's data, the
application above them does the coordination.

## Durability and consistency guarantees

Writes to one key are linearizable. Every key belongs to one shard and every
shard to one raft group, whose leader orders all writes to it. Reads are served
by the leader after its state includes everything acknowledged so far, so a
client never reads older data than it was told was written. Followers keep only
the log, unless a group is told to have them apply it: then they answer reads
too, at an index the leader confirms, with the same guarantee.

There are no transactions across keys. When an operation needs two keys, such
as claiming a unique name, it is done with the outbox: the first key sends a
claim to the second, which accepts or refuses, and the answer comes back. Each
stream is delivered in order and applied once, even across crashes, leader
changes and shard moves, because every item carries its stream and sequence
number and the receiver drops anything it has already applied.

How durable an acknowledged write is depends on the mode.

With `sync_on_commit = true`, a write is acknowledged only after it is in the
raft log on disk on two of three replicas. It survives any failure that leaves
one of those two disks intact. Use this on disks with power-loss protection,
where a sync costs about a millisecond.

With `sync_on_commit = false`, a write is acknowledged once two replicas have it
in memory, and each engine syncs all its files with one `syncfs` call every
10 ms. A crash of the process loses nothing, since the data is in the page
cache. What can be lost is the newest few milliseconds of writes if two of the
three replicas lose power within the same sync window. On a slow disk the
window is about two sync durations rather than 10 ms. To keep that from
becoming silent loss, a replica that restarts after a power cut does not help
elect a leader until a member with the full log tail has caught it up. It does
not wait for that member for ever: if a second replica restarted after a power
cut too, the group goes on without the third after 10 seconds
(`lost_tail_grace_ms`), and if nobody else answers, after 10 minutes
(`lost_tail_alone_ms`). Both are in the engine's `[tune]`; raise the first if
your servers take minutes longer to boot than each other and the newest writes
matter more than the time without a leader. The `tail_unguarded` metric records
that a group went on and the newest writes may be gone. Place the three replicas
of a group on separate power feeds and this case needs a whole-site outage.

With `voters = 1` a group has no replicas. It syncs every write, so a crash or
a power loss loses nothing, and a lost disk loses the writes since the newest
snapshot in S3 (see [docs/DESIGN.md](docs/DESIGN.md#one-voter)). So you may begin
with one server, and have three copies of everything later: add two servers,
set `voters = 3` in the config of every engine, and restart one engine after the
other. The planner makes the copies while the groups serve. There is no way
back to one copy.

Snapshots and cold pages are uploaded to S3 and only referenced once the upload
has finished. Files are deleted only when nothing refers to them.

## Performance

All numbers below are for an engine built on plinth, measured on test machines, which are
virtual machines or desktop hardware with consumer SSDs. Treat them as relative,
not as capacity figures for production hardware.

On one 64-core machine running three simulated servers with 24 engine cores
in total, data on a RAM disk and 3 replicas per group, the engine handled
about 368,000 operations per second with sync on commit and about 379,000
with periodic sync, in a mixed workload of writes (many fanned out to
several keys), edits, deletes, marks and range reads. Write p99 was about
13 ms, read p99 about 10 ms, with no errors (medians of 5 runs).

On a single consumer NVMe drive with 12 engines in the periodic sync mode:

| Raft groups on the disk | Writes per second | Write p99 |
|---|---|---|
| 24 | about 52,600 | 26 ms |
| 96 | about 51,500 | 15 to 20 ms |
| 192 | about 38,600 | 15 ms |

Before engines synced with one `syncfs` call instead of one `fdatasync` per log
file, 192 groups on that disk managed 3,700 writes per second. Many small syncs
on a drive without power-loss protection turn into many cache flushes, and each
one stalls every other write.

Splitting the core away from that engine cost nothing measurable. Over
eight interleaved runs against the build before the split, write and read p99
moved by less than 2% in both durability modes and throughput by less than
0.5%, and the engine binary got about 3% smaller.

Every change that touches a hot path is measured the same way before it is
merged: old and new builds run alternately on the same machine, and the new one
may not be more than 2% slower in throughput or p99.

### Diagnosing write refusals

Check the group statistics for the same interval as the client slowdown.
A high `wait` count means the predicted wait behind outstanding writes
exceeded `admission_budget_ms` (50 ms by default). Compare log sync times
and replica lag across voters. A high `queue` count comes from the
engine-wide write gate. Check whether several groups on that engine
are slowing down together.

When a disk is saturated, test fewer active groups per disk on a separate
cluster with the same replication and sync settings. Compare completed
operations, p99, refusals and requests the client could not issue. Reducing
client concurrency can lower refusals simply by moving the queue upstream.

If you test a longer batch window, vary `batch_close_busy_us` separately
from `batch_close_us`. The first applies when the engine loop is busy.
Both govern batches that open behind an outstanding proposal. Compare
CPU per completed write and tail latency under the same sustained
arrival rate. A closed-loop client slows down during a stall, which can
hide the backlog a fixed-rate workload would build.

## Project status and roadmap

The core is at version 1.11.0. See the [upgrade guide](docs/upgrade-1.11.md)
for direct rolling upgrades from 1.8, 1.9 or 1.10 and the optional disk log
optimization. The default build keeps the existing write path.

Planned, in rough order:

- Raft entries that share their bytes instead of copying them. Today an entry's
  payload is copied several times between the log, the send path and the
  follower, which is a large part of the remaining allocations.

The `Engine` interface was designed against two engines: that one and the
test engine. Expect small additions to it while the next engines are written; each
one goes through the same speed check.
