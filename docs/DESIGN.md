# plinth: design

This document describes the core: what runs underneath an engine, and what it
guarantees. How to write the engine itself is in [ENGINES.md](ENGINES.md).

## Terms

| Term | Meaning |
|---|---|
| key | `Key { kind: u8, id: u64 }`. The core treats `kind` as opaque; the engine validates it. `KeyAt` is a key plus its home DC. |
| unit | The engine's state for one key, stored by the core in the group's units map. |
| vshard | A fixed partition of keys. There are 16,384 of them and the number never changes. |
| group | A raft group of three members on three machines, or of one with `voters = 1`. It owns a set of vshards. |
| leader, follower | The leader takes writes, serves reads and applies the log. The two followers (none with one voter) store the log. |
| item | What one unit sends another through the outbox. |
| stream | The ordered, numbered flow of items from one group to another. |
| helper | A separate process next to each engine process that talks to etcd and S3. |

## Processes and threads

A machine runs one engine process per core, pinned to it. The process runs one
event loop on io_uring that handles everything: accepting connections, network
receive and send, log appends and syncs, file reads and timers. Inside the loop
there are no locks and no shared state. Data is plain owned values, so the
request path never waits on another thread.

A turn of the loop has to stay far shorter than an election timeout, whatever
came at once: the ticks and heartbeats of every group here go out between turns.
So the loop stops working off inputs after 10 ms, unless 1,024 or more are left,
and goes on after the timers, the sends and the completions. And the groups that
restore snapshots or replay their logs, many at once after another machine died,
share 1 MiB per step of the engine and take turns; the rest of a chunk waits in
RAM.

Besides the loop there is one `syncfs` thread in the periodic sync mode
(io_uring has no opcode for it) and the kernel's io-wq workers for file work
io_uring cannot finish inline, capped by `iowq_bounded_workers` (32).

Two engines talk over two TCP connections, each used in one direction. The
kernel would answer every small receive on them with an ACK packet of its own,
so the loop asks it to delay ACKs there.

Most components are sans-IO: the raft log, for example, emits disk operations
as outputs and receives their completions as inputs. The runtime turns those
into io_uring submissions, and the simulator drives the same code with a fake
disk and network. Slow or CPU-heavy work (S3 transfers, snapshot merges, cold
page builds) runs in the helper process, never in the loop.

An engine binary calls the runtime's `main` with its engine type. The runtime
reads the TOML config, takes an exclusive `flock` on `LOCK` in the data folder
(it holds the PID; a second process on the folder refuses to start, naming
it; the kernel drops the lock at exit), pins the thread and runs the node. A fatal error exits
with status 1; a supervisor restarts the process and it recovers from its own
files.

## Keys, vshards and groups

A key's vshard is a splitmix64 finaliser over `(kind, id)`, modulo 16,384. The
function is frozen: every stored key was placed by it. Adding capacity means
creating groups and moving whole vshards to them, so nothing is ever re-split.

**Where a new group's voters go.** On the engines with the fewest voter slots,
each on another server: with too few servers that have room no group is made. A
server is the host of the engines' peer addresses; where the whole DC is on one
host, as in a test, each engine counts as one. Voters never move by themselves, so
even slots come first. Among engines within one slot of the emptiest, placement
prefers those that keep every engine within 4 partners (engines it shares
groups with): a loop turn sends once per engine it has traffic for, so fewer
partners mean fewer sends per write. Clusters placed by an older rule keep
their partners; only new groups follow this one.

**Group ids hold their DC.** A group id is 64 bits: the top 16 are the DC id,
the low 48 the group's number in its DC, from 1 (`GroupId::in_dc`). DC ids
are 1 to 65,535, and each DC has 2^48 - 1 group ids; id 0 is no group and in
no DC's range. Every DC gives out ids from its own range
only (new groups after the highest in its etcd, and restore claims the
same way), so no two DCs ever pick the same id, and nothing is checked
across DCs. Engines, helpers and the admin tool refuse DC id 0 at start;
the planner, the admin tool and restores refuse to give out
an id while this DC's etcd holds a group outside its range, and the helper
never passes such a group to its engine (see [The helper](#the-helper)).
Engines keep groups in maps, so sparse ids cost nothing.

Each group runs raft through `raft-rs` 0.7 (its sans-IO `RawNode`, vendored
with a few patches, one of which is the lost-tail guard below). Pre-vote and
check-quorum are on. The heartbeat is 50 ms and the election timeout 300 ms,
randomised up to twice that. A batch is committed once two of the three
members hold it (with one voter, once its own log write is done: see
[One voter](#one-voter)).

Frames for an engine whose link is down wait for it, up to 8 MiB a class.
Those that only say what holds now do not: heartbeats, their answers, the
order to lead now, and what an engine tells of its disk and clock. So a member
that was away hears one heartbeat when it is back, not each one it missed. For
the first 200 ms those of Raft do wait: a leader whose links break again and
again goes on hearing that it is followed. A
member that lacks entries, and whose end of the log the leader does not know,
is sent them again only once nothing came of them for an election timeout, not
for every heartbeat it answers.

**Followers do not apply**, unless the group asks for it (`SetFollowers`; a
read replica always does). They store log entries and act only on
configuration changes and trim records, reading just the tag byte of other
entries. They hold no unit state in RAM, so a group costs RAM on one member
only. The helper keeps local copies of the group's newest snapshot files and
closed warm segments on each follower's disk, so a takeover reads local files
rather than S3. The snapshots of many groups are looked for at once, and what
takes long, the segments and block files of a new member, by a task of its own:
a follower waits only a minute for a snapshot before it trims without it.

A new leader loads the latest snapshot and replays the log since it, answering
`NotReady` until done; `snapshot_interval_ms` bounds the replay.

**Reads** are served by the leader, once its state includes everything
acknowledged. A leader holds a read lease resting on check-quorum (followers
ignore votes while they hear from a leader), at most half the election
timeout. A read the lease cannot cover confirms leadership with a ReadIndex
round. A follower or read replica that applies answers a read once it applied
the index the leader confirms for it, and otherwise names the leader.

The lease trusts the members' clocks (`CLOCK_MONOTONIC`): they run at one rate
within 0.2 %, and none stops while another runs. A process that is stopped and
goes on is fine; a virtual machine whose own clock stands still while it is
paused or migrated is not, if that takes longer than the follower's promise
outlasts the lease (125 ms at the defaults). `read_lease = false` turns the
lease off for such machines: every read then waits for a round. `heartbeat_ms`
and `election_ms` are the same on every member, also while they are being
changed.

Settings `apply` reads (the outbox caps, for one) come from the group's last
`SetGroupTune` command, never from a node's config, so replicas agree.
The leader proposes that command when its node's config differs. A node whose
config has a zero among them does not start.

## The raft log

Each member keeps one log per group, as segment files
`log/<group>/<first index>.log` of `log_segment_bytes` (256 MiB). A segment is
a sequence of records:

```
[u32 len][u32 crc32c(type + payload)][u8 type][payload]
```

Record types include `ENTRIES` (a later record starting at index i replaces
every earlier entry from i, which is how a divergent tail is cut), `HARD_STATE`
and `BEGIN`, which starts every segment together with the hard state and
configuration history, so removing older segments loses nothing.

Opening a new segment also requests space for the file without changing
its length. Appends can start immediately. Large reservations on tmpfs can
tie up the engine's CPU as the kernel allocates pages. The engine normally
reserves those files one MiB at a time and leaves an 8 ms gap between
pieces under load. It keeps at most 1 GiB of requests in this queue.
Disk files, work beyond the bound and requests with little free space
use one call per file. A failed reservation can leave a prefix reserved.
The engine counts the failure and continues to check every write.

With the optional `plinth-runtime/log-grow` Cargo feature, as appends
enter each MiB of a newly reserved disk log, the runtime
asks the filesystem to extend the file to the end of that chunk, up to
the reservation limit. This avoids changing the file length on every
sync. The request can race with the write because it only adds zeroes
beyond EOF. Recovery finds the last record before the zero tail. The
write and sync still have to complete before the log reports durability.
Reopened segments resume ordinary appends until the next segment.
The default build uses ordinary appends for all segments.

On recovery the last segment may end in a write that a power loss cut short.
Its first bad record lacks at least one disk sector (space never written is
zeros) and no whole record follows it. Nothing in it was acknowledged: the rest
of the segment is zeroed and synced before new appends.

Everything else is damage: a bad record with whole ones behind it, one that
lacks no sector, a missing segment, a part that the disk cannot read. The log is
cut in front of it. What is left is the log as it was at an earlier moment, and
that is the state the lost-tail guard (below) was made for, so the member runs
under it, in both sync modes, until a leader has sent it the rest. A log damaged
from its start begins empty. The newest term and vote found behind the
damage are kept, so the member never votes twice in a term, and the cut is
marked on disk before anything behind it goes. No operator is needed; the
engine logs an `ALARM`, as a disk that did this once may do it again. Two
cases are left to the operator: a segment of which nothing at all can be read
(the disk may only be away) and a group's only copy, which is never cut. Its log
says so at the start of each segment, and notes how far it was synced, to tell
damage from a write cut short. Once the group has more voters the next segment
begins at the next write, and does not say so any more.

A starting engine reads the logs of its groups back 16 at a time, the lowest
group number first. A log takes about 12 MiB of RAM while it is read, so 16 of
them fit any engine where the logs of thousands of groups would not, and a disk
gains nothing from more. As every member goes through the groups in the same
order, a group has its quorum, and serves, long before the last log is read. A
member that waits for its turn answers nobody, like one that is down. What is
read back stays in RAM as a short tail (an eighth of `log_ram_bytes`, and all
that is not applied yet); a leader keeps the whole.

The log of a group that was never trimmed starts at the group's first entry
and holds only the changes of its first configuration. With the append that
starts there the leader sends that configuration too, so a member with an
empty log, a new one or one that lost it, can take the log from its start.

A log entry is one batch of commands. The leader closes a batch after
a window or `batch_close_bytes` (1 MiB), whichever comes first. The window is
`batch_close_us` (500 µs) while the engine's loop has time to spare and
`batch_close_busy_us` (1 ms) while it is busy. A batch that opens while the group is idle, with no batch of the
leader's proposed and not yet applied, closes at once: a lone write at light
load does not wait for company. Under load a batch is always in flight, so new
commands collect behind it and close by time or size as before. The window
sets how many raft rounds a group runs a second, and each round costs every
member a log write and two messages. A quiet loop spends that work to answer
sooner; on a busy one commands wait for the loop anyway, and fewer, fuller
rounds make that wait shorter. The runtime tells the engine which it is
(`Input::Load`), from the share of time the loop worked in the last second:
busy from 50 % on, quiet again below 42 %. The leader's stats line counts how
its batches closed (idle, window, full, other).

**Clocks.** The leader stamps each batch with its time, which is all the time
the state machine knows. A group's time never goes back, so one batch stamped a
year ahead by a wrong clock would stay: every timer due by then fires at once.
An engine therefore does not take the time from its server's clock as it is. Its
time runs on the steady clock, which never jumps, and is set again once a second
from the clocks of the servers of its DC: each engine tells the others what its
server's clock says, once a second and first thing on a new link
(`PeerMsg::Beat`), so whoever is elected knows the clocks of those that voted.
The engines of one server share its clock, so they are one voice: a server is
the host of the peer address the helper names, and an engine does not count
those of its own server.

- Most of them agree, within 5 s: the engine uses its own clock if that is one
  of them, else the middle one's time. It keeps its groups, which have the right
  time, and logs an `ALARM` once a minute until its clock is right.
- No majority, as with two servers left that differ, or one that hears no
  other: the engine's time goes on as it was. One that never had a majority
  yet, as after its start, takes the lower of two: a time that is behind waits
  at the group's newest batch until a third server is heard. Nobody can say
  which of two clocks is right, so the `ALARM` of both servers says only that
  they differ.
- An engine that never heard another server, as with one-voter groups, follows
  its own clock. Its groups have that time, so once they were served for 10 s
  alone it goes on by it, whatever a second server says. One that hears a second
  server earlier, as after a restart, takes the clock that is nearest to the
  newest batch its groups had as they were loaded (`Clock::choose`). What it
  stamped itself since it started does not count, and as long as a group still
  loads it looks again every second: a group that had no write for long says
  little about the clocks. A group rescued from its last copy has one voter too,
  for a while: it has no leader until its engine heard another server, or for
  10 s (`Clock::checked`).

If most clocks of a DC are wrong the same way, the time follows them. Keep the
servers' clocks in sync from more than one source.

The source of a delivery records in its log that the entry arrived. Nobody
waits for that record, so it never starts a round by itself: it goes with the
next command somebody waits for, or alone after 5 ms. The window of a stream
does not wait for it either: it moves when the destination's ack arrives. All
file work of a
log goes through one sequential queue, and records that become ready while a
step runs are written together and share one sync: group commit falls out of
that.

A leader keeps the newest entries in RAM within `log_ram_bytes`, for members
that lag; other members keep an eighth of that (`RaftLog::short_tail`), but
one that applies in spare time as much as a leader. So a member that takes
the lead reads part of what it has to replay from disk, the next chunk while
it applies the one before. A batch that waits, for a unit out of RAM say,
leaves the rest of its chunk in RAM: each chunk is read once.

Raft snapshots between members carry only a marker; the state itself is a set
of files the helpers move through S3. A log prefix is trimmed only below a
snapshot that is verified in S3, with every warm segment up to it verified
too, and only as far as the group's copies in other DCs (learners there) and
change-stream cursors allow. None of them holds it back for ever. A cursor that
does not move for `cursor_cap_ms` (7 days) ends. A copy in another DC is to have
by then what the log held when the wait began: one that takes nothing, or less
than the group writes, is let go, and gets a snapshot if it needs one. For a
group with such a copy the files are to be in another DC's store too, and that
store is let go in the same way. An `ALARM` names what is let go; it counts
again once it has what it lacked. If the disk of one of the voters is `Low`, a
copy and a store have a minute only: the group's writes come first. A new leader
counts from its start.

While the other DC's store is let go, that DC cannot bring back the newest state
alone: the store there lacks the last snapshots, side parts and segments, and the
copy there trims the log before them. They are in the home store and on the
voters' disks. As long as the home DC is there nothing else needs them: a member
whose own store lacks a file gets it from the home store. Once the other store
takes files again it gets the newest ones when they are sent again, and the rest
from the hourly comparison ("Damaged files").

A member that does not lead trims once its own helper has copied that snapshot
and its side part (`ToEngine::FileChanged`): it can then take over from its own
disk while S3 is away, as when one machine that ran both the leader and S3 lost
its power. It waits a minute at most, and not at all on a disk that is `Low`:
then it needs S3 for a takeover until its helper has caught up.

A `Trim` in the log does not prove that its snapshot exists: the log may be a
converted one, or an earlier leader's. So a leader obeys it only if it started
from a snapshot that covers it, its helper copied one, or one of its own is
stored; so does a member while the group has no leader. Until then the log stays,
however long that takes and however full the disk is: it may be all there is of
the state.

A leader that needs S3 to load asks the voters once a fetch fails, or gets no
answer for a minute, whether one of them can load from its own disk
(`PeerMsg::LoadAsk`). One whose snapshot, side part and log fit together says so
and gets the leadership. A local chain that a restore refused as damaged does
not count again, so two members never pass the leadership back and forth. If
nobody can, or the group has one voter, the leader goes on asking S3.

What a load fetched, the whole snapshot and its side part, stays beside the
group's own snapshots, so the next start needs S3 no more. A snapshot whose side
part is not there is never loaded without it: the part is asked for again, and
only the helper knows that it is so old that nothing in it counts.

## Durability modes

`sync_on_commit` is a top-level setting in each engine's config. The members
of a group may differ in it, so it can be changed one server after the other
("Changing the mode", below).

| | `sync_on_commit = true` (default) | `sync_on_commit = false` |
|---|---|---|
| Leader | `fdatasync` once per batch, before it counts as persisted | reports entries persisted once written |
| Followers | sync before they answer the append | the same, without a sync |
| Acknowledged once | on disk on 2 of 3 members | in RAM (page cache) on 2 of 3 members |
| Syncing | per log | one `syncfs` per engine, `periodic_sync_ms` (10 ms) after a log write |

In both modes a term or vote change is synced before raft acts on it, and a
configuration change, with the commit index behind it, as soon as a member
applies it. Raft counts votes by the configuration that a member knows to be
committed. A commit index is else written without a sync, as the leader tells it
again: if the members lost it with their power and the leader did not come back,
one would wait for the vote of a member that had left, and the one in its place
would not know that it has a vote.

**Periodic sync.** The loop asks the sync thread through an eventfd and gets
the answer as an ordinary io_uring completion on a second one, so it never
blocks. One `syncfs` of the data directory's filesystem runs at a time and
makes every log write completed before it durable, however many groups wrote.
An error stops the engine, as a failed `fdatasync` would. Engines sharing a
filesystem flush each other's data too; an idle engine issues no syncs.

A process crash loses nothing in this mode, because the data is in the page
cache. A power loss can. To stop that from turning into silent loss or
diverging replicas, each log records the machine boot it was opened in and
whether it was synced on commit then. A member whose log was last opened in
another boot, and not synced on commit there, may lack entries it
acknowledged, whatever its setting is now, and so, in both sync modes, may one whose log was cut at damage or
whose leader knows of entries past its log's end (a disk that lost synced
writes). Until it has caught up with a leader:

- its votes are weak: a candidate wins only if the other members' votes make a
  quorum on their own, or if every voter granted, together with every member
  the newest configuration change removed while the log keeps the one before
  it (raft counts a member by the configuration it applied, so the old
  quorum may have committed an entry with the help of the member being
  removed, which then still holds it), and every voter that a change in the
  candidate's log adds and that is not applied there yet (the leader may
  have applied that change and committed entries with the help of the voter
  added, which alone holds them once the leader lost them). So that a
  removed member gone for
  good does not hold elections up for `lost_tail_alone_ms`, the leader
  snapshots as soon as it applies such a change (or leads with one not
  yet compacted; an idle group gets an empty batch past the change, as a
  snapshot is taken at the last applied batch), and the trim after the
  upload compacts past it. A member that knows of that trim asks no removed
  member any more, also while it cannot do the trim yet: with the trim's
  entry it holds all that the voters before committed;
- if its log was cut at damage, it does not campaign while the log says that
  it is the only voter, or while the voters etcd names (`ToEngine::Members`)
  include one that the log neither has nor just removed, or are not here yet. What it lost may
  have changed the voters, and every voter it still knows may have forgotten
  as much, or have been removed since: their votes would make it a second
  leader beside the voters there are now, without what those acknowledged. It
  still votes, so one that knows the voters is elected;
- it commits only entries that an append of the current term verified, and
  asks the leader to probe it again from its commit.

A member that a longer log refused also keeps its vote for itself, and for
any log below that one, weak: the longer log must win, not it. A member
the group removed may hold the entries the voters lost (the removal
itself, say); when a voter that is behind it asks for a vote, it campaigns,
hands them on and hands leadership over. It does the same when no leader spoke
to it or answered its question for 20 s ("Members that come, forget and go"):
the voters left may not know that they are voters.

The guard clears once the member's commit reaches the leader's through
verified entries. The log records this boot only behind those entries, so a
crash before they are in it leaves the guard on. If it cannot catch up (no quorum of intact members, and not
every member reachable), its vote counts in full again after
`lost_tail_grace_ms` (10 s) when another member that also lost its tail
answered it, or after `lost_tail_alone_ms` (10 min) when none did. The members
holding what it lost may only be away, so in that case it waits much longer,
and so does a member that knows that it lost writes, whoever answered it; it
defers to a longer log that refused it until `lost_tail_alone_ms` too.
Each such step is logged and counted in `GroupStatus::tail_unguarded`, which is
the operator's alarm.

So a power loss of one member never loses an acknowledged write, and neither
do two at different moments while the third member is reachable. What can be
lost is the last sync window of writes when two members lose power together,
or what only unreachable members held once a guard gave up, and that always
shows in `tail_unguarded`. The log is never corrupt and the group never gets
stuck. Outbox entries go out only once the quorum-durable index (below) reaches
the batch that sequenced them, so no destination applies an entry of a window
its source may lose. An entry is often sequenced in a later batch than the
write that made it (a requeue of held entries); a window that took back only
that batch would leave the write, which the source then numbers again, and its
destination would apply it twice. A delivery so waits for the next syncfs
and the members' reports of it; syncing on commit nothing waits.

A snapshot holds the state up to its index, so in this mode it must not
be durable before the log entries it holds. Its file is not synced on its
own: once written, it waits for a `syncfs` issued after its writes, which
makes the snapshot and every entry it holds durable together, and only
then is renamed into place. Its side part still syncs on its own, as it is
used only with its snapshot file. A snapshot so ends up to one sync period
later, and nothing on the write path changes.

A warm segment's close waits the same way: its last append (with the
trailer) is written only once a `syncfs` issued after the close was
applied has landed, then synced on its own. A segment is so closed, on
disk or in S3, only once its leader holds its entries durably; closed
before, it could outlive them at a power loss, and the history after the
loss would write another segment under its name, refused as stale on the
members (below) and by S3 (uploads are create-only: never verified, no
trim again). The appends after a close wait with it, so feed readers
see the next records up to one sync period later.

**Quorum-durable index.** A leader's own syncfs is not enough: when both
followers lose a window together and their guards give up, the window
lived durably on the leader alone, and the group's history after the
loss writes other entries at its indexes. So after each `syncfs` lands,
each member reports to its groups' leader nodes how far every log that
wrote is durable, with that entry's term (`PeerMsg::Durable`, one frame
per leader node per sync, sent again when the link to the leader
reconnects, as a report lost with its link would otherwise wait for the
group's next write). The leader counts a report only of its own term
(the entry is then its own, and every one before it) and only up to that
member's matched index. With its own durable index it takes the highest
index a majority of the voters holds, of both halves of a joint
configuration. A closing segment append, a snapshot, its side part and
an export wait for it, after their syncfs or their own sync, before they
are written or renamed into place; so nothing above it is uploaded, and
followers' keeper copies, which come only from S3, never are either. Any
pair of voters that can still elect a leader then holds the entries of
every closed object. While every voter syncs on commit (always, with one
voter) all that is committed is on the disks of a quorum, so nothing waits.
Outbox entries wait for it the same way: a frame holds only entries whose
sequencing batch it reached.

A voter that never reports (its syncfs never lands) holds the index back
only with another such voter: with three voters, one silent follower does
not stall anything. Two do, by design: the leader alone would hold what
it closes. Snapshots, uploads and trims then wait (the log grows) until
one reports; no timeout counts a silent voter, which is the lost window
again. Engines of one cluster run one version.

**Changing the mode.** What must wait for the quorum-durable index is decided
by the group's voters, not by the leader's own setting. Every engine says how
it syncs in its `PeerMsg::Beat`, the first message on a new link, so a leader
knows it of each voter before that one acknowledges anything. While all voters
sync on commit nothing waits. A leader with a voter that does not (itself
included) is gated: outbox entries, acknowledgements of streams, answers to
admin steps, closing segments and whole files wait for the index. If a voter's
engine comes back with periodic sync the leader is gated from then on; what it
let go before was on a quorum's disks. It stays gated to the end of its
leadership.

In the index a voter that syncs on commit counts with all it acknowledged.
One that starts again with another setting may have acknowledged more to the
same leader than its disk holds. So each member tells the first leader it
follows after a start how far its log is on disk: its durable index, or, on an
engine that syncs on commit, "all I acknowledged" (index `u64::MAX`), which a
member under the lost-tail guard says only once it has caught up. Until then
the leader counts what the member had reported before. Nothing so waits for a
write that an idle group never gets.

A log's record of how it is synced changes once the log is whole: to "synced on
commit" after recovery synced all of it, and to the other on disk before the
first write that is not synced. So a power loss at any moment of the change is
taken for what it is by the next start (the lost-tail guard, above).

A copy of the state goes by what the leader of its term says in
`PeerMsg::Follow`: an index, or `u64::MAX` for all it commits.

A lost sync window loses whatever its entries did, core commands included,
but never an admin step the helper was told is done: in this mode a leader
answers an applied step (and a member change) only once the quorum-durable
index (above) reached its entry, so a quorum holds it on disk. A step it
answers from the state it has (a repeated import, `Kept`) waits for everything
applied so far. Its own `syncfs` is not enough, as a window both followers lose
takes the step back with the next leader. That is up to one sync period later.
Otherwise a lost step would stay lost after the helper went on with the next one; a home move would end
with the key still frozen at its source, refused as moved forever. A
leadership that ends first answers it as of unknown outcome, and the helper
repeats it (every step is idempotent).
Outbox items they sent may already be applied at their destinations, and
stay applied. The group numbers its next items on those streams again from
where its log ends, under a new stream epoch, so each destination rebases
and applies them once (the outbox, "Epochs").

Use the periodic mode only on log disks without power-loss protection, with a
group's members on separate power feeds.

### One voter

`voters` is a top-level setting in each engine's config, 1 or 3 (the
default). Any other value is refused when the config loads. It is the only such
setting: each engine tells its helper (`FromEngine::Hello`), the helper records
it in etcd (`voters/<node>`), and the planner gives a new group as many voters
as the engines of its DC run with. It is one value per DC. While the engines
differ no group is created, and the planner says so once a minute (`ALARM`).
An engine refuses to create a group of another size, and a member change that
would leave its size (a 3-voter group may pass through 2 or 4 voters, never 1).
A group changes from one voter to three, but never back ("From one voter to
three", below).

With 1, a group is one voter and no learners: no replication, for dev boxes,
small installs and data that can be rebuilt. raft runs unchanged, as a single
voter is its own quorum:

- The voter elects itself at its first election timeout and commits a batch
  once its own log write is synced. A 1-voter engine refuses to start with
  `sync_on_commit = false`: no other voter has the writes that one power
  loss would take. With `voters = 3` a group syncs every write too while it has
  one voter, also on an engine with periodic sync.
- The read lease holds as with three: each renewal round ends at once,
  check-quorum never steps the voter down, and no other member can be
  elected, as there is none.
- The voter cannot be replaced by a member change (it leads and must stay a
  voter), and no other engine joins its group. To take data off an engine, move its vshards to a group on another
  one; moves between 1-voter groups work as with three.
- There are no learners: a learner could hold entries the voter lost to a
  power loss, and raft cannot take back entries a member has committed.
- The planner gives each new group one voter, the engine with the fewest
  voter slots, and moves no copies.
- While its engine is down, the group serves nothing, until it is
  restored on another engine (below).

What can be lost, and to what:

| | one voter (syncing on commit) |
|---|---|
| Process crash | nothing |
| Power loss or machine reboot | nothing, if the machine is back within `restore_after_ms` (10 min); after that it counts as lost |
| Power loss of many machines | nothing, however long it takes: none is restored elsewhere by itself |
| Lost disk or machine | the writes after the newest snapshot in S3 (restored elsewhere, below) |

#### From one voter to three

A deployment may begin with one server and `voters = 1`, and get its replicas
later, with its data and while it serves:

1. Add two servers, with `voters = 3`.
2. Set `voters = 3` on the engines that were there, and restart them one after
   the other.

The rest is the planner's. An engine with `voters = 3` whose log names it as the
only voter starts the group and serves it, with an `ALARM` that there is one
copy only. The planner makes the others one at a time, as after a rescue
([Copies](#copies)). To an engine with `voters = 1` it gives none: that one would
refuse. An engine with `voters = 3` may make copies while others still say 1, and
its groups of one voter need not wait for them.

- *The way back.* A group with more than one voter or a learner stays so. An
  engine set back to 1 with such a group stops, and says that it needs
  `voters = 3`. Before the first copy was begun it may go back.
- *How it syncs.* A group syncs every write while it has one voter, also on an
  engine with `sync_on_commit = false`. The change to two voters is synced
  before anything after it.
- *Never twice.* As long as an engine may fence itself ("Self-fence", below), a
  planner may restore its groups elsewhere. One with `voters = 3` never fences
  itself. So its helper lets it serve a group of one voter only after it removed
  the engine's time from etcd (`fences/<node>`) and recorded `voters/<node>` = 3,
  and then read the restored groups anew: either the restore's fence came first
  and the engine drops the group, or no restore of it begins any more. If etcd is
  away at that moment the engine waits for it, once.
- *A server lost meanwhile.* With one voter left on a gone engine with
  `voters = 3`, nothing restores the group by itself, as that engine may serve
  without its helper; the planner says so once a minute, and an operator asks for
  a rescue on another engine. With two voters the group waits for the lost one,
  or an operator rescues it on the other. With three it goes on.
- *Damage.* What was on the only copy's log alone is not cut after the restart
  with 3 either: the log itself says that it had no other. Once others have it,
  the log is cut and made whole by them like any other.

With only one server added a group gets two voters, and serves only while both
are there: the write is on two disks. The planner says which copies have no
place, also if one of the two servers has more engines. Add the third server soon.

### Restore

A 1-voter group whose engine is gone is restored on another engine as a
new group, from its newest snapshot in S3. The planner's detector finds it
due once its voter's helper has been missing from etcd for `[planner]
restore_after_ms` (10 min, longer than a reboot, since a restore gives up the
writes after the snapshot; 0 turns restores off). The value is that of the
voter's helper, which records it (`fences/<node>`, "Self-fence"), not the
planner's. Without a record the old engine may serve for ever: its groups are
not restored by themselves, and the planner says so once a minute (`ALARM: the
engines [N] have groups of one voter and lost their helpers`). So it is with an
engine that was alone in its DC until it was lost and a new one came. An
operator who knows that it is gone for good says so with its record: he sets
`fences/<N>` to `1` with etcdctl, and its groups are due after
`restore_after_ms`, also one whose next copy was on its way. (No engine has a
time below 20 s, so a lower one shortens no wait: if the engine is back after
all, its next reboot is none of a gone one.) A group that has
given all its vshards away is due too: it may still have to deliver what they
sent, and until it says that it has (`Drained`), their new groups hold back what
they send since. Only one with no vshard and nothing in S3 is left alone.

The wait is one without a break, also where nobody looked. A helper registers
under a new etcd lease each time, and writes which one it is beside its entry in
the same transaction (`leases/<node>`); that record stays when the lease ends.
With another lease than at the last look the voter was back since, and the wait
starts over. While etcd is away, or older than the groups that run ("An older
etcd"), a server that is up cannot say so: the time from the planner's last look
before that to its first one after it does not count. A round that restores many
groups may take long, so each is looked at again when its turn comes.

Servers that are gone together are in their boot after a power cut, or cut
off, with all their data. So while more than max(1, a tenth) of the servers
that hold 1-voter groups are gone at once, no group is due by itself; the
planner says so once a minute (`ALARM: N servers with groups of one voter are
gone at once`), and the groups of a server that comes back go on there. For
the ones that will not come back an operator drains their engines
(`drains/<node>`): their groups are due all the same, once the voter was gone
for `restore_after_ms` (its engine may live, and is fenced only then), and
they no longer count as gone. When few enough are gone again, the wait for
those starts over. A server counts, there or gone, only for a group that owns a
vshard and has something in S3: one that is gone for good may leave others
behind for ever, and does not hold up the restores after the next loss.

`restore_after_ms` = 0 switches off only that search, on the planner that has
it. A restore past its fence (step 3) is finished whatever the value, as nobody
serves the group, and an operator can ask for one: a rescue ([below](#rescue))
of G on any engine but G's own. That is also the way when he does not want to
wait, or when the old engine may serve for ever.

The restore of G runs these steps, each repeatable from its record
`restores/<G>` (the claim, and once done the alarm with a log line and a
count in the planner):

1. **Claim.** Create the record (the new group G2, its engine with the
   fewest voter slots, G's voter) and G2's etcd record with no members, in
   one transaction: the id is G2's alone, at the first one free in this
   DC's range after the highest in its etcd and the last one with an object in
   S3 ("An older etcd"), and nothing else uses G2 yet. Restores of one round
   each count the groups placed before them.
2. **Base.** That engine has to answer now, else another gets the restore: its
   helper makes the base alone, and past the fence it is this engine or none.
   The helper merges G's chain in S3 up to its newest
   snapshot S, stores it under G2 as G2's base at S (`snapfile::regroup`:
   the same records under a header naming G2 and G; it keeps the term of the
   entry at S, as every snapshot's does) and copies G's side part at S under
   G2. All this needs the home store only. The backup store gets both files
   afterwards, tried again until it has them; if the helper ends before, it
   gets G2's next base. The restored base's header names G so G2 accepts that
   side part; G2's own later files name only G2. A base that an attempt
   which stopped left under G2 goes first, but only while the claim waits for
   this engine's: a helper that was held up may come late, with G2 running
   elsewhere. With no snapshot in
   S3 the restore stops here and G is untouched.
3. **Fence.** G's etcd record loses its members and names G2, unless the
   old voter's helper is registered again or was since G was found due (one etcd
   transaction, which compares its lease too), and G2's gets its engine as
   voter. Engines stop routing deliveries to G. If G's
   old voter returns, its helper sends `DropGroup` for G before anything
   else, and an engine serves no request before its helper's first map,
   which the helper sends only once its view is loaded from etcd (the view
   names the helper's own registration) and, to an engine with 1-voter
   groups, once it read the restored groups anew ("Self-fence"). So the
   old member never serves again. Its engine then stops G, writes the
   marker `log/<G>.dropped`
   (G's files stay, for an operator), closes them and goes on, and
   later starts never start G. The helper also passes on no upload of G.
   A voter seen again before the fence ends the restore. When G is due
   again, a claim that stored nothing is renewed (its time and voter, and
   a gone engine replaced); one with a base is replaced by a new claim, so
   the base is G's newest snapshot. The new claim names the old one's G2:
   with its own base it deletes that G2's base and side part from S3 and
   releases its id (removes its member-less record).
   After the fence the new group's engine stays the record's, as two engines
   must never start G2. If it is gone, the restore stops with the alarm
   `restore of group G as group G2 is stuck` each round, and goes on once that
   engine is back. If it does not come back, G2 is a group that lost its voter
   like any other. With one voter per group it is restored in turn, as G3, from
   its base in S3. Else, or to not wait, an operator asks for its rescue on an
   engine M: `etcdctl put /plinth/rescues/<G2> 'node=<M>'`. See step 5.
   Before the fence nothing holds the restore to its engine: one that failed at
   the base is asked last for the next 6 rounds. One that has not answered in
   `step_timeout_ms` has not failed: the base of a large group takes minutes. It
   is asked again at once, five times in a round, and so gets to answer.
4. **Start.** `RestoreGroup { G2, G, S }` on that engine writes a raft
   snapshot marker at S and a commit there, as a learner's log holds
   after the leader sent it a snapshot. The leader then fetches G2's base
   at S. A crash before that write landed leaves an empty log. A 1-voter
   member with an empty log waits for its create or restore step again.
5. **Map.** First G2 freezes each key whose move from G to another DC is
   recorded (`Admin::FreezeStray`): that DC may have it already, and what G2
   took for it would be lost. S may be from before that move, so nothing in it
   refuses this: not a freeze of the key's vshard for a move that was given up
   since, nor entries of the key that wait until its last home is drained. Those
   go once the move is over (G was rid of them before it let the key go), or, if
   it is undone, as they would have. The key's mover ends the move.
   Then each vshard of G goes from `(G, e)` to `(G2, e+1)` by
   compare-and-swap, the commit point a move uses. G2 then serves it from
   `Unfreeze` at e+1, as after an aborted move. A vshard that came to G
   after S is not in the snapshot: it is left unserved and named in the
   alarm. (Its move is over, so a snapshot of G had it once; one whose move
   is still open is left to that move, below.)
   One that left G after S is still in G2: the map names its new
   group at a higher epoch, so G2 gets no request for it, and G2's leader
   freezes it (`MoveCmd::FreezeStray`). Nothing refuses that: whatever a move's
   `Freeze` waits for (a key on its way to another DC, entries held for the
   vshard's last move) was over when G let the vshard go. G2 takes no delivery
   and fires no timer before that applied, nor while the map still names G for
   a vshard it serves: a move out of G may just be committed. What the old copy
   took would be lost with it. It lets it go only when told to: it names
   it to its helper (`GroupStatus::strays`), and the planner has it released
   once the new group has the vshard for good (`Admin::Kept`, "The vshard map
   and live moves"). Until then the planner moves that vshard nowhere: G2 takes
   no import of it, and `Kept` is asked anew after every move, also one that was
   undone.
   If G2 was lost before this step is done and restored in turn, as G3 or
   further, the last group of that chain takes G2's place here, once it runs: its
   own restore is over. It gets each vshard that the map still gives G or a group
   between. The record of G keeps naming G2. If G2 got other voters meanwhile, as
   a rescued group does, the steps go to whichever of them leads.

**Moves cut off.** A move whose source or target was lost ends at the group
restored from it. Only the steps that end a move follow a group that way
(`Admin::for_group`: `Release`, `Unfreeze`, `DropImport`); copying into or out
of a lost group is refused, and the move is undone. A vshard whose move was
committed to a group that was then lost goes to the new one like the rest of
that group's, and a key's home move is finished there. If the import came
after S, the vshard or key goes back to the source, which holds it frozen
until the move ends. G2 may then hold the unit all the same, as it was when G
gave it away long before: what the move brought is told from that by its epoch
(`cluster::came`), and an older copy is never served. G2 is asked before the map
names it, which freezes that copy whatever waits in it. A vshard goes back too of which only the base of a live move
came before S and the delta after it (`VShard::lacks_delta`), unless the
source let it go already: then the base is all there is, and G2 serves it. No
move starts between a lost group and the one restored from it.

The move's own mover settles this, not the restore: the source may be a lost
group too, and two restores that asked each other would wait for ever. While
the mover's record (`moves/`) is there, a restore serves only a vshard that
came whole with that move. The planner takes up the recorded vshard moves of a
group it restored in its next round, whoever began them.

The source lets a unit go only once the loss of one engine cannot take it from
the target. So if G2 has nothing of a unit that its source let go, no group has
it: a majority of a group of several voters was lost, and with it what no
snapshot had. The mover ends the move with an alarm that names what was moved
in S3. Nothing imports it from there by itself.

A restored group may still hold a unit that the old one gave away after S. A
move that brings it back finds that copy in place of an import, whether the
group was restored since the move began or long before: the import is refused
and the move is undone. It ends there (`cluster::drop_import`): the old copy is
none of its business. A vshard's is a stray like any other, which the planner
has released once the vshard's group has it for good. A key's goes at once,
unless the source turns out to have none. The next try then works.

If the source was restored from a copy without the unit, an undone move has
nowhere to go back to, and ends with the same alarm.

A key whose home move was undone is served in its own DC before the mover asks
anything of the target DC, which may be cut off: only the rest waits for that DC
(`HomeMover::undone`), the target's `DropImport` and the end of the records.
Until then the key serves, but cannot move again. If the target DC is gone for
good, an operator deletes the record, `moves/u<key>` in the source DC's etcd.

The step that ended a key's home move may be among the lost writes too, and
then nobody sends it again.

- *G was the source, and the key left.* What still comes for it (a delivery on
  its way since before the move, one a timer sends to its old home) has to
  bounce to its new home, which G2 does not know. So the mover notes it before
  it sends G the `Release`: `left/<key>` in the DC's etcd, with the new home and
  the move's epoch. The base G2 starts from names those keys
  (`snapfile::regroup`), and G2 lets each go before it takes its first delivery,
  unless it is gone from there already or is back at a later epoch. It goes
  whatever S has it in: served, frozen, an import, or in a vshard that is not
  served. The takeover's log entry (`StreamEpoch::Adopt`) names the keys, so a
  replay of it does the same: a group rescued a second time may replay it from
  another base. The note stays until a stored snapshot has the `Release`: the
  planner asks the group that has the key's vshard to let the key go (it did,
  unless a restore gave it an older copy), and deletes the note once the
  leader's log begins after that (`Driver::settle_left`). In a DC whose helpers
  run no planner the first registered helper does this, once a minute.
- *G was the source, and the move may be undone.* G2 keeps a key frozen that G
  had frozen: a write G2 took would be thrown away with its copy if the move is
  committed. S may be from before the freeze: the restore freezes every key
  whose move out of the DC is recorded, before the map names G2. The mover ends the move at G2 as it would have at G. For a move
  that is over, the leader's helper does it: the engine tells it which keys are
  frozen (`GroupStatus::frozen`), and one with neither a record in `moves/` nor
  a note that it left is served again (`Action::FindMove`). The record is there
  from before the freeze until after the last step, and a step that comes late
  is refused by its epoch. Only a group that was restored or rescued can lack
  that step. In any other a missing record is one that etcd lost ("An older
  etcd").
- *G was the target.* An import stays one: the move may still be undone. G2
  asks the key's old group once a second whether it is drained, as every new
  home does. The answer also says whether that group let the key go to G2's DC,
  which it does only after the commit (`PeerMsg::Drained::let_go`); then G2
  serves the key. If S is from before the import, G2 must not serve a new, empty
  key in its place, nor what G had of the key before it left the DC once. So the
  move is recorded in the target DC's etcd too, from before the import until
  the source let the key go, and G2's base names the key as the old home's
  (`homemove::keys_elsewhere`), like one that left; a key that G served at the
  move's epoch stays. The note that the key left the DC once goes as soon as G
  has the key for good (`HomeMover::arrived`). No move of the key starts while
  its last one is recorded in either DC: gone on to a third DC, the key would
  leave a copy in the first that nobody lets go.

**Self-fence.** The detector sees a helper's registration missing, not
its engine: a live engine whose helper died, hung or lost etcd would keep
serving G on its old map while G2 is restored. So a 1-voter engine fences
itself. Its helper's link sends `KeepAlive { silence_ms }` every second,
but only while its registration was renewed within `restore_after_ms` / 4
(R/4); `silence_ms` is R/2. An engine that got no `KeepAlive` for more than
`silence_ms` (checked every engine tick) serves nothing (`NotReady`, for
every request), proposes nothing (no leader timers, no deliveries taken),
uploads nothing (kept for later) and closes the helper's connection. The
helper's other frames do not count: one that lost etcd still stores uploads
and answers reads. Only a new connection's map ends the fence, and that
connection drops restored groups first. The helper's watched view may be
from before the restore, so to an engine with 1-voter groups it sends that
map only after a fresh renewal of its registration and then a new read of
the group records, with a `KeepAlive` before it. While its helper cannot
reach etcd, a fenced or restarted 1-voter engine therefore serves nothing.

**An engine alone in its DC** needs no fence: nobody else could take its groups,
and an etcd or a helper that is away for long would only stop it. So the helper
tells it `KeepAlive { silence_ms: 0 }` (never fence), and gives it its map from
the last view, while that names no other engine that takes voters and has a
helper (`fence::needed`; the address of an engine that was replaced stays in etcd
for ever and says nothing). The view may be old, so what keeps this safe is the record
(`fences/<node>`, below): without one no planner restores a group by itself, and
it is written only once the engine said that it fences itself. Another engine
comes:

- *The helper sees it.* The engine hears of R/2 with the next keep-alive, the
  helper records R once that is answered, and only then is there anything a
  planner can go by.
- *The helper is cut off from etcd, or gone, at that moment*, before or after it
  told the engine: there is no record, so no restore, however long the engine
  goes on or how often it starts.
- *Etcd is put back from an older copy.* Only an operator takes a record away
  (R = 0 in the helper's config, or by hand). So an engine without a fence never
  had a record that a copy could bring back, unless he did. Then its helper
  deletes it as it registers again.
- *The other engine goes again.* The fence stays, also over restarts of the
  helper, as the record does.

A server with several engines is no such case: each may take the others' groups.
There, as with several servers, groups of one voter stop at the latest R/2 after
their helper's last keep-alive. Who would rather have them go on without etcd
sets R = 0, and asks for the restores himself.

The bound: a renewal counts only if etcd still has the helper's entry under its
own lease after it. So the entry was there when the last one began (time c), and
the detector sees it missing from c at the earliest and restores from c + R (a
helper that registered since has another lease, and its own c). The last
keep-alive left before c + R/4, so the engine is fenced by c + 3R/4 plus a
tick. R/4 is left for clock drift between the machines, the keep-alive
period and local delays. A keep-alive may also wait in the socket while
the engine itself is stalled: so it counts only if the
engine's own loop gap (monotonic, from its last tick to now) is at most
R/4, and not before the next normal tick after a larger gap. A stalled
engine thus stays fenced, or fences, until a keep-alive arrives in a
later normal tick. The helper refuses `restore_after_ms` below
20 s (but 0), so R/4 is above the 10 s lease's renewal period. Engines of
3-voter groups never fence.

The lease alone would not do: it lives on when somebody deletes the entry or
writes it anew, and then nobody but this helper brings the entry back. So a
helper that finds it lost, whatever took it, registers again within seconds, as
at its start, and logs `ALARM: the registration of node N in etcd was lost` with
the likely cause. The new lease starts a planner's wait over. An engine has one
helper: a second one finds the data directory locked (`helper.lock`) or the
admin address taken, and ends before it touches a file or etcd; one with another
data directory is not that node's (`disk-id`). Even if two ran with one R and
took the entry from each other for long, no group would be restored and no
engine would serve beside a restored one: each time the entry is written its
lease changes, and each helper sends keep-alives only on a renewal that found
its own entry.

R is one value on both sides, though every helper has its own and an operator
changes them one after another. The helper records its R in etcd without a
lease (`fences/<node>`), and the detector waits for the recorded one. The record
is never shorter than what the engine keeps to (`fence`). A longer R is recorded
before the helper registers, so before the engine hears of it; with 0 the record
goes. A shorter one, or the first, is recorded once the engine answered a
`KeepAlive` that names it (`KeptAlive`): until then it keeps to the last
helper's. That goes in one transaction with a look at the helper's own entry: a
planner that missed the entry before may have waited that long already. A helper
with restores off sends `KeepAlive { silence_ms: 0 }`, or an
engine that had another one before would fence itself again and again.

While fenced, a disk read or a unit load that finishes can still propose
its write. A lone voter commits it, but the reply waits until the fence
ends. If the group was restored meanwhile, `DropGroup` arrives before the
map, the group stops and the reply is never sent, so no client is told a
write succeeded that the restored group lacks.

Units' warm and cold references name the group that wrote the file
(`WarmRef::group`, `FileId::group`), so G2 reads G's segments and block
files from S3, as a moved key reads its old group's. S3 keeps them: only a
group's own helper deletes its objects, and uploads never replace one.

What is lost: G's writes after S, and the outbox items they made. Items
G acknowledged after S are lost with them (G applied them after S).
Everything else on G's streams is handed to G2, below. A few things follow
from losing the end of the log:

- An entry G *held* at S (its destination was not known yet) and sent after
  S goes out again: that it was sent is among the lost writes. It is applied
  twice, never lost.
- An entry on G's stream at S that *bounced* after S goes back to G2, which
  sends it to where its key is now ("Bounces"). If G had done so before the
  loss, it is applied twice.
- Entries of one key may change places if the *destination* was lost. It bounced
  one and acknowledged it; the next one was on the stream by then, and the
  destination died before it came. Restored from before the bounce, it serves
  the key and does not know that the second has to wait for the first. The
  source would have to say so in every frame, and the destination to record it,
  for a machine that dies in the round trip after a bounce. So this is a known
  limit; neither entry is lost.
- A change-stream cursor behind S starts again from a snapshot: G2's log
  begins at S.

**Stream handover.** Every stream of G, in either direction, becomes the
same stream of G2: its sequences, marks and entries stay, so nothing is
numbered again and nothing G did not acknowledge is dropped.

- *G2's own streams.* A restored state names G where it names itself:
  outbox streams from G, inbound streams to G. G2's first leader
  proposes `StreamEpoch::Adopt { G2 }` before it serves; its apply renames
  them, at both ends for its stream to
  itself (`Outbox::adopt`), with held entries, pending positions and
  marks. It is an entry, not a part of the load, as a rescued group replays
  G's own log first, which names G. Its outbox streams start G2's first
  epoch (also if it has none yet: the next one it opens must not look like
  G's), each with its last sequence as the base (a rescued group's may be
  lower: "Rescue"). It is above every epoch of G, so a destination D, whose
  inbound stream is still at one of G's, rebases into it: its
  mark goes down to the base if above it. Entries G sent after S that D
  applied stay applied, the kept ones it applied are taken as duplicates
  and the rest apply once. The sequences up to the base are those of G's
  state at S on both sides. G2's inbound streams keep their marks and
  their sources' epochs: G2 is G after losing what came after S, the case
  a destination's lost window already covers (`Raise`). G2's leaders
  start epochs at their terms as usual, above G2's first. A second `Adopt`
  changes nothing.
- *Every other group.* G's etcd record names G2 from the fence on, and
  for good. Each helper sends every engine `DropGroup { G, to: G2 }` on
  every connection, before the map and before G2's voters (the fence
  writes G's record first), and the engine notes it (`Routing::restored`).
  A leader whose state does not know it yet proposes
  `StreamEpoch::Retarget { G, G2 }`
  as soon as it learns of it, behind everything it proposed before
  (entries made for G go to G's stream first and are renamed with it).
  Until the retarget applied, entries it makes for G or G2 are held, their
  group not filled in, and go out by the usual `Requeue` after: no entry
  reaches a stream of either name before the rename (it proposes the
  retarget again every second until it applied, in case raft dropped
  it). Its apply renames every stream,
  held entry, wait position, pending position and mark naming G, and the
  state remembers that G is G2: a later leader may not know it (a group of
  another DC says so only when asked), and what it still sends to G goes to
  G2's stream. Outbox
  entries keep their sequences and the leader sends them to G2 at once.
  G2's adopted inbound stream holds G's mark at S: entries up to it are
  duplicates (G applied them before S, even if the sender had not
  recorded the acknowledgement yet), entries G acknowledged after S the
  sender dropped, so G2 raises to the sender's mark (`Raise`), and the
  rest, everything G did not acknowledge, apply once. An inbound stream
  from G keeps its mark and its epoch, which says whose entries the mark
  counts. Until
  the map names G2, entries for G's vshards go to G2 already
  (`Routing::dest_group`): a stream to G never opens again.
- *What waits.* A 1-voter engine takes no frame from a group known as
  restored (a late frame of G's old member would open a stream at 0), and
  opens no inbound stream from a group whose voters it does not know yet,
  or whose `Retarget` has not applied here: the source resends after its
  timeout. A frame addressed to G finds no group G on any engine
  (`NotHere`).

The restore record gains no step: nothing waits for the handover. G2
renames its own streams before it serves, and every other group retargets
itself, whenever it learns of G's record (an engine down for a week does
it when it is back, before its first `ForgetStreams`). Spilled records
keep the stream name they were written under: a read checks the DCs and
sequences, and a restored group reads its old group's segments from S3
like any other group's.
Group ids are never used twice (claims take a free id of their DC's
range), so a retargeted
stream never meets a stream of the same name. A restored group restored
again chains (G to G2 to G3): entries go to the last one, and each
retarget renames G straight to it. G3's streams keep the bases of the epochs
their destinations have not acknowledged, G2's first one among them. So one
that hears of both restores at once, its mark still counting G's entries, goes
back to where G's snapshot ended, and takes what G2 had sent it in vain; one
that took entries of G2 goes back to where G2's ended. An epoch holds the
number of its group, and ids only grow: G3's are above G2's even if G3 comes
from a copy that does not know of G2.

A sender that lost a sync window of its own after S numbers its entries
again under a new epoch, and G may have acknowledged some of them before
it died. G2's mark at S then counts entries of the old numbering, and G2
is at an epoch older than the one G acknowledged: it rebases to the mark G
acknowledged, which the sender keeps as that epoch's base (the outbox,
"Epochs"), so every entry G did not acknowledge applies once at G2. The
entries G acknowledged after S are lost with G's writes after S.

### Rescue

A group of three that lost two voters for good cannot go on: one copy is no
majority, and no program can tell a server that is gone from one that is cut
off. An operator can: `etcdctl put /plinth/rescues/<G> 'node=<N>'` asks for
the rescue of G on engine N, which has the last copy. The planner carries it
out and deletes the key; while it cannot, it writes the reason behind the
request (`waits=`). If the servers come back first and the group works again,
with a leader and most of its voters, the planner deletes the request and says
so (`ALARM: group G works`): it would else be carried out when the group next
has no leader, after a power cut for one, and give up what the others have.

It is a restore with one difference, the steps above: G2 starts from S *and*
from the last copy's log. That engine takes over `log/<G>`
(`crates/node/src/takeover.rs`): if the log goes on where S ends (it has
entries past S, and the same term at S), all of it counts as committed, the
entries up to S go, the member changes that leave this engine alone are
written behind the last entry, and the folder is renamed to `log/<G2>`. The
rename is the step that counts; a crash before it repeats the whole step. If
the log does not go on from S, G2 starts from S alone. So what is lost is only
what the two others had committed and the last copy had not got; the engine
logs the last entry it has and its time as an alarm.
The end of that log may never have been committed: the last copy led, was cut
off and wrote on, and the others went on without it. Entries both sent then
have the same sequences on a stream, so a destination with the others' would
take the last copy's for duplicates. G2's first leader records the last sequence known to
be committed for each such stream in `Adopt`. This includes the snapshot and
anything the destination has acknowledged. If the engine restarted during
takeover it may have only the snapshot as evidence of the commit.

The destination can also recognize the leader that numbered the entries.
Each leader starts a source epoch in both sync modes. For a stream with an
uncertain tail, the source records two bases. Term zero of the new group
holds the known committed sequence. Term one holds the last sequence in the
replayed log. Only a destination still in the exact leader term immediately
before that pair uses the second base. It keeps credits it already applied
through that sequence even if the surviving copy missed the commit notice.
With a different term or incomplete evidence, the destination uses the
conservative base. A conflicting transfer with the same sequence must
arrive. In this case an earlier transfer can still arrive twice.
A key that had just moved home to G in what is lost is in no group then: its
old home let it go once the move was committed here.

The planner refuses unless most of G's voters have no helper registered
(checked again in the transaction of the fence), and N is a voter that hears
no leader. With every voter gone, as in a group of one voter, N may be any
other engine, and G2 starts from S. If N was getting a copy, G2 goes on with
the log it has of that. What the operator asks for counts before what the
planner found by itself.
If G changed its members just before the loss, etcd may still name one that
left and lives, and the planner would wait for it for ever. So a copy that
hears no leader reports the members it knows, and the planner records those of
N first if no other copy hears a leader or has more committed: committed
entries never differ, so the copy with the most knows the newest change. Two
kinds of copy know an older list: one whose log was cut at damage (it reports
none) and one that was never told it left. A newcomer is recorded as a learner
before it gets a vote, so a list with a voter etcd does not have is an older
one and is not taken (`copies::last_known`).

The other way round the group may be stuck with most of its recorded voters
alive: the leader and a voter it had just replaced are gone, and those left
never heard that they are most. The rescue is refused, as the others have
helpers. Then the operator stops the engines and helpers of the voters but the
one with the highest commit index, asks for the rescue there, and starts the
others again once it is done.

The operator must be sure that the gone servers stay off or come back with
their helper: a helper drops G before its engine serves. An engine that lives
without its helper goes on serving G, one of a group of one voter until it
fences itself ("Self-fence"), if it ever does: what it acknowledges after the
rescue is lost. So stop such an engine first, and its helper with it: one that
was cut off from etcd may start it again without having heard of the rescue.

G2 has one voter at first and serves at once, syncing every write. The planner then makes its other copies,
one at a time, as for any group ([Copies](#copies)); it never goes back below
two. The other groups with one copy on the gone servers are not touched by
the rescue. If the planner leaves them alone because too many servers are
gone, the operator empties those (`etcdctl put /plinth/drains/<node> ''`).

The first member of G2 may lose the end of its log when it is no longer alone:
to damage, or, in periodic mode, to a power loss. What is left may still say
that it is the only voter. So it does not elect itself at once, but waits for
the others like any member whose log may lack entries, and goes on alone only
after `Tune::lost_tail_alone_ms` (10 min), with an alarm. If it was alone in
truth, that wait is the price and the damaged end is lost: nobody else had it.

### An older etcd

Etcd's data may be lost, and put back from an older copy. That one lacks the
groups made since and names voters that are long gone. Taken for the truth, it
would have a restored group restored a second time, from the snapshot of then
and under an id in use, whose objects in S3 would go. So each round the planner
first compares it with what the engines report. A group is recorded with its
members before it starts, and its record stays: an engine that runs a group of
this DC without one shows that etcd is older. Then the planner makes no step at
all, and says once a minute `ALARM: etcd does not know N of the groups that
run`; `create_groups` refuses too. The planner goes on once every group that
runs has its record.

The best way out is a newer copy: the data of any etcd member. Without one an
operator writes what is missing. The quotes belong to the commands: the shell
ends a value without them at the first `;`.
- A group G2 made since on engine N, and each vshard that moved there (in 5
  digits), at an epoch one above that in the copy for each move since:
  ```
  etcdctl put /plinth/groups/<G2> 'voters=<N>;learners='
  etcdctl put /plinth/map/<vshard> '<G2>:<epoch>'
  ```
- A group G restored since as G2 on engine N, which the planner's alarm of then
  names, with the snapshot's index. The group record of G2 comes last:
  ```
  etcdctl put /plinth/groups/<G> 'voters=;learners=;restored=<G2>'
  etcdctl put /plinth/restores/<G> 'to=<G2>;node=<N>;gone=<old voter>;at=0;end=<snapshot>,0'
  etcdctl put /plinth/groups/<G2> 'voters=<N>;learners='
  ```
  The planner then finishes that restore again: G2 runs, and gets every vshard
  the copy still gives G. If G2 was restored in turn as G3, that takes the same
  three records.

With any copy restart the helpers after that, one by one: each writes its
addresses and its time without a helper (`fences/<node>`, "Self-fence") again.
Then the feed relays and the clients that read this etcd: a connected one sees that
etcd is older only by its lower revision, and new writes may have raised that.
Before that look for old orders in the copy: a key under `drains/`, `rescues/` or
`restores/` that was gone since is there again, and is carried out.

An id is used once. The planner takes the next one by count from etcd, and
etcd may have lost that count. Objects in S3 are named by group and log index,
so a second group under an id would take the first one's snapshot for its own,
and serve it after a restore. So for a new id (`create_groups`, a restore's G2)
the helper of the new group's engine looks in every store, and the first id
after the last one with an object is taken (`restore::free_group_id`). A new
group waits until every store answers. A restore, whose keys nobody serves,
gives the backup store 3 s and then goes by the home store, where all that G2
will read is; it logs that. A helper
whose disk has an id that etcd does not know logs an alarm at its start
(`disk::claim`).

Moves since the copy between groups that it knows heal by themselves. The epoch
of a map entry only rises, and no entry is ever deleted, so of two for one
vshard the one with the higher epoch is the newer. An engine goes by that one
(`Routing::set_map`, `apply_changes`): entries it holds that are newer than those
from etcd stay, while the others change with etcd as ever. It names them to its
helper (`FromEngine::NewerMap`), which raises etcd's to them by compare-and-swap
(`mover::raise_map`) and logs `ALARM: etcd's map was older than the engine's`.
Every engine holds the map of its whole DC, so one that ran since the last move is
enough. If all were stopped at the same time as etcd was lost, nobody holds the
moves since the copy: the map names the old group, which answers `Moved`. So take
a copy after every change of the map that matters, and keep the log lines of the
planner.

A move under way when etcd was lost has its vshard or key frozen, and the copy may
lack its record. No mover freezes a vshard before etcd took the move's record
once more, so none does while etcd is away. Whether a move that had come further
was committed, no engine can tell. What is frozen stays so, and the helper of
the leader says once a minute `ALARM: <unit> is frozen in group <G> for a move
from epoch <e> on that etcd does not know`.
- A vshard: move it to any other group. The old group cannot export what it has
  frozen, so that move is undone, and with it the vshard is served again.
- A key on its way to another DC: the target DC's etcd has the same record,
  `moves/<key>`. Put it into this one and run the mover's `recover`, which ends
  the move the way the directory says. If the target DC has none, nothing came
  there: move the key again.

### Records written by hand

The etcdctl commands in this file are for a DC under the root `/plinth/`. An
engine built on this core may have a root of its own (`EngineFiles::ETCD_ROOT`):
put that in its place. Groups and engines are named by their whole ids, as the
logs name them: engine 3 of DC 1 is `1 << 48 | 3`, 281474976710659, and so for
`<G>`, `<N>`, `<node>` and every `node=`, `gone=` and `voters=`. An admin tool
that asks for a drain or a rescue by `planner::set_drained` and `set_rescue` hears at
once if it cannot be carried out; etcdctl puts it there whatever it is.

What a person writes in etcd may be wrong, and most of it only the planner acts
on. Once a minute it says what nobody can act on, as an `ALARM` with the key,
its value and what is wrong (`planner::wrong_records`):
- A key or value under the root that cannot be read, with the form it should
  have (`EtcdKeys::expected`; every view keeps these, `ClusterView::unreadable`).
  A map entry stays as it was until then; of others nobody knows anything. A
  group is restored as one with a higher id, as every new one gets. A record
  that names itself or an earlier one is therefore not read either: whoever
  followed it would go round in a circle.
- A group that has vshards by the map but no voters, while no restore gives them
  to another. So a value cut at its first `;` does not go unnoticed
  (`voters=`), nor a missing restore record, one that says `done=1` too soon, or
  one that names another group than the group's own record.
- A `drains/<node>` for an engine that never registered, or for one that runs
  with one voter per group: no copy leaves that one by itself.

A rescue or restore that can be read but not be carried out says why in every
round.

Each helper registers its `admin_addr`, where the others reach it, and its
engine's `engine_peer_addr`. If two have the same one (`127.0.0.1` on every
server), what is meant for one engine may reach another. The planner then takes
no step and says so once a minute, and no group is created.

## The units map and snapshots

The core keeps every unit of a group in one hash map. Nothing written or
replicated follows hash order: slices, snapshots and exports sort the keys
they write, vshard first.

Every change goes through a few entry points on the map (`edit`,
`slot(...).edit`, `insert`, `remove`). They do the **copy-on-write** for a
running snapshot (a unit the snapshot has not written yet is saved as it was
before its first change), the **dirty marking** for the next delta, the
engine's **derived sets** (`Unit::Marks`, updated from the unit's facts before
and after, with no walk over other units) and the **cold-file liveness**
counts.

A snapshot file is a sequence of records:

```
header, global..., (unit | tombstone)..., end
```

`global` holds everything outside the units (vshards with their streams and
outbox, cursors, the newest batch time, the group settings) and is written
whole each time, in records of 1 MiB: the outbox may be long, and a reader
refuses a record above 1 GiB. The unit records are the units changed since the previous
snapshot. The header names the index the file covers and the index its changes
start after (0 for a full base). A chain restores only if it starts with a base
and each file follows the one before; restore and merge refuse any other
chain, since a missing delta would silently drop units. A chain in S3 is read
from its end back to the newest file that holds every unit, a base or a whole
snapshot, so nothing older can refuse it. A base that is damaged or gone is
passed: the base before it and the deltas after that hold the same. A restored
base (see [Restore](#restore)) also names the group it was made from.

The normal interval between snapshots is `snapshot_interval_ms` (60 s).
After a restart many groups can start serving together. To spread the
closing writes, a new leader can request its first periodic snapshot
up to one eighth of an interval early, capped at 10 s. The offset depends
on the group id. If that window is shorter than one regular slice period
or one slice check, the full interval applies. Requests from peers and
the wait after a failed write keep their own deadlines.

The leader first closes the open warm segment, so a snapshot point is
always a segment boundary. The
snapshot is written in slices between batches, and copy-on-write makes it
exactly the state at the moment it began. That holds for the units and for the
outbox's positions: there is one for each key with an entry on its way, so
millions while another DC is away, and `Positions` keeps the old one of a key
that changes before it is written. The rest outside the units is encoded in the
step the snapshot begins in, the outbox entries in RAM among it: at most about
`outbox_ram_cap`, as the slices move the others to disk first. An engine may
add a side part to each snapshot; the core frames it and checks its place in the
chain.

A delta follows only a snapshot of this leadership that the stores verified, so
a stored chain has no gap. A due one waits for that, 60 s at most, then it is
written whole. While the stores are away the wait doubles with each whole one,
up to an hour. A RAM cache full of changed units waits only the 60 s, as they
leave RAM with a snapshot. Every minute the helper removes the local files below
the newest snapshot a restore can start at: one the log is trimmed past, or the
newest whole one the leader wrote (`GroupStatus::snap_whole`), stored or not. So
in a long outage the disk holds two whole states at most, beside the log and the
files that wait for their upload.

The helper uploads and verifies each file. A snapshot's upload waits until
every warm segment at or below its index is verified, so no loadable snapshot
points at a segment that lived only on a dead leader's disk. The helper merges
a base and its deltas into a new base, streaming, after 60 deltas or once the
deltas reach the base's size (`merge_after_deltas`, `merge_delta_pct`). It
takes no delta past the snapshot just verified: a newer one's side part or
segments may not be stored yet, and the base is uploaded at once. A waiting
upload lives in the engine's memory only. So a lone voter whose log, at its
start, still reaches below its newest local snapshot takes a new one, also
with no write.

Old snapshots are deleted from S3; segments and block files, which hold the
history, never are. Once an hour per group and store, as a side part is
verified there, the leader's helper finds the newest snapshot older than
`snapshot_keep_ms` (7 days of log time, from the side parts' names) and the
newest base at or below it. What is below that base goes: deltas first, the
newest first, then bases, so what is left at any point still restores. That
base stays however old it is, and so does everything after it: the newest
complete set is never touched, and the state of any moment of the last 7 days
can be restored. Nothing goes that a RAM-cache leader may still read, and side
parts go after 8 days, or a day after `snapshot_keep_ms` if that is longer. A move's exports are named after the group that imports
them (`move/<group>/<unit>/<epoch>`) and go in the same pass, once the oldest
snapshot kept is a day younger than they are: their import is below it then.
What is stored decides this, not a helper's memory. A key that moves to another
DC has a copy in each DC, named after that DC's group. A member that needs an older snapshot than the oldest
base gets that base: a leader's log reaches past every stored snapshot, and a
follower's copy waits for the entries. A helper that starts brings none of the
deleted ones back.

This order holds in the DC's own store. What that store and the DC's etcd can
do alone never waits for the backup DC's store, another DC or the discovery
etcd: uploads, fetches, block jobs, restores, the start-up sweep and files that
are stored again. The backup gets each file on its own schedule and in its own
upload slots, from the ordinary uploads and the hourly comparison ("Damaged
files"). So its newest snapshot may come before its side part, segments or
block files. Two more upload slots per store are kept for what a move waits for
while its unit is frozen: the export, and from the move's first export until its
end every segment of the group it takes from, also one that waits already. The trim of a
group with a standby waits until both stores have the first two, though not for
ever ("The raft log"); it does not
wait for block files, which the members keep until both have them. A recovery
by hand from the backup starts from the newest snapshot of which all that is
there.

A file here goes only once every store has it. While the backup is away the disk
keeps what it lacks: such a file is not removed when its time is over. One GC
pass waits for a store that is not the home store for 30 s in all
(`store::ForPass`).

A request that sends no file waits 10 s for its answer to start, and is then
sent again on another connection, three times in all. So one that a gateway
took along when it died does not hold a cold read, nor its place among the
downloads. A put waits `read_timeout_ms` (5 min), as its file is sent in that
time.

**Formats.** Plinth reads only the formats it writes: one snapshot
format version and one encoding of each log entry and command. It
reads nothing an earlier version stored; a cluster is started empty on
it.

## The RAM cache

By default every unit stays in RAM. An engine whose keys do not all fit
sets `Unit::EVICT`, and RAM becomes a cache of units bounded per group by
`units_ram_mib`. A unit is clean when its exact bytes are in a snapshot
file this leader wrote or restored and that is complete on disk. Only a
clean unit may leave RAM, and it is read back before any step reads or
changes it, so eviction never changes a value: replies, the log and
snapshot bytes do not depend on it. Which clean units leave is chosen by a
CLOCK hand per group, O(1) amortised per unit dropped. When the units left
in RAM are still past the budget, they are changed since the last snapshot,
so the next snapshot becomes due at once and makes them clean.

The two levels differ only in what RAM keeps for a unit that left:
- `PerKey`: a small entry per evicted key (the file holding it), so whether
  a key exists is known without a read;
- `IndexOnly`: nothing for a key whose bytes are in the adopted base file,
  only for keys changed (or removed) after it. A key in neither RAM nor
  that set is in the base or absent: the base's key filter (a bloom filter,
  wrong for about 1 % of the absent keys in a small base, 3 % in one of 100,000
  keys and 6 % in one of a million) and then one read of its page tell which.

Every snapshot file has a page index: the first key at or after each 4 KiB
boundary, with its offset. Files are sorted by key, so a key's record is
inside one page span and takes one read. A base's page index and key
filter are kept beside it (the `.pidx` sidecar). Both stay in RAM until a
newer base is adopted: it holds every record of the files it replaces,
which the leader closes within about a second, once the reads asked of them
are back, and the helper then deletes. An import that would not fit in the
budget beside the changed units is refused and aborts the move.

## Warm and cold tiers

The core keeps every unit in RAM. What an engine wants out of RAM it writes
through the warm and cold tiers, and the bytes it writes there are its own
format.

**Slices.** Every `slice_ms` (1 s, by the leader's steady clock: the group's time
stands still for as long as a clock was ahead), or sooner once `slice_bytes` (4 MiB) wait,
the leader proposes a `Slice` (also for outbox spill and before snapshots). Applying it
gives the engine a segment writer, and the engine appends its records for each
unit with something waiting, in key order, to the group's open warm segment
`warm/<group>/<index>.seg`. The shell then appends outbox records (see the
outbox spill below). A slice stops adding units once it wrote
`slice_step_bytes` (256 KiB, a group setting) and leaves the rest for the next
one, so no apply holds the loop for long. The leader proposes that one at its
next tick (25 ms), so no write waits behind several in a row; while
`slice_bytes` or more wait, or the outbox is over its RAM cap, it proposes it as
soon as the last one applied. These slices are one pass: its units are taken when it starts, so a
unit written meanwhile waits for the next pass instead of getting a short run
in every slice (more runs are more merges). A closing slice writes every unit
and ends the pass; no snapshot begins inside one, nor before the outbox is under
its RAM cap. When several groups' slices commit in one input, a node applies
one ordinary slice and queues the other groups in rotation. Between wakes an
input can let one waiting group run if the group has no new work to batch.
The wake still steps the groups with new work. A member that is behind
applies the log in chunks under a separate byte limit.
Applying a slice is deterministic, so a new leader that replays the log writes the
same bytes at the same offsets and overwrites a partial segment of an earlier
leader rather than trusting it.

A segment closes after a `Slice` with `close` set (before each snapshot), at a
move's `Freeze`, or past 256 MiB, by appending a trailer with its length,
record count and CRC32C. Closed segments are immutable; a file without a valid
trailer is never uploaded or served as closed. A file found longer than
the segment at its close holds bytes of a history a power loss took
(unsynced appends the file system kept, periodic sync): it is removed and
the engine stops once, and its next start replays the segment into a new
file. No segment is begun in a log entry that closed one: what would begin it (a
`Freeze`, an import) is asked again a millisecond later.

**Feed records.** While a slice step writes (a `Slice`, a `Freeze`, the
closing slice before a snapshot), the engine may also call
`SegmentWriter::feed(attach, bytes)`: opaque bytes for readers outside the
group, with `attach` naming byte ranges of records the step already wrote,
best of the one just added. The writer checks that each range is non-empty
and lies in the step. The entries go into framed records,
`REC_FEED`, after the records they attach. A record's wire form (what a
reader is sent, below) is at most `FEED_RECORD_MAX` (1 MiB) with every
byte it attaches, counted exactly, so any record fits a reply frame (8 MiB)
beside the envelope of every group a reply can name: an entry that would
take the gathered ones past it first writes them as a record, and the
step's end writes the rest. An entry over the cap on its own is the
engine's error (`FeedError::TooLarge`); 1 MiB is far above any single
change and an eighth of a frame, so a record cut by a read window is read
again in one bounded read, and the split costs a 57-byte head per MiB of
feed. On disk a record names its attachments by range, and the span of
whole records (`from`, `len`) that holds them all, at most 4 MiB wide if
it attaches more than one:

```
[u8 REC_FEED][u8 flags][u64 index][u64 term][u64 from][u32 len][u32 entries]
  per entry: [u32 attachments][(u64 offset, u32 len)...][u32 n][n bytes]
```

`index` and `term` are the log entry whose apply wrote the step (`Ctx::term`
comes from the raft entry), the same for every record of the step, so a
reader never keys on them alone. Flag `FEED_CLOSING` marks the last record
of a step that closed the segment, and readers keep the position after it
as a checkpoint. With the feed on, every step that writes to a segment
ends with a feed record, after all its other records: one with no entries
(a *mark*, 42 bytes) if it has none, and a close with nothing waiting
writes its mark before the trailer. So bytes of a step are always followed
by a record of its entry, and a reader moves on only past a feed record
(below): its position never lies past bytes of an entry it holds no mark
of. A step that writes nothing writes no mark. The records are part of the
step's append: they are durable exactly when the step's other records are,
a replay writes them byte for byte, and they add no crash point of their
own. The entries of a step
gather in one buffer the shell lends each step's writer, so a step reuses
the buffer's capacity. The engine's apply path does no feed work: an
engine builds its entries at the slice from what it already keeps for it.

The group setting `GroupTune::feed` (`[tune] feed`, default on, set through
`SetGroupTune` so every replica writes the same bytes) turns the records
off: `feed` calls are dropped and `SegmentWriter::feed_on` tells the engine
to skip building them. A reader of a group that had the feed off for a while
reindexes it. Its leader reads such a stretch once a term, and a feed
relay once: a read that finds no feed record from a reader's position
notes the span in a small bounded RAM map (`QuietSpans`), and later reads
for a reader there start past it (at a closed segment's trailer, in the
next segment). The reader's position never moves into the span. Feed records live in the warm segments, so they are kept as
long as the segments are: on the leader's disk for `warm_window_ms`, then in
S3 for good. There is no trim point to fall behind.

**No segment is skipped unseen.** The header of each segment tells where the
last feed record or mark before it ends: its segment (for a restored group's
first segment, one of its old group), its offset there and its `(index, term)`
(`fed_before`, group state carried in the snapshots). A reader that comes to a
segment without having read that record lacks a segment between the two. The
records of one step all carry one `(index, term)`: the offset tells a reader
that stands between two of them. No two segments hold records of one entry, as
the header would then name both alike.

**Feed history.** Each group keeps, as replicated state carried in its
snapshots, the term of each run of applied entries, empty ones too (one entry per new term)
and the groups it was restored from, each with its restore point and where
its last feed record up to there ends (`FeedHistory`). A reader's position names the `(index, term)` of the last
record it read. The position is still in the group's history if the term
applied at that index is the same (raft's log matching: two histories that
agree on an entry agree on everything before it). It is lost if not: after a
lone voter's restore, every position of the old group past the restore
point, and after a sync window lost by a power loss, every position written
in the lost window, whose index now holds a batch of a later term. A lost
position goes back to the reader's newest checkpoint still in the history,
or to the start of the history (the oldest group it was restored from) if
none is. A position past the applied end is checked against the raft log.

**Serving the feed.** `CoreRequest::ReadFeed` names positions in several
groups. The engine sends each to the leader here that serves it: the
group's own, or the group restored from it (whose history lists it). The
leader checks the position against its history first (`FeedHistory::check`);
a position past the applied end waits if the raft log holds its index under
its term, and is lost otherwise. A lost position is answered `rewound`; a
group not led here, `not_leader`; one of a leader that still loads its state
is to be retried later. Then the leader reads its warm segments
from the position, through the same bounded disk reads as everything else
(their own lane; past the cap the position is to be retried later,
`Refusal::ReadFeed`):
- the open segment up to what the writer has written (`warm_written`),
  never waiting for a write in flight;
- a closed segment in windows of the reply's share; a short read that ends
  at the segment's trailer is its end, and a segment gone from the local
  disk is fetched from S3 under the group that wrote it;
- the leader's own state names the end and the newest segment without a
  file or a store: a reader that has read the group's last feed record is at
  the end (in an old group: goes on at the start of the next), and one that
  has read all before the newest segment, as that one's header says, goes on
  there. What the leader writes so reaches its readers whatever S3 does, and
  a stretch written with the feed off is not read for one before it;
- at any other trailer, or at segment 0, the helper names the next segment
  (`FromEngine::NextSegment`): the local folder's first after it if its
  header says that no record the reader lacks lies before it, without asking
  S3. Else the lower of it and S3's first, since either may lack one (a
  segment another leader closed, one not uploaded yet). S3 may be slow to
  list, or hang: a position waits at most 500 ms (`DOWNLOAD_WAIT_MS`, as for
  a segment from S3) and is then answered with the records read before, or
  is to be retried later. The lookup goes on, one for all readers that ask
  the same, and its answer serves the next ask, so a slow listing gets a
  reader on too. The helper gives S3 up after 5 s;
- a segment that fails to read is looked up the same way, as the first
  at or after it. The segment itself: the fault
  passes, and the position is to be retried later, as after a lookup that
  fails (never "at the end": nobody knows). A later one, or none:
  the segment is gone for good (a power loss took it whole, so it held
  nothing of the history), and the reader goes on as after its end. If
  the later one's header (or, with none, the leader's own state) names a
  record further on in the segment that is gone, S3 lost that: the reader
  stays where it is, to retry later;
- a segment whose header names a record the reader has not read (`Stop::Gap`)
  is not read on: one before it is missing where the next one was looked
  up, as S3 lost it. The reader goes back to the segment the header names
  once that can be read, and retries later until then. With
  no next segment found, or at a segment outside the history (a lost
  window's, past the applied end), the leader compares the reader's last record with
  the newest one of its own state, in the same way, and in an old group
  with the last one up to its restore point (`RestoredFrom::end`, part of
  the feed history): it sends no reader on to the next group before that
  record is read. A new reader of a restored group is sent to the start of
  the oldest group's history;
- a restored group serves its old group's segments only up to the restore
  point S: listing stops below S + 1, a record past S ends the old group,
  and the reader goes on at the start of the next group of the history;
- a record whose `(index, term)` the history does not hold is never sent.
  No segment closes in a lost window, even when lost-tail guards gave
  up (a close waits for the quorum-durable index), but a leader of the
  window may keep its open segment's file on disk, under a name the
  history may pass later. A lost window is the log's tail, so such a
  segment is lost from that record on: reading goes on in the segment
  after it.

Only feed records with entries and their attachments are sent; a scan
passes other records by their frame headers. The reader's position moves
only past a feed record, to the position after it, a mark too (a mark is
not sent: positions travel in the answer's `next`, so the relay keeps and
the consumers see only records with entries). Past other records only the
read goes on: a window that ends inside them, before any feed record, is
read on from past them, the reader staying where it is. So a position is
always the end of a record of its mark (or a segment's start), never
inside a frame, and a lost window that wrote any byte before it rewinds
it. A record is sent in its wire form: its
mark, closing flag and the position after it, then each entry's bytes
with the bytes it attaches. An answer holds its records as ranges of
buffers in that form and is sent by appending them. A scan of a segment
encodes each record it sends into that form once (`put_wire_record`); an
attachment outside the read window is left as a hole, filled from one read
of the record's span, whose records are checked like any other: a reader is
never sent bytes that no checksum covered.

Every chunk of an answer moves its reader on, says that it is at the end,
or does neither: that position cannot be read now and is to be retried
later. The other positions of the ask are answered all the same, and only
an ask with nothing but such positions is answered "retry later" as a
whole. A read that does not come back (a segment fetched from S3) holds
the records of the others for at most a second (`FEED_SETTLE_MS`).

While a reader waits at the group's end, each slice keeps its feed records
in that form in RAM (`FeedTail`, at most 4 MiB a step, 2 written and 1
landed kept): they are encoded once, as the step writes them, and once
the step's write lands every reader at the end is answered with ranges of
that one buffer, as a scan of the segment would answer it, with no read,
decode, copy or encode per reader. A step whose record attaches an earlier
step's bytes is not kept. With no reader at the end for 20 s (twice the
longest wait), slices keep nothing.

The answers one turn of the engine's loop sends hold at most 2 MiB of
records; the rest wait for the next turn (the loop's wake, which steps no
group), and an ask's answer is cut to 2 MiB, so a write that lands for many
readers never holds the loop for long. With nothing new in any group, the engine keeps the ask
(one per connection) until a write that holds a feed record with entries lands in one
of its groups (`FileWrite::fed`) or the wait (`wait_ms`, at most 10 s;
100 ms with a position to be retried) ends; a reader at the end of the last landed feed record is answered
without a disk read. A new ask on the connection answers a kept one; a
closed connection drops it. The engine keeps nothing else per reader.

**The feed relay.** `plinth-feedrelay` is one small process per DC
between the leaders and every feed consumer, so a leader's feed cost stays
flat whatever the number of readers. Consumers send it the `ReadFeed` they
would send a leader and get a leader's answer: the same records in the
same order, the same rewinds; only where an answer is cut may differ. It
finds the groups, their voters and restores in the cluster view (etcd),
the leader by asking a voter and following `not_leader` hints. Each
position of an ask is served, in this order:
- **from RAM**: the relay keeps each group's recent leader answers as the
  leader sent them (ranges of the answers' buffers, 8 MiB a group and 2 GiB
  for all together: past that the groups read longest ago lose theirs), and
  serves a position from them only if the leader gave it (an answer's
  position, the position after one of its records, or its `next`). A
  consumer at the end waits there; the relay then keeps one parked ask
  per leader at the followed groups' ends (its *tail* connection), and
  one leader answer wakes every consumer waiting there. Consumers may wait
  at several positions of a group, before and after marks that follow its
  last record: the furthest is followed, and the others ask the leader
  once more when it moves. "At the end" is told only to an ask that came
  before the leader was asked, or while the tail ask follows that end: a kept
  answer that said so may be old. A consumer that comes to an end nobody
  followed waits for one tail ask that does not wait at the leader;
- **from S3**: the relay asks each group's leader once for its history
  (`CoreRequest::FeedInfo`: the terms and restores of `FeedHistory`, the
  applied end, and `stored`, the newest snapshot of this leadership
  verified in S3). It checks a position as the leader does
  (`FeedHistory::check`, `rewind_to`, a position past the applied end
  goes to the leader) and keeps the restore limit (`FeedSource`: an old
  group's segments only up to S, then the next group). It reads from S3
  only segments named at or below `stored` (an old group's: at or below
  S): a snapshot is uploaded only once every segment at or below it is
  verified, so the next segment is the first S3 lists below that bound. If
  S3 lost one since, the segment after it tells (`Stop::Gap`), and the leader
  serves the reader from there. Past it a segment may exist only on the
  leader's disk, not uploaded yet, so the relay never lists past it. A
  segment is scanned by the leader's own scan (`plinth_node::scan`) with
  the history's terms, so a record a lost window wrote is never sent;
  only closed segments are in S3, so only landed writes are. A segment
  without a feed record from the consumer's position on is answered with
  the start of the next, as the leader does, so a long stretch written with
  the feed off is crossed a segment an ask. While S3 fails, or leaves a
  request unanswered for 5 s, the positions go to the leader instead, but
  for one read at a time, after 10 ms doubling to 1 s, that tries whether S3
  answers again. At most 32 reads ask S3 at once, the others wait for a place
  or, once S3 fails, go to the leader. A segment the relay keeps a copy of is
  read from that
  whatever S3 does, and such a read is no sign that S3 answers;
- **from the leader**, as the last resort: one position per group at a
  time on its *back* connection, asked at once, and its answer kept for
  every consumer at that position.
A group's info and RAM hold while its leader leads in the same term and
the connection to it lives (a leader's applied entries are never lost
while its process runs): `not_leader`, a rewind the info does not
explain (one of a position past the applied end is only the consumer's), a
lost connection, a record of a newer term or info of another term drops
both, and every position in flight starts again. The relay keeps a bounded
number of asks (one per connection; past it "retry later"), downloads a
segment from S3 once into a bounded file cache, emptied when the process
starts, and reads its windows there. A group's info is asked again when a
position needs more than its `stored` and the info is a second old, so
`stored` follows the leader's uploads. An answer is cut as the leader cuts
it (the parts' envelopes first, records to the consumer's cap).

No group and no position of an ask holds up another. The ask is answered
once one of them has something to say (or the wait is over) and the reads of
the others had 50 ms to join in; a group whose last upstream ask failed is
not waited for at all. One without an answer is sent back unmoved and not at
its end, and the consumer's next ask finds what its read brought meanwhile: a
position is read once for every consumer at it, and a result nobody waits for
any more is kept in RAM. A position whose leader could not read it (it
said "retry later" or answered it unmoved and not at its end) is read again
only after a wait of its own, 10 ms doubling to 1 s, and is then asked of the
leader together with others like it only, on a connection of their own (the
*slow* one). The leader may wait for S3 there, again and again, while it
answers the others at once; only a position's first ask can hold the back
connection, for as long as the leader waits for S3 (a half second a read).
"Retry later" is the consumer's answer only if no group has anything else to
say.

Asks to a node hold at most `SUBSCRIBE_GROUPS_MAX` groups (more followed
ends: more tail connections). A failed upstream ask (no leader found, a lost
node, a leader not serving yet) makes the group's next ask wait, 10 ms
doubling to 1 s; an ask of which no group got any answer 30 s after its wait ends is
answered "retry later". A leader too gives up a read that long after an
ask's wait, and answers. So an upstream ask unanswered for 35 s means that the
node hangs (its host still answers TCP), and the node counts as lost.

**Cold pages.** Over time an engine folds a unit's warm records into page
files. The leader asks the engine which units are due (`cold_jobs_due`) and
hands the jobs to the helper. The helper runs the engine's file code
(`EngineFiles::build`) to write the new pages into one block file per job,
uploads it to the home store, and proposes an `IndexMerge`. Its apply swaps
each listed unit's references to the new block, and skips a unit whose
references changed in the meantime. The backup store gets the file afterwards:
folding goes on while that store is away. Page layout, sealing and any
compression are the engine's choice.

For local reads by these jobs, each helper shares 64 slots across the
jobs. The worker holds its slot until the read finishes, even if the
caller stops waiting. A failed batch drains its workers before returning.

**GC.** Each unit reports which block files it refers to and how many bytes
(`Unit::cold_refs`), and the map keeps a per-file count from that on every
change. A file nothing refers to is dead and is listed for deletion
`gc_grace_ms` (10 min) later, so reads in flight can finish. A file less than
half live is draining: the next job of each unit still in it rewrites those
pages into its new file. The count is rebuilt on restore, and the dead list
travels in the snapshot. A dead file stays listed for an hour of the group's
running time; a stop of the whole group counts as 10 minutes of it. A status
names 16,384 dead files at most, so that it fits in a frame: a longer list, and
the lists of many groups, go out over several statuses.

A dead file can miss that hour: S3 did not answer, or a member was away. The
file of a job that never applied is never listed at all. So the leader also
tells its helper which block files its state keeps (`FromEngine::KeptBlocks`),
when it begins to lead and once an hour, at most 16,384 names a second. These
rules hold for that list:

- **It is true for every file from before it.** A file's name starts with the
  last log entry its leader had applied when it handed out the job. A file from
  the entry on at which the list began may be one the list knows nothing of, so
  it is kept. A job that ran as the list began lowers that entry to its own: a
  job of this leadership in the engine, and in the helper one that goes on over
  a restart of the engine and that the next leader does not know of. That holds
  until the job's merge is settled. What the list says of older files stays
  right however old it is, but for a file in use again since a key came back;
  the next list has it. A list that S3 or a broken link cut short is dropped,
  as the next is a whole one.
- **The leader's helper** takes the newest list at its next GC pass, removes the
  local files that are not on it, each once every store holds it, and then
  writes the list to S3 (`runs/<group>/kept`). It writes the dead list and the
  warm floor again with it, so that no member waits longer for one that a store
  lost or damaged. A list that a store did not take is written by the next
  pass. A dead file stays on the dead list, though the state forgot it, until
  every store has a list of the files to keep that was made without it: a
  member that looks between the two never fetches it again.
- **Every member's helper**, the leader's too, reads it from there after a start
  and once an hour. It fetches the files on it that are not here (not one on
  the dead list, which died since). Of a group that it does not lead, its next
  GC pass removes those not on it, each once every store holds it. The files on
  the dead list, which it reads again as soon as that changes, go the same way:
  that a file is listed says nothing of the stores, as the leader may never have
  had it. Newer files
  it finds by listing S3 from the list's entry on. What a failure of S3 left to
  do goes on in the next pass. A member that finds no list yet (the group is
  new) lists all there is.

The entry in a file's name is past the empty entry that every leadership begins
with. So a job of an earlier leader, whose helper may end it late and remove its
file, never has the name of a later leader's file.

Local warm segments are removed once they are verified in S3 and either
nothing live refers to them (below the engine's `warm_floor`) or they are
older than `warm_window_ms` (7 days). Segments that still hold spilled outbox
entries stay. This GC removes local files; a member that needs one again
fetches it from S3.

**Reads of files not on the local disk** (`downloads.rs`). The first read that
misses a warm segment or a block file asks the helper to download it; every
other read of it, of any group of the engine, waits for the same download and
then reads the same copy. S3 may be slow or down, so such a read:
- holds no place among the engine's disk reads, which stay free for files
  that are here;
- waits at most 500 ms (`DOWNLOAD_WAIT_MS`), and is then answered "retry
  later" (`Refusal::Download`), within the client's attempt timeout. The
  download goes on, and the request finds the copy when it is asked again;
- is answered so at once while 64 downloads run, or as many reads wait for
  them as the engine may have on the disk.

## The vshard map and live moves

The map lives in etcd, one key per vshard, whose value is `<group>:<epoch>`.
Helpers read all keys with one prefix range at start, then watch. A move
changes one small key, so each watcher receives just that key. A request that
arrives with a stale map is answered `Moved`.

A group serves a vshard only while its own log says it is `Active`. A move of
vshard `v` from group A to group B is live, so the bulk copy happens while A
still serves `v`:

1. **Base.** A's leader exports `v` while serving it. This is a fuzzy copy:
   each unit as of some index at or after the base began, leaving out units
   with data still waiting for a slice. Until the delta, A's leader starts no
   snapshot, since one would drop the dirty marks the delta needs.
2. B commits `Import(v, base)` and holds it as inactive.
3. A commits `Freeze(v, e)`, refused unless `e` is newer than `v`'s epoch,
   and while a key of `v` is frozen to move to another DC (the steps that end
   that move come to A).
   From then on A answers `Moved` for `v` and items to it bounce. `Freeze`
   closes the open segment.
4. **Delta.** A's leader exports every unit of `v` changed after the base
   index, as unit records or tombstones, plus the vshard record. If the
   dirty marks are gone or A's leader changed, the export is refused and the
   move aborts.
5. B commits `ImportDelta`, refused unless its import is the one this move's
   base made.
6. The mover does an etcd compare-and-swap of `v`'s key from `(A, e)` to
   `(B, e+1)`. **This is the commit point.** The compare is on that key alone,
   so moves of other vshards never conflict.
7. B commits `Activate(v, e+1)` and serves.
8. Once B has `v` for good, A commits `Release` and drops `v`. Until then A keeps
   its copy, frozen, and the move its record.

**For good** (`Admin::Kept`) means: the loss of one engine cannot take it. A
group with several voters first serves the unit at commit. The old copy
stays until every current voter has persisted the entry covering the unit.
During a joint configuration this includes both sets of voters. A learner
cannot hold up cleanup. An unavailable voter delays cleanup while other
operations still use the ordinary quorum.
One of a single voter has it once a stored snapshot covers it: a restore starts
from the newest of those, and the log after it is lost with the engine. Asked
for the first time, its leader takes a snapshot at once, so a move into such a
group ends some seconds after the unit is served there. One rule holds for all:
a group lets its copy of a unit go only when the group that has it now has it
for good. A key's home move ends the same way, and so does the old copy in a
restored group.

An abort is the swap `(A, e) -> (A, e+1)`, then `Unfreeze` on A and
`DropImport` on B, which also ends an import B still fetches. A step whose
answer was lost is sent again and answers the same: B notes with the inactive
unit which export it came from, and does not fetch that again. B refuses an
import of a unit it has before it fetches the export. What it fetched is in RAM
until the import is applied, and goes with an import that fails. Every step
carries its epoch and is refused once the unit holds that epoch, so a stale
mover changes nothing. An export still being written for a given-up move
refuses the next move's, which asks again: the old file may lack writes the
unit took between the two. The source's helper answers a repeated export step
with the object it stored until the move ends there or its engine leads the
group no longer; then it forgets it. Each step is asked of the group's voters
one after another, as all but the leader refuse at once. One that does not
answer within half a second may be dead: its call goes on, and the next voters
are asked beside it, so it does not keep the vshard frozen. An export stays in S3
as long as a kept snapshot of
the importing group may be older than its import (see the snapshots' deletion):
a member that starts there replays the import. A new mover resolves a crashed one from its intent key
and `v`'s map key: `(A, e)` means abort, `(B, e+1)` means finish, `(A, e+1)`
means the abort committed. Exactly one swap from `(A, e)` can succeed, so `v`
is never active in two groups. The planner does the same every round with a
move of its own that failed, until its groups answer. An undone move does not
wait for a target of which no voter has a helper any more: nobody serves the
import that such an engine may come back with, and the next move there drops it.
A vshard move that somebody else began, and that got no further for
`[planner] lock_ttl_ms` (10 min), has lost its mover: the planner ends it too.

A vshard is first assigned by creating its key as `(G, 1)` only if absent,
then `Activate(v, 1)` on G with no import, which only works for a vshard its
log has never seen. If etcd is unavailable, serving continues on the current
map and moves wait. Groups of one voter stop after a while, though, unless their
engine is the only one ("Self-fence").

## The outbox

When an operation needs a change at a second key, `apply` enqueues an item for
it, in the same log entry as the change at the first.

**Streams.** A stream runs from (source DC, source group) to (destination DC,
destination group) and numbers its entries. The leader fills in each
destination's group from the map when it proposes (`dest_keys`), so apply
stays deterministic. The source keeps one queue per destination group and the
destination one applied mark per source group. This is group state; it does
not move with a vshard, and it grows with the number of groups, not keys.

**Delivery.** The source leader sends entries in order with a bounded window
and resends until they are acknowledged. The destination takes an entry only
if its sequence is the applied mark plus one. A lower one is a duplicate and
is acknowledged again; a higher one is a gap and waits. The destination
acknowledges with its applied mark, the source records the mark in its own
log (`DeliveryAck`) and drops entries up to it. A new source leader resends
every pending stream from its oldest kept entry, and a destination that sees
a gap asks the source to resume from its mark. Each stream is therefore
delivered in order and applied once across crashes, leader changes and moves.

A destination that refused two tries in a row, or did not answer them, gets no
entries until it takes some again: every second (after a refusal every 50 ms) a
frame without entries asks it. Its leader answers with its mark, unless entries
of the stream still wait there or its load holds deliveries back, and then the
whole window goes out. So a DC that is away costs a small frame per stream and
second, and no disk read.

**Epochs.** A source that lost its last sync window (periodic sync) numbers
its next entries again from the end of its shorter log. Entries go out only
once durable (above), so no destination's mark counts a lost entry; a
restored group (below) is behind its destinations' marks the same way, and
they would take its new entries for duplicates. So each new leader
starts a source epoch (its term, `StreamEpoch::Start`) in front of the
first batch raft takes from it, before anything it sequences, and a restored
group starts one when it takes over. Epochs are ordered by group, then by term
(`SourceEpoch`; a group that was never restored counts as 0). Each stream records its last sequence as the
epoch's base (a stream made later starts at base 0) and keeps the bases of the
epochs its destination has not acknowledged (at most 64), behind the epoch it
last acknowledged, with the acknowledged mark as that epoch's base. Frames carry the
epoch and those bases; acknowledgements and resumes carry the destination's
epoch, and the source takes only those of its current epoch. A destination
takes entries of only the epoch its stream rebased into: a frame of an older
one is dropped, and one of a newer one makes it propose `StreamEpoch::Rebase`
first, which uses the rescue rule above where applicable. Otherwise it
lowers the mark to the base of the first epoch after its own if
the mark is above it (with no epoch kept, to the source's recorded mark: the
destination acknowledged the source's current epoch), drops bounced entries
above the new mark and asks the source to resume there. Without a loss the
mark is never above the base, so nothing changes; after one, the renumbered
entries apply once, and the lost ones applied before stay applied.
A leader that is not gated starts no epochs but those of a restore.

A destination can lose its window too. In periodic mode its leader
acknowledges a mark only once a quorum holds on disk the log up to where
the state was when the acknowledgement was asked for, with the mark the
stream had there (an acknowledgement of an epoch the stream left since is
dropped). So the source still holds every entry of a lost window, sends it
again, and each applies once. Every frame carries the source's recorded mark
(in periodic mode the newest whose `DeliveryAck` a quorum of the source holds
on disk). A destination whose mark is still below it (a restored one, below)
proposes `StreamEpoch::Raise` to that mark before taking anything, then
asks the source to resume there: the entries up to the source's mark were
applied before and the source cannot send them again.

A destination that lost a window may also be back at an epoch older than
the one it acknowledged, its mark counting the old numbering. It then
rebases to the acknowledged mark, kept as that epoch's base (or carried as
the recorded mark while that epoch is the source's current one), and
raises to the recorded mark. That is exact: the destination's mark only
ever went down to bases after its old epoch, so the acknowledged mark is at
least the old mark or the point where the old and the new numbering part;
entries above it are new to the destination, and the source holds every
one it did not drop. A restored group is such a destination (below).

**Bounces.** A destination consumes a sequence without applying it when the
key is not served there, its unit is frozen, or the entry was prepared while
the key was not served. Bounced entries go back in every acknowledgement
until a frame names a recorded mark past them, so a lost ack loses nothing,
and neither does a source that loses the record with its sync window: it
names a mark only once that cannot happen. The destination keeps a bounced
entry for 10 minutes more, at most 1,024 on a stream: a source restored from a
snapshot older than the record has the entry on its stream again, at a sequence
consumed here, and no other copy. It names its lower mark, and gets the entry
back. The entry goes with the first frame of the source after those 10 minutes,
not by time alone: a source that is silent may be lost, and restored only days
later. One acknowledgement holds at most
4 MiB of them; its mark then stops before the first one left out, and the next
one, after the source named that mark, goes on from there. The key is
then blocked on that stream: every later entry for it bounces too, until one
marked `unblocks` arrives. No entry overtakes one that bounced. A key that
left stays blocked too, for 7 days after its last bounce: it may come back
while entries sent before the bounce was heard of are still on their way. The
first entry to a key that came back sooner may thus bounce once more.

A key may move to another DC while entries for it are on their way to its old
home or held for it. The source knows where each key's latest entry is
(`Streams::pending`), and until that is consumed a new one follows it there,
whichever DC it was written for: the old home bounces both, and they go to the
new home in order. While the old home cannot be reached, both wait for it.

**Held entries.** The source holds bounced entries, in order, under their key
or vshard, with later entries for that key behind them. Every second, and at
once on a map change, the leader proposes `Requeue` for held keys whose group
now serves them; the first per key goes out marked `unblocks`. One `Requeue`
moves at most 4,096 entries, so a data centre that comes back after hours
stops no loop: what it leaves keeps its place, behind an entry that bounces
again and before new ones, and the next one follows once it applied.

Entries for one key arrive in the order they were made, whatever they waited
for. What is on a stream is older than what is held for the key or its vshard,
and that is older than what is in the queue of its DC (below). To keep it so, an
entry that leaves a list goes on a stream or behind a later list; one that
cannot go yet returns to its place in front, and one that bounced goes in front
too. A key's entries are held for one DC at a time and in one list: its own,
begun by a bounce while its vshard has none, else its vshard's. If the key moved
home, the first entry that bounces takes the held ones along; if some of those
may be on disk it stays with them instead, and bounces until they are back. One
that bounces later follows the others, wherever the key lives by then. A list
whose first entry has an older one of its key on the way to another group (the
vshard moved) waits until that one is consumed. Entries of different source keys
have no such order while some of them wait for the old group of their unit.

The table of other DCs' groups is in process memory, so while a DC is away no
group is known for an entry to it. The first 1,024 (a sixteenth of the RAM cap
below) wait under their vshards, so that the leader asks for the owners of
those; all after them wait in one queue for the DC, which can then leave RAM in
long records. Once the owners of the first are known the queue follows, each
entry to the group the leader finds for its vshard. New entries for the DC go
behind the queue until it is empty.

In a move, entries already sequenced stay on the old group's stream, and the new
group holds the unit's new entries until the old group answers `Drained`. Its leader
answers as it does a read, under its lease or after a ReadIndex round: one
replaced while it was paused may not know that the unit ever came. Only a
group serving the unit requeues them, so it refuses to freeze the unit (or a
vshard holding it) while they wait: the move aborts and is tried again later.
Frozen then, the entries would wait for ever, and so would the unit's next
group, for this one to be drained.

**Spill and limits.** A group keeps `outbox_ram_cap` (16,384) outbox entries in
RAM, whatever their destinations, sequenced and held ones together: a DC that is
away for a day fills the disk and not the memory. Past it the next `Slice` moves
the longest lists into the warm segment until half the cap is left, about 8,192
entries a slice. The count is replicated state, so every replica writes the same
records. A stream's are read back in order as it drains. The records of held
entries the leader reads once those entries may leave, and proposes them in the
`Requeue` (at most 4,096 entries or about 1 MiB), as a replica's `apply` reads
no disk; a record that is not the key's next any more is ignored. The lists take
turns. If a record cannot be read (damaged, or its segment is not to be had), the
lists of that read are each read for alone, one record a turn, until that works:
it holds up its own list only. While the
group is over its cap no more come back. The entries a bounce just brought back,
and what a `Requeue` left, stay in RAM: they leave first. Of a held entry on
disk only the source key's vshard is counted, so a unit that left the group is
drained once no such entry of its vshard waits. Past `outbox_disk_cap_per_dst` (10
million in all), writes that would send there get `RetryLater`. An overloaded
destination answers `Paused` and the source resends later; a slow one holds
back only its own streams. Marks of a group absent from every map for 7 days
are dropped with `ForgetStreams`; a leader looks for them once an hour.

**Merged sends.** An engine may give items a merge key (`Item::merge_key`)
when a newer item with the same key replaces an older one's whole effect.
When the source leader builds a frame, of the entries for one destination key
with the same merge key only the newest carries its item; the older ones go
in the frame's `skipped` list (wire tag 9 instead of 2; a frame without skips
is unchanged). The state keeps every entry, so nothing replicated changes:
the sequence numbers stay, a resend after a timeout merges again, and a new
leader may send the old items unmerged, which is allowed. The destination
proposes each run of consecutive skipped sequences, in its place among the
entries, as `StreamEpoch::Skip`: apply moves the applied mark over them as for
a delivery (the same order check, the same pruning of recorded bounces) but
calls no engine and bounces nothing. A blocked key stays blocked: the newer
entry bounces in its own place if it must and is held and requeued as usual,
so it still arrives last. An entry marked `unblocks` is never skipped. The
merge is O(entries) per frame with a reused map, and with no keyed entry it
is one `None` per entry and no allocation. Skips count in the leader's
`skipped sends` stat.

## Admission

Every queue is bounded: requests in flight per connection, unapplied bytes and
waiting prepares per group, reads per group. The node refuses work early with
`RetryLater { ms }` rather than letting queues grow, and never exits on
overload. Admission's retry hints are between 5 ms and 1 s.

Two checks gate client writes:

- **Per group.** The predicted wait of a new write is the age of the leader's
  oldest proposed, unapplied batch plus the batch close time. Above
  `admission_budget_ms` (50 ms), or with the group's unapplied bytes or
  prepares at their caps, the write is refused. The age resets as batches
  complete, so a burst does not latch the gate shut.
- **Per engine, standing queue.** For each `admission_interval_ms` (100 ms)
  the engine keeps the shortest decode-to-applied time of the client writes
  completed in it. The least of the last 100 intervals is what a write takes
  with no queue, on these disks and between these members. If even the fastest
  one of an interval took more than `admission_target_ms` (10 ms) longer than
  that, there is a standing queue rather than a
  burst, and the engine refuses one more sixteenth of new client writes, up
  to 15/16, so some writes always pass and give fresh samples. Any other interval
  lowers the share by one sixteenth. A batch
  that waits a whole interval for the engine's own disk or loop raises it too,
  unless other writes passed in less. What waits only for the other voters of
  its group does not count: that group refuses its own writes, and the
  engine's other groups go on. Refused
  writes are every k-th check, spread evenly by a counter, with no
  randomness. A target of 0 turns this off.

**Memory.** Each process has a budget, `memory_mib` (at least 1,024). From 85 %
of it the read cache shrinks; at the budget writes are refused. With a full
pipeline or memory at the budget a leader also holds back inbound deliveries,
unacknowledged, so each source's window fills and it waits by itself.

**A disk that fills up.** A log write without space ends the engine, and the
copies of a group grow alike, so without a limit all of them would end
together. Once a second the helper measures the free share of the disk that
holds the data directory. Below `disk_low_pct` (10 %) its level is `Low`,
below `disk_stop_pct` (5 %) it is `Stop`, on a large disk below 100 and 50
GiB; a level is left a tenth above its mark, so it does not flap. The helper logs an alarm, tells the engine and
records the level in etcd (`space/<node>`), and every engine tells its own to
the engines it has a link to once a second (`PeerMsg::Beat`, which carries
its clock too).

- `Low`: the planner puts nothing new on the engine: no group, no moved
  vshard, no leadership, no read replica. A restore takes an engine at `Low`
  only if none has more room.
- `Stop` on a leader's engine: it hands its groups to a caught-up voter whose
  disk is not at `Stop`, and leads on if there is none.
- A group with fewer voters below `Stop` than a majority takes no new client
  writes (`RetryLater`), and its leader holds back inbound deliveries and
  scheduled sends. Reads go on, and so do the entries that make room:
  snapshots, trims, and a cursor that advances or goes
  (`LeaderEngine::frees_disk`).

Writes go on by themselves within about two seconds of the space coming back:
S3 answers again and the log is trimmed, a file is removed, the disk grows.
One full disk of three stops nothing: its member keeps taking the log until
the disk is really full, and its engine then ends, as a server that died; it
runs again once there is space. An engine without its helper keeps the last
level it was told.

**A slow disk.** A leader applies only what its own log holds on disk, so one
whose disk hangs answers no write, also of those the other voters committed.
Once a committed entry has waited two seconds for the leader's own disk, it
hands the group to a caught-up voter, at most every ten seconds. An engine
where any log write waits a second calls its disk slow (`ALARM`) and tells the
others (`PeerMsg::Beat`); that lasts until a minute after the last such write.
No leader hands over to a slow disk for this, nor when the planner evens the
leaders out (`Admin::TransferLeader` is refused), so with every disk slow the
groups stay where they are instead of going round. The waits are counted in
ticks: a process that stood still did not wait for its disk.

**A helper that is out of touch.** An engine whose helper is gone, or reaches
etcd or its S3 store no more, could lead on: with the members and the map of that
moment, so that deliveries to a group whose copies moved since find nobody, and
without a stored snapshot, so that no member trims its log. A helper in touch
says so every second (`ToEngine::InTouch`; it asks the store something every 30
seconds). An engine that heard nothing of the kind for four minutes says `ALARM`
and tells the others (`PeerMsg::Beat`); after six it hands its groups over as from
a slow disk, only to an engine whose helper is in touch. If etcd or S3 is away for
all, each has said so by then, and nothing moves. If only the path between two
engines is broken, both reach everything else: deliveries between groups led on
the one and the other wait until it is back, and writes that send there are
refused once `outbox_disk_cap_per_dst` is full. The planner names both (their
members in each other's groups get no further), and nothing is lost.

## Members that come, forget and go

**A new voter is a learner first.** `Admin::ChangeMembers` with a voter that
does not hold the log yet adds it as a learner and refuses with "retry"; the
caller repeats `JoinGroup` and the change until it is done. So a new voter
never leaves the group with fewer working voters than before.

**A member that forgot.** Terms and votes are synced in both modes, so only a
log cut at damage, or an engine that joins empty, may have forgotten a vote.
What such a member answers could make two leaders: it may have voted for a new
one, and now confirm the writes of the old one. So its votes are weak, and it
takes nothing from a leader before it asked it (`PeerMsg::MemberAsk`, at most
once per tick) and was answered `Member`. A leader answers once it is sure that
nobody was elected after it: others confirmed a round (or its lease holds)
after the question came, or it was elected in a newer term than the one in
which it first heard the question. From then on the member's term is the
leader's and raft's own rules hold again.

**Leaving.** Nobody tells an engine that it was removed: it may be away then.
One that hears no leader for 10 s (60 s after a join) asks the members the map
names whether it is one. A leader sure as above, with no member change under
way and with no removed member the voters may still need, answers `NotMember`.
Then the engine closes the group and removes its files:

1. a note, the empty file `log/<group>.past-<term>-<last term>-<last index>`;
2. the marker `log/<group>.left`: a start that finds it goes on removing;
3. the helper is asked (`FromEngine::Leaving`) to send S3 what it lacks of the
   whole segments and block files here, which may be the last copies. The files
   stay until it answered `ToEngine::Stored`; other groups do not wait for it;
4. the files, the log last, then the marker.

While this goes on, a create, join or restore of the group is refused with
"retry". The note stays for good. The engine may join the group again, empty,
and an old member that was away since before the group moved on may still count
it as a voter: the note makes it refuse candidates with a log older than what
it held itself, and it does not campaign before it holds that much again. Its
helper fetches the group's files from the start then: the question of step 3
has it forget how far it was.

Files of the group can still come after that: the helper may have been
downloading one for the follower it was. So once a minute an engine looks
through `snap/`, `warm/` and `runs/` for groups it has no log of, and removes
their files the same way (not those of a group with a `.dropped` marker: an operator
keeps those).

### Copies

The planner (`crates/helper/src/planner.rs`) also decides which engine holds
which copy of the groups on engines with `voters = 3`. The rules are a pure function,
`plinth_core::copies::plan`, and the simulator (`--copies`) runs the same one
against real engines. There is one way to move a copy, a step a round:

1. `Add`: an empty member starts on the new engine and joins as a learner;
2. `Swap`: once it has the log, it becomes a voter and the leaving voter goes,
   in one change (`Lead` hands leadership over first if that one leads).

So a group never has fewer good copies than before, and no write waits for the
new one. Copies move for four reasons, in this order:

- **An engine is gone**: it answered nothing for `replace_after_ms` (10 min),
  counted by one planner without a break. If more than one server and more than
  a tenth of them are gone at once, none is replaced and an alarm is raised:
  that is a broken network rather than broken servers. An engine that answers
  but has no member of the group (its disk is new) gets the copy again. A
  member whose engine answers, but that was behind its leader and got no further
  for as long (`copies::Behind`), counts as gone: the other engines do not reach
  it (a closed port, a wrong `engine_peer_addr`), or it cannot write. Only more
  than it ever had counts as a move, and not the times it is away: an engine that
  ends at its first write and is started again, over and over, is neither silent
  nor behind for long at a time. An alarm names its engine, and its copy, also
  one on its way in, goes elsewhere.
- **An operator empties an engine** (`etcdctl put /plinth/drains/<node> ''`, and
  `etcdctl del` to take that back): it gives all its
  copies away and gets none. Refused for an engine that never registered, and
  with one voter per group for one that runs: no copy leaves it by itself.
- **Two voters are on one server**, in a group made that way or by hand: the one
  that does not lead goes to a server without a copy.
- **To even out** (`even_copies`), while nothing else moves: one copy at a time
  goes from the fullest engine to one with at least two fewer, such as a new
  server.

While a vshard moves between groups, the last three leave its groups alone (the
second one not if the engine to be emptied does not answer). The home
move of a key does not count: it may wait for another DC for as long as that is
cut off, and its steps go to whoever leads the group. Only the key's vshard stays
where it is until then, as it cannot be frozen.

The read replicas of a group (`SetReplicas`) leave a read-only engine for the
first two reasons too, a new one first (`replica_changes`). With no engine left
for a new one, those on an emptied engine go all the same: the voters have the
data. Those on a silent one, or that get no further, stay, as that may end.

A group that no engine leads for 5 minutes serves nothing and does not heal by
itself: most of its voters are gone, or the only one is while its helper runs on.
An alarm says how many there are, names one with its voters, and the way out: get
those engines to run, or stop their helpers and wait for the restore, or ask for a
rescue ([Restore](#restore)).

At most 8 copies are on their way at once, one per receiving engine. A copy
goes to the engine with the fewest voters on a server without another copy of
the group, and with room on its disk; among equals to one that shares groups
with the others already.

An operator may change a group's members by hand too. The leader refuses a
change if most of the voters it names did not answer it within the last two
election timeouts, but for those that are still to join: the voters that leave
would commit it, and nobody could commit anything after it. It refuses a
transfer to a silent voter in the same way.

No step depends on what a planner remembers. A learner on an engine that is not
read-only *is* a copy on its way, whoever added it. What a group's members are,
its leader says (`GroupStatus::members`, absent while they change), and the
group's key in etcd follows: a planner that ended between a change and its
record leaves nothing the next one cannot go on with. A learner that nobody
leaves for any more is removed (`Cancel`), and an engine finds out by itself
that it is no member (above).

To balance leaders the planner first tries single transfers and then
pairs. If neither improves the balance, a bounded search can choose up to four transfers
in a chain, or two disjoint pairs between the same
two servers in opposite directions. These moves use the same eligible
voters and must fit within the round's transfer limit. Their combined
effect must reduce the sum of squared leader counts across engines
without increasing it across servers. If only some transfers succeed,
the next round works from the observed counts.

An engine may refuse a step for long: a leadership while its disk is slow, a
copy of a group while it has files of an earlier member. The planner remembers
that for a while (`copies::Refused`: 6 rounds for leaderships, 60 for a copy of
that group, and for any copy on an engine whose member got no further) and asks
others first. If none is left for a group, it is asked again, but after the
groups that others can take. To even out copies or leaders it is not asked at
all meanwhile. A planner that takes over begins with an empty memory, which
costs one more refusal. An engine may also take a leadership and lose it: its
helper does not reach S3, so it cannot load the group, or it ends again and
again. Each time the group serves nothing for a while. If another engine leads a
group within 10 minutes after the planner gave it away, the engine that lost it is
given no other for 6 rounds, for twice as long each time that goes on, up to half
an hour, and an alarm names it.

One damaged log and one engine gone for good at the same time leave a single
good copy. The group then waits `Tune::lost_tail_alone_ms` (10 min) for the
engine that is gone before the damaged member votes in full, and only for a log
at least as long as any it heard of.

### Full groups

A new leader loads its group's state, so a group with more than
`max_group_state_mib` of it gives vshards away, one a round: to the group with
the least state, if that stays under the limit with it, else to a new group.
The leaders tell the state of their groups, not of single vshards. So a vshard
counts for an average one until it was moved once: its new group then grew by its
size, which the planner remembers for as long as it runs. One known to be larger
than the average goes only where its real size fits, or it would come back in the
next round. One that is much larger goes first, also if it is among the hottest,
when it is over the limit itself, and so to be alone, or when all its bytes have
to go anyway; else it stays, as less has to move without it. While no new group
can be made (servers or a store are missing) the vshards that fit elsewhere go,
and it ends alone where it is. A vshard whose move failed waits a round, and the
others have their turn.

### The planner at work

Every helper runs a planner unless its config says `[planner] enabled = false`,
and one at a time works. What only the planner carries out (an engine to be
emptied, a rescue) is refused at once where none is at work: the lock below is
free, or its holder's helper is not registered (`planner::at_work`). A helper
that comes back without a planner lets go of the lock it had.

**The planner lock** (the key `planner`) holds `<node> <number>`, the number
going up at each renewal, with no server's clock in it: one that ran ahead
would hold it long after its end. Another planner takes it over once the
holder's helper is not registered any more, or once it saw the same value for
`lock_ttl_ms`. A planner measures time with its monotonic clock only, and
counts every silence anew when it takes over. One that reaches etcd but, for a
minute, fewer than half of the engines with a helper there is cut off itself: it
says so and lets the lock go, for a minute, and at most once an hour, as the
others may hear no more.

A round logs its lines, one a step, when it ends, also if it ends early because
etcd does not answer. No later round comes back to a step that is done: that a
group was restored without its last writes is told once.

## The helper

Each engine process has a helper process on the same machine, linked over a
loopback control connection. The engine never talks to etcd or S3; the helper
does, and tells the engine what it learned. It keeps the engine's view of the
map, group members and peer addresses current, uploads and verifies snapshot
files, warm segments and move exports, fetches objects, merges snapshot
deltas, builds cold page files, keeps followers' local copies, removes local
files no longer needed and runs vshard moves.

Some files no group's state names, so nothing in it tells when they may go.
Once a minute, whether the engine runs or not, the helper removes them by the
time of their last write:

- a fetched file (`fetch/<request>`) 5 minutes after its download: the engine
  opens it within 4, or moves it to `snap/<group>/`, as soon as it comes if a
  load needs it, and reads on through its handle;
- an unfinished file (`snap/<group>/*.tmp`, `move/*.tmp`) after 10 minutes. The
  engine writes one without a pause and removes it itself if the write fails or
  the leadership ends, so what is left is a crash's;
- a move's export (`move/<unit>.exp`) after an hour. Only its upload reads it,
  every later reader takes S3's copy, and a mover that still waits by then asks
  for a new one.

It sends the members of every DC's groups into one table in the engine,
which is safe because group ids hold their DC. A group found in a DC's etcd
outside that DC's range is not sent (it could share an id with another
DC's group, whose members it would replace): the helper logs an alarm once
and an operator removes it.

A node id belongs to one disk (`crates/helper/src/disk.rs`). The helper gives
the data directory a random id at its first start, once the engine holds its lock
there (a wrong directory would take the node's place), and records it in etcd under
the node; on any other directory it does not start, and an engine without its
helper is given no groups. Raft counts a voter by what it acknowledged and
voted before, so a member that lost its disk must come back as a new one.

The engine keeps every upload pending until it is verified and resends it
after a helper reconnect. It also resends it on its own timer (10 s, doubling
up to 2 min), as the helper refuses an upload while its
queue is full, a failed job ends without an answer and an answer is dropped
when the link's backlog is full; the helper skips one already queued or
running for the same store and key. Either way at most 256 go out a tick: what
piles up in a long outage of S3 is more than a connection may have unsent. A leader with learners in another DC keeps sending an
upload verified in its DC until another DC verified it too, or until the log is
trimmed past it. Fetches and segment lookups are asked again the same
way; the helper runs one request at a time. Pending uploads live in
RAM, so a leader that restored from its own snapshot S announces again
every closed local segment from its log's first index up to S before it
serves, and tracks each for trims: replay rewrites only the segments after
S, and an earlier process may have closed those below it unverified (its
snapshots then not uploaded either). One of them found without a valid
trailer is damaged, not left open: it is kept and announced too, and healed
once S3 has another member's copy. While no descriptor is free to list or
open them it asks again and does not serve. Below the first index all were
verified before the trim; a snapshot fetched from S3 was uploaded only
after the segments below it were. The helper's decisions are
IO-free code, with etcd and S3 behind traits (`Coord`, `ObjectStore`), which
is what lets the simulator run a fake helper against a simulated S3.

### Damaged files

Every read of a segment, block file or snapshot checks the records it got. A
read that the disk fails, or a record that fails its check, never answers a
request: the request is asked again, and the engine names the file to its helper
(`FromEngine::Damaged`; the same file at most every 10 s, at most 64 files in
that time). A request may read in several rounds and look at a record only in a
later one, so the files of all its rounds are named. A block file that ends too
early is named too. The helper then reads the whole file. If it is damaged, the first
intact copy in S3 takes its place, and the engine drops what it kept of the
old one. A base that was merged for a fetch, and so is not stored, is merged
again from the chain. An upload that fails on its local file, and a merge, a key
scan or a reindex that fails, have the files they read checked the same way. A
damaged snapshot is never uploaded, as nothing there is overwritten.

A merged file carries some records over as they are. Each is checked first
(`EngineFiles::build`): the new file's own checksum would cover up damage, and
every member would take the file as good.

With no copy in S3 the file is one that never got there, or one S3 lost:

- The engine is told (`ToEngine::NotHealed`), logs an `ALARM` and hands
  leadership over. The log is trimmed only past files S3 has, so the next leader
  writes the file again from its own log, byte for byte.
- The helpers of the group's voters are asked to send S3 what it lacks of the
  files they hold whole (`AdminRequest::StoreAgain`), at most every 30 s for a
  group. The same happens when a fetch or a reindex finds that S3 lacks a file,
  which may be another group's: then that group's helpers are asked. Each helper
  lists what S3 holds once and uploads only what is missing, to each store on
  its own.
- A store can lose files that nobody asks for before a restore does, and a group
  that takes no writes sends it nothing any more. So each member's helper compares
  once an hour, for each of its groups and each store on its own, the files it
  has with those the store lists, and sends what is missing. That is one listing
  for each kind of file, which skips what is not here. Left out are files
  younger than an hour, whose upload may still run, snapshots below the store's
  first base and side parts whose time is over, which the store deleted, and a
  segment that no local snapshot covers, which may still be written. A base
  that was merged for a restore goes too: with it the store has a whole
  snapshot whatever it lost of the chain. If the
  store had one of the missing files an hour before, the helper logs an `ALARM`
  with their number. Only what a member still has can be sent: segments that
  left every member's window may be gone from that store too, and have to be
  copied from the other store by hand.
- A download whose bytes do not match the CRC in the object's metadata names the
  object in that request, at most every 30 s for each. A helper that holds the
  same file whole reads the object back and, if it is damaged, replaces it.
  Meanwhile a follower's mirror passes over it, and a leader that needs a
  snapshot takes the next whole base. Damage that nobody reads is not looked
  for: a member removes an old segment once the object's length and metadata
  match its own.
- A member that is about to remove a block file nobody keeps asks every store
  for it first, and stores its copy again where it is not: a unit that moved to
  another group may still refer to the file. An engine that left a group does
  the same with every segment and block file it held.
- A side part is needed for 8 days: all side-state entries by then have been
  acknowledged or have expired. A restore whose snapshot is older takes a missing part as empty. Of
  a younger one the part was lost: the members are asked for it, and a leader
  takes a newer snapshot if there is one, or its log from the start if it has
  all of it. A snapshot whose part is lost is not stored again.
- If no member has it either, it is gone. A read that needs it, and a feed
  reader that comes to it, are answered "retry later" and the `ALARM` repeats:
  no one is told that the data does not exist.

Damage in a snapshot that the RAM cache reads units from ends the engine, as the
unit is part of the state: its next start refuses the damaged chain and takes
the base from S3. Two cases are left to the operator. One is a group of one
voter whose file is damaged before S3 has it. Its writes go on, its log is not trimmed
meanwhile and the `ALARM` repeats. Stop the engine, remove `snap/<group>` and
start it: the state comes from S3 and the log, which writes the file again.
The other is a side part that S3 and every member lost within its 8 days: the
group is not loaded, or restored, without its side state, and the
`ALARM` repeats. To give the side state up, store an empty object as
`<dc>/<group>/sec/<index>-<log time in ms>` (20 digits each) with the metadata
`plinth-len=0` and `plinth-crc32c=0`.

## Testing

**Deterministic simulator.** A whole cluster runs in one thread: engine
processes in one or more DCs against a simulated clock, disk and network,
with a fake helper per node that plays the helper's side (the map, group
members, a simulated S3, moves). Simulated clients run the engine's workload
with retries while vshards move and members leave and rejoin.
Faults include process crashes and power losses of one or two nodes at once,
cut-off nodes, broken links, slow nodes, full disks, wrong wall clocks and
crashed movers.
`sync_on_commit` is drawn per seed. Every random choice comes from one seed,
so a failing run replays exactly.

The fake disk is strict on purpose. A power loss keeps a random prefix of the
unsynced writes and may tear the last one; a process crash keeps everything.
File creates, renames and removals are durable only after a directory sync,
and operations land when they complete, in any order, as io_uring may run
them.

After a run, checkers judge the recorded history: the harness's own (no
committed write lost, no vshard active in two groups) and the engine's
(`SimEngine::check`).
The `plinth-sim` command (crates/simrun) sweeps seeds over the kv test
engine through `Node`, one line per seed, and exits non-zero if any fails.

**Crash points.** Every durable step has a name: log creates, appends, syncs,
directory syncs and trims; snapshot and side-part writes, syncs and installs;
warm segment appends, closes and removals; move exports; the helper's S3
actions and removals; and each admin step once the group applied it. A run
armed with crash points crashes the node, by process crash or power loss, the
nth time a point is reached, right after its effect lands and before anyone
learns of it. A durable disk operation that no point names fails the registry
test. The engine has no hook for this, so a crash point costs nothing outside
the simulator.
The restore's own steps are tested at their crash points in the engine
tests: a `RestoreGroup` crashed before or after its log's first write, and a
`DropGroup` crashed after its marker, each finish when started and asked
again.

**Fuzzing.** Every decoder that reads bytes from disk or the network has a
cargo-fuzz target: log records and file names, client and peer framing, feed
records and the `ReadFeed` and `FeedInfo` answers,
admin frames, the S3 objects and etcd values the helper reads, and the
config. Snapshot and warm segment decoders are fuzzed through an engine.
