# Writing an engine

An engine is one Rust type that implements a handful of traits. The core is
generic over it, so the binary contains one copy of the core specialised for
that engine. `crates/kvtest` is a complete engine (gets, versioned puts and
transfers between keys through the outbox) and is short enough to read next to
this page. Every rule below is visible in it.

## The traits

| Trait | Crate | What it covers |
|---|---|---|
| `Engine` | plinth-core | Request, reply, command and item types; `route`, `cost`, `reply_class`, `kind_name` |
| `Unit` | plinth-state (`store`) | One key's state: encoding, RAM size, move status and epoch, cold-file refs, derived sets |
| `ItemCodec` | plinth-state (`codec`) | Encoding of the outbox item |
| `ShellEngine` | plinth-state (`hooks`) | The state's half: `apply_cmd`, slices, the snapshot side part, restore and import hooks |
| `LeaderEngine` | plinth-state (`hooks`) | Leader-only work: `prepare`, `query`, deliveries, timers, the read cache, cold jobs |
| `EngineFiles` | plinth-core | Static file code the helper runs: page builds, file checks, export file lists, side-part checks |

A type that implements `LeaderEngine`, with wire codecs for its request,
reply, command, item and push types, is a `NodeEngine` by a blanket impl. The
engine's binary's `main` just returns `plinth_runtime::main::<MyEngine>()`.

The engine's `Request` must implement `ClientRequest` and its `Cmd` must
implement `LogCmd`: the core's own requests (subscriptions, change-stream
reads) and commands (`Slice`, moves, cursors, `SetGroupTune`, `Requeue`,
`ForgetStreams`, `StreamEpoch`) ride inside the engine's enums under frozen tags. kvtest's
`KvRequest::Core` and `KvCmd::Core` show the shape. The shell applies core
commands itself; the engine only sees its own. The engine's own requests
and commands must not use the core's tags: requests 13, 26, 27 and 240 to 243
(`CoreRequest::READ_LOG` and the constants next to it), commands 11, 12, 13,
19, 20, 32 and 240 (`CoreCmd::SLICE` and the constants next to it). A core
tag is decoded as the core's.

## The write path

```
request -> route, cost            (any node, O(1))
        -> admission
        -> LeaderEngine::prepare  (leader) -> Prepared::Command | Reply | NeedRead
        -> dest_keys, outbox_check
        -> batch, raft, commit at 2 of 3 (1 of 1 with voters = 1)
        -> ShellEngine::apply_cmd (the state) -> reply, unit changes, outbox items
```

`prepare` sees the leader's state and may answer from it (`Prepared::Reply`),
ask for disk reads first (`NeedRead`, continued in `prepare_continue` with the
bytes), or return a command to propose. An answer from the state is given as a
read is: once the read lease or a ReadIndex round shows that no other leader
changed the state since, and `RetryLater` instead while a follower may already
serve entries the state lacks. Facts `prepare` read can go stale
before the command applies, so `apply_cmd` checks again. If it refuses for
that reason, `retry_request` hands the leader the request to prepare again.

`apply_cmd(sh, ctx, cmd, fx)` gets the shell (`Shell<E>`: units, vshards,
outbox, `group_tune`), the command's place in the log (`Ctx { index, term,
time, pos }`) and the effects buffer, and returns the command's reply.

### What apply must guarantee

Only the leader keeps live state, but a new leader rebuilds it by replaying
the log from a snapshot, so applying the same log must give the same result
everywhere and every time: the same units, replies, outbox items and warm
segment bytes.

- **No clock.** Use `ctx.time`, the batch time the leader stamped, which never
  goes back.
- **No I/O.** Anything on disk was read by `prepare` and travels in the command.
- **No randomness**, and no hash-order iteration that changes output.
- **No node config.** Settings that affect state come from `sh.group_tune`,
  set by `SetGroupTune`. `sh.tune` is the node's config and must never change
  state, replies or segment bytes.
- **Every unit change goes through the map**: `sh.units.slot(k)` then `edit`,
  or `sh.units.edit`, `edit_cold`, `insert`, `remove`. That is what makes
  copy-on-write snapshots, delta dirty marks and cold-file liveness correct.
  Never keep a side copy of a unit.
- **A change of file references is an `edit_cold`.** `edit` does not count
  what `Unit::cold_refs` reports, so a file that only an `edit` gave to a unit
  is taken for dead and removed from every disk. A debug build panics there.
- **A refusal should change nothing.** kvtest checks before it edits.

## The read path

A client read reaches `LeaderEngine::read` once the leader's read index is
applied. It answers from the engine's read cache (`ReadStep::Hit`) or asks the
node to run `query` (`ReadStep::Ask`), which may need disk reads and continues
in `query_continue`. kvtest has no cache (`Cache = ()`) and always asks.

## Hot-path rules

`route`, `cost`, `reply_class`, `write_dests`, `cmd_bytes`, `prepare`,
`query`, `read`, `apply_cmd` and `cache_on_event` run for every request or
command.

- **Static dispatch.** `State<E>` and `Node<E>` are concrete generic types.
  Do not introduce trait objects on these paths. Hooks are associated
  functions; put `#[inline]` on impls the core calls across crates.
- **No allocation.** `route` and `cost` read a field and return `Copy`
  values. `Prepared` and `ReadStep` are returned by value; continuations are
  held by value. Effects go into the buffers in `fx`, which the leader clears
  and reuses. `Item::heap_bytes` and `Item::queue_bytes` must be O(1); keep
  `Unit::ram` cheap too (kvtest returns a constant).
- **Measure.** The runtime's `alloc-count` feature counts heap allocations
  in the stats lines; a hot-path change should not add any per operation.

## Blank units

The shell creates units the engine never wrote: a move, a freeze or an import
can stage a blank one. So `sh.units.get(k).is_some()` does not mean the key
exists. Keep your own mark. In kvtest a key exists once its version is
non-zero:

```rust
// The first put creates the key (a blank unit a move or freeze made
// does not count).
if u.version == 0 {
    u.balance = INITIAL_BALANCE;
}
```

A first write to a blank unit creates the key. A delivery to a blank unit is
a delivery to a missing key. `Unit::created()` must return such a blank
value, and `Unit::is_blank()` must be true only for a unit that holds nothing
at all: the shell uses it to tell whether an import would overwrite real
state.

## Inbound deliveries

The shell does the bookkeeping for every inbound stream: the applied mark, the
blocked keys, the bounced list and its pruning, `fx.applied`, and refusing a
stream meant for another group or a gap. The engine's delivery command calls
`Shell::apply_inbound` with a closure that gets one entry and returns
`Some(reply)` if the engine took it or `None` if it bounced:

```rust
let take_it = |sh: &mut Shell<Kv>, e: &StreamEntry<KvItem>, fx: &mut Effects<Kv>| {
    (!unresolved && writable(sh, e.key)).then(|| take(sh, stream, e.key, &e.item, fx))
};
sh.apply_inbound(stream, entry.seq, acked, std::iter::once(&entry), fx, take_it)
```

- Bounce when the key is not served or writable here, or when the entry was
  prepared while it was not (`unresolved`). A bounce must change nothing.
- Otherwise take it, whatever its payload. Refusing one bad entry would stall
  its stream for ever.
- The command's reply is the last taken entry's, or the engine's plain done
  reply if none was taken.
- Never change the stream state (`outbox.streams.inbound`) from the engine.

**Acknowledgements.** `Cmd` must convert from `DeliveryAck<Item>` (and from
`IndexMerge`), and the engine's apply must hand an ack to
`sh.outbox.ack(stream, epoch, applied, bounced, moved_home)`, as kvtest's `KvCmd::Ack`
arm does. That is what drains the source's outbox and holds bounced entries
again. `LogCmd::delivery` must name the stream span of a delivery command, so
the node can judge it by the applied mark.

`prepare_delivery` judges an entry on the destination leader before it is
proposed: `Duplicate`, `Gap`, `NotHere`, `Later` (still loading) or a command.
`deliver_cmd` may fold consecutive entries of one stream into one command when
they need nothing from the state; kvtest declines and sends every entry
through `prepare_delivery`. The node never hands it an entry across a
skipped sequence (below), but checking the sequence yourself costs nothing.

**Merged sends.** `Item::merge_key` (default `None`) marks items of which
only the newest counts: a notice whose newer one replaces the older one's
whole effect. When the source leader builds a frame, of the entries for the
same key with the same `Some(merge_key)` only the newest carries its item;
the older ones go as skipped sequences, which the destination consumes with
`StreamEpoch::Skip` without calling the engine. So:

- Return a key only for items that a newer one with the same key fully
  replaces, including when the newer one bounces and arrives later (it is
  held and requeued like any entry).
- Expect every one of them anyway: a merge is not replicated, and a frame
  sent again after a timeout or a leader change may carry them all.
- An entry marked `unblocks` is never skipped.
- Keep it O(1) and allocation-free: it runs for every entry of every frame.
  A frame with no keyed entry costs one `None` per entry and nothing else.

kvtest's `KvItem::Stamp` (set an existing key's value) has one merge key for
all stamps.

## Snapshot side parts

An engine may write a side part with each snapshot (`side_begin`,
`side_next`). The shell frames it and checks its place: it comes once, after
the chain it names, with a matching end. The engine only decodes:
`side_tag` classifies a record as `Header`, `Body` or `End`, `side_header`
returns the group and snapshot index, `side_end` the index and the number of
body records, and `side_restore` restores one body record. `side_drop` forgets
a part whose snapshot was aborted. `EngineFiles::verify_side` checks a whole
part in the helper. kvtest writes a header and an end and nothing between.

## Cross-key operations: claim and reply

There are no transactions across keys. An operation on two keys is two
commands linked by the outbox: the first key's command changes its own unit
and enqueues an item for the second key; the second key's group applies it and,
if it must answer, enqueues an item back.

```rust
// Key A, in apply: debit and send the credit.
sh.units.edit(bkey(from), |u| u.balance -= amount);
let item = KvItem::Credit { from: KeyAt { key: from, dc: sh.dc }, amount };
sh.outbox.enqueue(from, to, group, item, &mut fx.outbox);
```

The destination group comes from `dest_keys`, which the leader calls before
proposing to fill in `group` from its map, so apply never reads the map. An
item enqueued with `group: None` is held until the map names the key's group.

On the other side, kvtest's `take` adds a credit to an existing key, or sends a
`Refund` back when the key does not exist. A reply to the sender goes to the
group the item came from, `Some(stream.src_group)`; if the sender's key moved
since, the bounce on that stream carries the reply on to its new home.

The same pattern gives a unique claim: the claiming key sends a claim item to
the claimed key, whose apply accepts if its unit is blank or already owned by
the claimer, and refuses otherwise; the answer comes back as another item.
Keep three things in mind:

- Each stream is ordered and applied once, but the two halves commit at
  different times. Other requests can see the state between them.
- Make sure answers terminate. kvtest never refunds a refund.
- Bound what one command enqueues; `outbox_check` and `write_dests` let the
  leader refuse a write early when a destination's outbox is full.

## Warm and cold data

An engine whose units are small can keep everything in RAM: `slice_pending`
returns `(false, 0)`, `cold_jobs_due` returns nothing, `warm_floor` returns
the open segment's index, and its `EngineFiles` refuses every build. kvtest
is that, except that it writes a small record of each changed key at the
next slice, for its feed (below).

Otherwise `slice_units` writes each waiting unit's records through the
`SegmentWriter`, in key order, and the unit keeps references to them. Later,
`cold_jobs_due` names units to fold into page files, which the helper builds
with `EngineFiles::build`. `Unit::cold_refs` reports the files a unit refers
to, which drives garbage collection, and `warm_floor` tells the core which
warm segments are still needed. The page format is entirely the engine's.
The apply of an `IndexMerge` puts the new references into each unit with
`sh.units.edit_cold` and calls `sh.units.cold.written(file)` for the job's file,
so a file that no unit took is removed.

### The applied-change feed

An engine may add feed entries to what it writes at a slice, a `Freeze` or
the closing slice before a snapshot: `SegmentWriter::feed(attach, bytes)`,
after the records the entry describes. `bytes` is opaque to plinth;
`attach` names byte ranges (file offset, length) of records already in this
segment, so a reader gets the bytes without the engine copying them. Check
`SegmentWriter::feed_on` first and build nothing when the group's switch
(`GroupTune::feed`) is off. An entry with what it attaches must fit in
`FEED_RECORD_MAX` (1 MiB) or `feed` refuses it (`FeedError::TooLarge`), so
split a large change set into several entries. Build entries only from
replicated state: a replay must write the same bytes. kvtest's
`slice_units` is the worked example.

Readers ask the group's leader with `CoreRequest::ReadFeed` and get each
record with its `(index, term)`; how they follow groups, keep positions
and handle a rewind is in docs/DESIGN.md, from "Feed records" on, under
"Warm and cold tiers".

## Running it in the simulator

Implement `SimEngine` for a marker type. It supplies:

- the types: `Files` (your `EngineFiles`), `Request`, `Reply`, `Error`,
  `Purpose` (workload or final read), `Work` (what the workload remembers
  across clients), `Record` and `Final`;
- the workload: `next_request`, `key_of`, `keys`, and `refused`, which maps a
  refusal to a `Retry` (`NotLeader`, `After(ms)` or `No`);
- recording: `record` per finished operation, `start_final_reads` and
  `final_step` to read every key at the end, and `finish` to order the
  history;
- `check`, which returns the `Violation`s of a finished history;
- for a feed reader (`SimConfig::feed`): `core_request` and `feed_answer`
  to wrap `ReadFeed` and unwrap its answer, `feed_entry` to read one entry
  as a key's state with an order value, and `feed_matches` and
  `feed_untouched` to compare it with the key's final read.

`World::new` takes the config and the real node's constructor for your
engine, and the harness adds faults, crashes, power losses and vshard moves
around your workload. The worked example is `crates/sim/src/kv.rs`, a
test-only module that runs kvtest.
`SimConfig::voters` runs it with one voter per group: there are no member
changes then, and in the periodic sync mode the harness allows the loss of
the last sync window when the voter loses power.

Start `check` with the harness's own checks (`h.lost_commits` and
`check_single_active`), then add the engine's invariants. kvtest's are:

- every key has a final read;
- versions only rise: an operation that started after another ended never
  sees an older version;
- every acknowledged put is visible or overwritten;
- the total balance over all keys is conserved, which only holds if every
  transfer's credit or refund is applied exactly once.

kvtest has no deduplication, so a retried write may apply twice, and its
checkers allow for that. Write yours to match what your engine promises.
