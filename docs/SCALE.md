# plinth: many DCs

How plinth runs with up to 65,535 DCs. The pattern is the standard one:
service discovery plus a gateway. A DC is a bounded cluster with its own
etcd, map and helpers; the system grows by adding DCs. Nothing a process
holds grows with the number of DCs unless it is a cache capped by
`memory_mib`.

## Ids

- `DcId` is u16: DC ids are 1 to 65,535. 0 is no DC.
- `GroupId` is u64: `dc << 48 | n`, with `n` from 1 to 2^48 - 1. 0 is no
  group. A group id names its DC (`GroupId::dc`), so no lookup is needed
  to find it.
- There is one format. Wire frames, log commands, snapshots, file names and
  S3 keys all carry the u64; nothing older is read.

## Discovery

One small global etcd, separate from every DC's etcd, holds one key per DC:

```
<root>/dc/<dc id>  ->  { front doors, S3 store, feed relay }
```

- A DC registers itself by compare-and-swap: create if absent, or replace
  only the value it read. Two DCs can never claim one id.
- A process reads an entry the first time it contacts that DC and caches
  it. The cache is capped by `memory_mib`; a full cache drops its least
  recently used entry. An entry is read again when every address in it
  fails.
- If discovery is down, only a first contact with an unknown DC, and the
  creation of a DC, wait. Every DC already in the cache keeps working.
- There is no static list of other DCs in any config.

## The front door

A process holds the map and members of its own DC only. It never holds
another DC's map.

- Anything bound for another DC (delivery frames, home moves) is sent to
  any front-door node of that DC, taken from its discovery entry.
- Every node of a DC is a front door, so there is no single machine. A
  sender that loses its front door picks another one and resends.
- The front door routes each frame with its own DC's map to the leader of
  the group that serves the frame's vshard. It forwards in memory and
  writes nothing to disk. Frames for one group are sent together.
- A process links only to the DCs it is talking to. A link closes when idle,
  and the number of links is capped by `memory_mib`.

## Cross-DC streams

The source cannot name the destination group, because it has no map of the
destination DC. So a cross-DC stream does not end at a group.

- **Identity.** A cross-DC stream runs from one source group to one
  destination DC. The source numbers its entries, as every stream does. The
  source holds one stream per DC it sends to, so its state is bounded by the
  DCs it talks to, not by their groups.
- **Order per vshard.** All entries for one destination vshard reach one
  group at a time, because the vshard has one owner. When the source builds
  a frame, each entry carries `prev`: the sequence of the previous entry
  of the stream for the same destination vshard that is not yet
  acknowledged, or 0 if there is none. `prev` is worked out at send time
  from the pending entries, so it is never stored.
- **Marks.** The receiver keeps, per (source group, vshard), the highest
  sequence it consumed. It takes an entry only if `prev <= mark < seq`. A
  lower `seq` is a duplicate and is acknowledged again. A `prev` above the
  mark is a gap: the entry is dropped and the source resends it. So each
  vshard's entries apply once, in order, whatever path or front door they
  took.
- **Marks are units.** A mark is stored as a unit of a reserved key kind
  whose key lies in the vshard it counts. It therefore moves with the vshard,
  and a move inside the destination DC needs no handshake with the source.
  The RAM cache can evict mark units like any other unit, so marks cost
  RAM only while their streams are busy. The first frame of an idle stream
  may cost one disk read.
- **Acknowledgements** name the vshards they cover: (vshard, mark). The
  source drops every pending entry for that vshard up to the mark. The
  stream's acknowledged prefix advances over entries that are
  acknowledged.
- **Lost windows.** Sequences compare as (source epoch, number). A source
  that lost its sync window starts a new epoch, so its renumbered entries
  are newer than anything a receiver holds. A receiver that lost its window
  has marks below entries the source already dropped. The source's next
  entry for that vshard has `prev = 0`, so it is taken; the lost entries
  went with the receiver's window.
- **Moves and bounces.** A frozen or unknown vshard leaves the entry
  unconsumed (`Paused`), and the source resends it later, through the front
  door, which then routes it to the vshard's new owner. A key whose home
  moved to another DC bounces as it does today, and is held and requeued
  towards its new DC.
- **Inside a DC** nothing changes: streams run group to group on the DC's
  own map.

## S3 keys

Every object of a group is `<dc>/<group>/<kind>/<index>`, with the DC taken
from the group id. A fetch reads one key, never a search over DCs. The S3
store of another DC comes from its discovery entry, and the S3 clients are a
small LRU cache.

## What goes

- `DCS_MAX`, `DcId::MAX = 255` and the u32 group encodings.
- The helper's `other_dcs` config, its reads and watches of other DCs' maps
  and members, and the engine's maps of other DCs (`Routing.maps` beyond
  its own DC).
- `ForgetStreams` for groups of other DCs (mark units are evicted instead),
  restore retargets of other DCs' groups (the destination DC's front door
  routes to whichever group serves the vshard), and the drain handshake for
  cross-DC streams.

## Memory

Each per-DC cache (discovery entries, links, S3 clients, cross-DC streams)
is counted in the process's own RAM report and capped by its share of
`memory_mib`. The test: one process talking to 10, 1,000 and 10,000
simulated DCs stays within 2 % of a 1 GB `memory_mib`, by that report.
