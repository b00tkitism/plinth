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

One small global etcd, separate from every DC's etcd, holds one key per DC.
The helper reaches it through the `Coord` abstraction (`MemCoord` in the
simulator):

```
<root>/dc/<dc id>  ->  { front doors (node id, address), S3 store, feed relay }
```

- A DC's entry is created and changed by compare-and-swap: create if
  absent, or replace only the value just read. Two DCs never claim one id.
- The engine asks its helper for a DC's entry the first time it needs that
  DC (`FromEngine::Discover`), and again when every front door in it
  failed. The helper answers from its cache (`ToEngine::Dc`) or reads the
  global etcd. Both caches are capped by `memory_mib`, drop their least
  recently used entry when full, and are counted in the RAM report.
- If discovery is down, only a first contact with an unknown DC, and the
  creation of a DC, wait. Every DC already cached keeps working.
- There is no list of other DCs in any config (`other_dcs` is gone).

## Own DC only

A process holds the map, members and addresses of its own DC only, and
watches only its own DC's etcd. Nothing of another DC is watched.

## The front door

Every node of a DC is a front door, so there is no single machine.

- **Locate.** A frame needs a destination group. For a vshard of another
  DC the leader asks a front door of that DC (`PeerMsg::Locate`, the
  vshards in question). The front door answers from its own map
  (`PeerMsg::Located`: vshard, group, entry epoch). It writes nothing.
  The first `Locate` goes as soon as an entry for an unknown vshard is
  held (right after the batch that held it applies), never on a timer, so
  first contact costs one WAN round trip. One without an answer is sent
  again after 200 ms, doubling up to 5 s, to the next front door; a full
  round of doors without an answer also reads the DC's entry again.
- **Forward.** A frame for a group of another DC whose leader the sender
  does not know goes to a front door. The front door forwards it in
  memory (`PeerMsg::Forward`, naming the origin node and its address) to
  the leader of that group by its own members, at most
  `FORWARD_HOPS_MAX` (2) hops: a member that does not lead passes it on
  to the leader it knows. Nothing is written to disk. Two kinds of frame
  are forwarded: `Deliveries` and `DrainQuery` (the new home of a key
  that moved in from another DC asks its old group whether every entry
  for it was delivered; until then the key's entries are held). A
  delivery frame that finds no leader is answered `NotHere`; a drain
  question is dropped and asked again on the asker's next round. A front
  door that does not answer is replaced by the next one of the entry;
  when none answers, the entry is read again.
- **Replies go direct.** The destination answers the origin node itself
  (`Ack`, `NotHere`, `Paused`, `Resume`, `Drained`): the forwarded frame and every
  `Hello` carry the sender's address. The source learns the leader from
  the answer and sends the next frames straight to it.

## Learned groups

- Per vshard of another DC the process uses, a leader keeps one entry
  (DC, vshard) -> (group, entry epoch), about 16 B, and per such group the
  node that led it last. Both tables are capped by `memory_mib` and evict
  an entry by second chance (in a fixed order, so the simulator replays):
  the hand drops the first entry not used since it last passed, O(1)
  amortized and with no allocation once full.
- A miss holds the entries (as today when the map names no group) and
  sends a `Locate`; the answer fills the entry and requeues the held
  entries at once. An evicted entry costs one `Locate` again; an evicted
  leader one forwarded frame.
- Entries only move forward: an answer with an older epoch is ignored.
- **Moved bounces.** A destination that no longer serves a vshard bounces
  its entries as today, and its `Ack` names, from its own map, the group
  that serves each bounced vshard now (`owners`). The source updates that
  one entry before the bounce is requeued, so the requeue goes to the new
  group. (`Ack.moved` stays what it is: a key whose home moved to another
  DC.)
- **Streams stay as today.** A stream runs group to group, with its marks,
  epochs, windows and acknowledgements. Exactly-once does not change; only
  how the source finds the destination group does.

## Links

A process links only to the nodes of other DCs it talks to. A link closes
after 60 s with nothing sent (its address stays; the next send opens it
again), and the number of links to other DCs is capped by `memory_mib`
(16 per MiB, four doors for each DC held: the oldest goes first). While
such links are down, their queues share one cap of 8 KiB per MiB of
`memory_mib` in all (8 MiB with 1 GB): a frame past it is dropped, the
link still opens, and the stream sends the frame again.

## S3 keys

Every object of a group is `<dc>/<group>/<kind>/<index>`, with the DC taken
from the group id. A fetch reads one key, never a search over DCs. The S3
store of another DC comes from its discovery entry, and the S3 clients are a
small LRU cache.

## What goes

- `DCS_MAX`, `DcId::MAX = 255` and the u32 group encodings.
- The helper's `other_dcs` config and its views of other DCs.
- In the engine: other DCs' maps (`Routing.maps` holds this DC only), and
  members and leader guesses of other DCs' groups. `ToEngine::Map`,
  `MapChanges` and `Members` carry this DC only.
- Per-vshard marks for cross-DC streams (the earlier design): streams stay
  group to group.

## Open

- Inbound marks of source groups of other DCs are replicated state, not a
  cache. `ForgetStreams` forgets only groups of this DC (no other DC's
  group list is known); a group of another DC that goes away needs its own
  signal to be forgotten.
- A 1-voter group of another DC restored as another group: the source
  learns it from the destination's front door (`Restored`) instead of
  that DC's map.

## Memory

Each per-DC cache (discovery entries, learned groups and leaders, links,
S3 clients) is counted in the process's own RAM report and capped by its share of
`memory_mib`. The test: one process talking to 10, 1,000 and 10,000
simulated DCs stays within 2 % of a 1 GB `memory_mib`, by that report.
