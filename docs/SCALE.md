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
- `NodeId` is u64 in the same layout: `dc << 48 | n`, `n` from 1. A node
  id names its DC (`NodeId::dc`), so two DCs never share one, whatever
  numbers they give their nodes: node 3 of DC 1 and node 3 of DC 2 are two
  nodes with two links. Raft's "none" (0) is in no DC's range.
- Config files (engine and helper) name the node's number inside its DC,
  `node = 3` with `dc = 2`; the process makes it the id. TOML integers
  stop below 2^63, which every id of DC 32,768 and above passes. Discovery
  entries list front doors by number too. A node id outside its DC's
  range is refused wherever one comes in: the engine's config, a helper's
  peer address, a discovery door, a peer in a DC's etcd (alarmed).
- There is one format. Wire frames, log commands, snapshots, file names and
  S3 keys all carry the u64; nothing older is read.

## Discovery

One small global etcd, separate from every DC's etcd, holds one key per DC.
The helper reaches it through the `Coord` abstraction (`MemCoord` in the
simulator):

```
<root>/dc/<dc id>  ->  { front doors (node number, address), S3 store, feed relay }
```

- A DC's entry is created and changed by compare-and-swap: create if
  absent, or replace only the value just read. Two DCs never claim one id.
  The entry says when the helper was started whose S3 store and feed relay it
  names. If helpers of one DC have different ones, those of the helper started
  last stay, and the others log an alarm; so an entry from an older copy of the
  global etcd is replaced by any helper started since.
- The engine asks its helper for a DC's entry the first time it needs that
  DC (`FromEngine::Discover`), and again when every front door in it
  failed. The helper answers from its cache (`ToEngine::Dc`) or reads the
  global etcd. Both caches are capped by `memory_mib`, drop their least
  recently used entry when full, and are counted in the RAM report.
- An answer is used when it arrives: the streams to that DC that found
  no route, the `Locate` for its vshards and the drain questions to its
  groups go out before the next input. With more DCs in use than the
  table holds, a later answer evicts the doors; had they waited for a
  timer, each send would find its DC's doors gone again, for ever.
- If discovery is down, only a first contact with an unknown DC, and the
  creation of a DC, wait. Every DC already cached keeps working.
- There is no list of other DCs in any config.
- The feed relay address (`[discovery] feed_relay`) is the one consumers
  in other DCs connect to: the helper refuses a wildcard address (the
  relay's own `listen = "0.0.0.0:..."`). Consumers read it from the DC's
  entry; plinth has no lookup call for them.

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
  round of doors without an answer also reads the DC's entry again. A
  process has one `Locate` per DC on its way; an answer hands the next to
  the leaders after the asker, in group order, so a leader with steady
  inflow does not take every turn.
- **Forward.** A frame for a group of another DC whose leader the sender
  does not know goes to a front door. The front door forwards it in
  memory (`PeerMsg::Forward`, naming the origin node and its address) to
  the leader of that group by its own members, at most
  `FORWARD_HOPS_MAX` (2) hops: a member that does not lead passes it on
  to the leader its own Raft names (a node outside the group, also one
  removed from it, to its routing target, or to the next member if the link
  to that one is down). Nothing is written to disk.
  Three kinds of frame are forwarded: `Deliveries`, `DrainQuery` (the
  new home of a key that moved in from another DC asks its old group
  whether every entry for it was delivered; until then the key's entries
  are held) and `Standby` (see "Links"). A
  delivery frame that finds no leader is answered `NotHere`; a drain
  question is dropped and asked again on the asker's next round (one for a
  restored group is answered with the restore, see "Restores"). A front
  door that does not answer, or whose frame is refused, is replaced by the
  next one of the entry; after as many unanswered frames as it has doors
  the entry is read again (a refusal is an answer: a group without a leader
  does not make every source read it over and over).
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
  entries at once. The asker requeues every vshard the answer names, from
  the answer itself where the table no longer holds it (a small table
  keeps the last few), so one answer is one round. An evicted entry costs one `Locate` again; an evicted
  leader one forwarded frame.
- Entries only move forward: an answer with an older epoch, or another
  group at the epoch held, is ignored. (A group restored as another keeps
  the map's epoch until the restore's last step: the restore reaches the
  process by itself, see "Restores", and the owner is followed to its
  successor.)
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

A process links only to the nodes of other DCs it talks to, and learns
their addresses from them only: a `Hello`, a forwarded frame, a front door
of a discovery entry (linked when a frame goes to it, not when the entry
arrives: an entry names four doors, and only the one in use needs a
link). A node of this DC is never learned this way (its
address comes from the helper), and the id says which is which.

- A standby (a group's learner in another DC) gets its log from the
  group's leader, whose node holds no address of it. One that hears no
  leader for a second names itself through a front door of the group's DC
  (`PeerMsg::Standby`), every second to the next door: the leader's node
  learns its address, and raft's next heartbeat opens the link. So it also
  finds a new leader. While it follows one it sends none.
- A link closes after `Tune::learned_idle_ms` (60 s) with nothing sent;
  its address stays and the next send opens it again. Sim worlds set it
  to 1.5 s, so closing and opening again is exercised.
- The number of links to other DCs is capped by `memory_mib` (16 per MiB,
  four doors for each DC held): the oldest goes first, with its address,
  but never one whose frames wait for its connect (they would be lost: an
  `Ack` to an origin, evicted by the next origin's `Forward`, every time),
  nor one learned since the engine last flushed what it produced (a
  resend through a front door, read together with other origins'
  `Forward`s, is answered at that flush). With every link waiting, a newly
  heard node is not linked; each wait ends with its connect, failed or
  not, or at the flush. A node whose last three connects failed holds no
  place while it connects again: a dead node is evicted with its queue
  rather than keep newcomers out.
- A destination that lost an origin's address before its `Ack` went out
  (the link went while the entries committed) answers the origin's next
  frame: after the origin's timeout it comes through a front door, naming
  the address again, and a duplicate is acknowledged in the same step.
- While such links are down, their queues share one cap of 8 KiB per MiB
  of `memory_mib` in all (8 MiB with 1 GB): a frame past it is dropped,
  the link still opens, and the stream sends the frame again.
- A send to a node of another DC whose address is not held (its link was
  evicted, or it was never learned) is dropped and makes no link, so no
  queue grows outside that cap. The stream's timeout counts it as an
  unanswered frame: the next one goes through a front door, whose answer
  teaches the address again.

## Restores

A 1-voter group G restored as G2 (docs/DESIGN.md, "Restore") is recorded
in its own DC's etcd only, and only its own DC's helpers send
`DropGroup { G, to: G2 }`. Other DCs learn it from the frames that need
it, never from a record of their own, and retarget their streams with
G (`StreamEpoch::Retarget`) before anything moves under G2's name. Nothing
new is replicated: the retarget is the command a restore in the same DC
uses.

- **G2 as a source.** Every `Deliveries` frame G2 sends to another DC
  names the groups it replaces (`restores`: each restore whose chain ends
  at G2, `Routing::restores_into`; a frame of a group that replaced none
  carries an empty list and allocates nothing). The destination's node
  notes them before it looks at the frame (`Routing::learn_restores`, only
  groups of the sender's DC). Its leader holds the frame while its state
  still names G (`Leader::delivery_waits`), proposes the retarget at its
  next step, and takes the entries once it applied: the renamed stream
  keeps G's mark, so what G's destination applied after G's snapshot is
  taken as a duplicate, not applied twice. Every frame carries the list,
  not only the first, so a destination that restarted or changed leader
  before its retarget applied learns it again.
- **G2 as a destination.** A source of another DC still sending to G hears
  `Restored` (a `NotHere` naming the restores) from any node of G's DC
  that gets the frame, direct or through a front door. A front door's
  `Located` and a destination's `Ack.owners` name the restores of the
  groups they name too, so a source never learns G2 as an owner before it
  learned that G2 replaced G (it would open a new stream that G2's adopted
  mark swallows). The source retargets its stream to G (entries made for G
  or G2 are held until then) and sends the same sequences to G2.
- **G2 as an old home.** A group of another DC that asks G whether a key it
  took over is drained hears `Located` naming the restores and no owner. It
  retargets what it holds and asks G2 on its next round.
- A chain of restores (G restored as G2, then G2 as G3) is passed whole:
  every pair whose chain ends at the group named.
- These records of other DCs' restores are held as this DC's are: one
  entry per restore heard of, capped by `memory_mib` (`Caps::leaders`),
  those heard of first dropped first. They are dropped only at the tick,
  after every leader took the pairs learned so far (a chain needs every
  link until then), so between ticks the table may pass its cap; a
  dropped pair is named again by the next frame that needs it. Restores
  are rare operator steps.

## S3 keys

Every object of a group is `<dc>/<group>/<kind>/<index>`, with the DC taken
from the group id; a block file is `runs/<group>/<name>`, a move export
`move/<group>/<unit>/<epoch>`. A fetch reads one key, never a search over DCs.
A fetch this DC's stores cannot serve falls back to the store of the DC its
key, or the group in it, names: the helper reads that DC's discovery entry
again for each such
fetch (rare, and slower than one etcd read; with discovery down the cached
entry is used) and keeps the client in a small LRU (`remote::RemoteStores`,
the 16 DCs asked last), never one client per DC that exists. A held client
is kept only while the entry names the store it was made from: a DC that
moved its store is asked at the new one.

## Not held of other DCs

- The engine holds no other DC's map (`Routing.maps` holds this DC only),
  and no members or leader guesses of other DCs' groups. `ToEngine::Map`,
  `MapChanges` and `Members` carry this DC only.
- The helper keeps of other DCs only its capped caches (discovery entries,
  S3 clients; see "Memory").
- Cross-DC streams run group to group, with no per-vshard marks.

## Open

- Inbound marks of source groups of other DCs are replicated state, not a
  cache. `ForgetStreams` forgets only groups of this DC (no other DC's
  group list is known); a group of another DC that goes away needs its own
  signal to be forgotten.

## Memory

Each per-DC cache (discovery entries, learned groups and leaders, links,
S3 clients) is counted in the process's own RAM report and capped by its share of
`memory_mib`. The test: one process talking to 10, 1,000 and 10,000
simulated DCs stays within 2 % of a 1 GB `memory_mib`, by that report.
