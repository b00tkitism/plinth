//! Costs of the many-DC paths (docs/SCALE.md), run by hand on a quiet
//! machine: `cargo test --release -p plinth-node scale_bench -- --ignored
//! --nocapture`. Each prints one line `BENCH <name> <value> <unit>`.
//!
//! - `front_door_forward`: a front door's work per forwarded delivery frame
//!   (decode, look up the leader, pass on in memory, encode), next to the
//!   same frame refused directly, and the bytes the `Forward` wrapper adds.
//! - `learned_lookup`: a learned owner found (the hot path of every entry
//!   for another DC), and a miss: the `Locate` decision and frame, and the
//!   answer learned again after an eviction.
//!
//! The added cross-DC latency is measured on the simulator, in WAN delays:
//! `plinth-sim`'s `cross_dc_latency` bench (`world::cross_dc_restore_tests`).

use crate::learned::{Caps, Learned, LocateNow};
use crate::sink::Sink;
use crate::Node;
use plinth_core::control::ToEngine;
use plinth_core::engine::StreamEntry;
use plinth_core::peer::{Owner, PeerMsg};
use plinth_core::{DcId, GroupId, MapEpoch, Mono, NodeId, StreamKey, StreamSeq, VShardId};
use plinth_kvtest::{key, Kv, KvItem};
use plinth_wire::{to_bytes, Wire};
use std::hint::black_box;
use std::time::Instant;

const ROUNDS: u32 = 200_000;

fn report(name: &str, value: f64, unit: &str) {
    println!("BENCH {name} {value:.1} {unit}");
}

/// A delivery frame of `n` entries from DC 7 to `dst` of DC 1.
fn frame(dst: GroupId, n: u64) -> PeerMsg<KvItem> {
    let stream = StreamKey { src_dc: DcId(7), src_group: GroupId::in_dc(DcId(7), 1).unwrap(), dst_dc: DcId(1), dst_group: dst };
    let entries = (1..=n).map(|s| StreamEntry { seq: StreamSeq(s), key: key(s), item: KvItem::Refund { amount: 1 }, unblocks: false }).collect();
    PeerMsg::Deliveries { stream, acked: StreamSeq(0), epoch: 1, bases: Vec::new(), entries, skipped: Vec::new(), restores: Vec::new() }
}

#[test]
#[ignore]
fn front_door_forward() {
    let g = GroupId::in_dc(DcId(1), 8).unwrap();
    let origin = NodeId::in_dc(DcId(7), 70).unwrap();
    let mut n = Node::<Kv>::new(crate::tests::config(1), 1);
    let mut s: Sink<Kv> = Sink::new(Mono(0), 0, 1_000_000);
    // `g` is led by node 5 of this DC: a front door passes frames on.
    n.control(ToEngine::Members { dc: DcId(1), group: g, voters: vec![crate::tests::nid(5)] }, &mut s);
    for entries in [1, 16, 128] {
        let direct = to_bytes(&frame(g, entries));
        let wrapped = to_bytes(&PeerMsg::Forward { origin, addr: "10.7.0.70:7000".into(), hops: 0, frame: Box::new(frame(g, entries)) });
        let per = |bytes: &[u8], n: &mut Node<Kv>, s: &mut Sink<Kv>| {
            let at = Instant::now();
            for _ in 0..ROUNDS {
                let msg = plinth_wire::from_bytes::<PeerMsg<KvItem>>(black_box(bytes)).unwrap();
                n.peer_msg(origin, msg, s);
                for (_, m) in s.peer.drain(..) {
                    black_box(to_bytes(&m));
                }
            }
            at.elapsed().as_nanos() as f64 / f64::from(ROUNDS)
        };
        // The path measured: the door passes the frame on to node 5.
        n.peer_msg(origin, plinth_wire::from_bytes(&wrapped).unwrap(), &mut s);
        assert!(s.peer.iter().any(|(to, m)| *to == crate::tests::nid(5) && matches!(m, PeerMsg::Forward { .. })), "not forwarded");
        s.peer.clear();
        let refused = per(&direct, &mut n, &mut s);
        let forwarded = per(&wrapped, &mut n, &mut s);
        report(&format!("refused_direct_{entries}"), refused, "ns/frame");
        report(&format!("front_door_forward_{entries}"), forwarded, "ns/frame");
        report(&format!("forward_wrapper_{entries}"), (wrapped.len() - direct.len()) as f64, "bytes");
    }
}

#[test]
#[ignore]
fn learned_lookup() {
    let dc = DcId(7);
    let owners: Vec<Owner> = (0..1_024).map(|v| Owner { vshard: VShardId(v), group: GroupId::in_dc(dc, 1 + u64::from(v) / 64).unwrap(), epoch: MapEpoch(1) }).collect();
    let mut l = Learned::new(Caps::of(1024));
    l.learn(dc, &owners);
    l.set_doors(dc, vec![(NodeId::in_dc(dc, 1).unwrap(), "10.7.0.1:7000".into())]);
    let at = Instant::now();
    for i in 0..ROUNDS {
        black_box(l.owner(dc, VShardId((i % 1_024) as u16)));
    }
    report("learned_owner_hit", at.elapsed().as_nanos() as f64 / f64::from(ROUNDS), "ns");
    let at = Instant::now();
    for i in 0..ROUNDS {
        black_box(l.owner(dc, VShardId(1_024 + (i % 1_024) as u16)));
    }
    report("learned_owner_miss", at.elapsed().as_nanos() as f64 / f64::from(ROUNDS), "ns");
    // A miss: the Locate decision (one in flight per DC) and its frame.
    let asker = GroupId::in_dc(DcId(1), 1).unwrap();
    let at = Instant::now();
    for i in 0..ROUNDS {
        if let LocateNow::Ask { door, .. } = l.locate(dc, Mono(u64::from(i) * 10_000_000_000)) {
            black_box(door);
            black_box(to_bytes(&PeerMsg::<KvItem>::Locate { asker, vshards: vec![VShardId(2_000)] }));
        }
    }
    report("locate_decision_and_frame", at.elapsed().as_nanos() as f64 / f64::from(ROUNDS), "ns");
    // An evicted entry learned again: a table of 64 owners, 1,024 vshards
    // asked in turn, so every answer evicts one.
    let mut small = Learned::new(Caps { owners: 64, ..Caps::of(1024) });
    let at = Instant::now();
    for i in 0..ROUNDS {
        let o = owners[(i % 1_024) as usize];
        black_box(small.learn(dc, &[Owner { epoch: MapEpoch(1 + u64::from(i)), ..o }]));
    }
    report("learn_with_eviction", at.elapsed().as_nanos() as f64 / f64::from(ROUNDS), "ns");
    let mut buf = Vec::new();
    PeerMsg::<KvItem>::Located { asker, dc, owners: owners[..1].to_vec(), restores: Vec::new() }.encode(&mut buf);
    report("located_answer_one_vshard", buf.len() as f64, "bytes");
}
