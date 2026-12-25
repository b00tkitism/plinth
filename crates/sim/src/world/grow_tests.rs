//! From one server to three (docs/DESIGN.md, "From one voter to three"), step
//! by step: two servers are added, each engine is set to three voters per group
//! and starts again, the planner makes the copies, and the first server is lost.
//! Clients write all the while. Nothing that was answered is lost.

use super::*;
use crate::kv::{check_kv, KvWorld};
use plinth_kvtest::KvReply;

const G: GroupId = GroupId((1 << GroupId::DC_SHIFT) | 1);
/// The server that was there first.
const FIRST: usize = 0;

/// One DC of three servers with group G on the first, which alone runs yet.
fn one_server(seed: u64, sync_on_commit: bool) -> KvWorld {
    let extra = Extra { copies: true, ..Extra::default() };
    let cfg = SimConfig { seed, dcs: 1, nodes: 3, groups: 1, clients: 4, ops_per_client: usize::MAX, faults: false, moves: false, voters: Voters::ONE, extra, ..SimConfig::default() };
    let mut w = crate::kv::world(cfg);
    for new in &mut w.nodes[1..] {
        (new.config.voters, new.config.sync_on_commit) = (Voters::THREE, sync_on_commit);
    }
    w.start_node(FIRST);
    w.schedule(MS, Event::AdminTick);
    w.schedule(MS, Event::Sample);
    for client in 0..w.cfg.clients {
        w.schedule(2_000 * MS, Event::ClientNext { client });
    }
    w
}

fn until(w: &mut KvWorld, what: &str, mut cond: impl FnMut(&KvWorld) -> bool) {
    let end = w.now + 120_000 * MS;
    while !cond(w) {
        let next = w.queue.pop().filter(|_| w.now <= end);
        let Some(Reverse(s)) = next else { panic!("never: {what}\n{}", w.history.notes.join("\n")) };
        w.now = s.at;
        w.handle(s.event);
    }
}

/// Writes answered so far.
fn written(w: &KvWorld) -> usize {
    w.history.ops.iter().filter(|o| matches!(o.reply, Some(KvReply::Done { .. }))).count()
}

/// The clients get 40 more writes through.
fn work(w: &mut KvWorld, what: &str) {
    let before = written(w);
    until(w, what, |w| written(w) >= before + 40);
}

#[test]
fn one_server_gets_two_more_and_may_then_be_lost() {
    for (seed, sync_on_commit) in [(1, true), (2, false)] {
        let mut w = one_server(seed, sync_on_commit);
        work(&mut w, "one server serves");
        for i in [1, 2] {
            w.start_node(i);
        }
        work(&mut w, "it serves beside the new ones");
        assert_eq!(w.groups[&G], [FIRST], "its engine runs with one voter");
        (w.nodes[FIRST].config.voters, w.nodes[FIRST].config.sync_on_commit) = (Voters::THREE, sync_on_commit);
        w.crash(FIRST, false);
        until(&mut w, "three copies", |w| w.groups[&G].len() == 3);
        work(&mut w, "three serve");
        w.planner.dead.insert(FIRST, u64::MAX);
        w.crash(FIRST, true);
        work(&mut w, "the other two serve");
        // Nobody is left to make a third copy on.
        w.cfg.extra.copies = false;
        w.closed = true;
        w.final_reads();
        until(&mut w, "the last reads", |w| w.finished);
        let h = w.into_history();
        let violations = check_kv(&h);
        assert!(violations.is_empty() && h.allowed_losses.is_empty(), "{violations:?}\n{}", h.notes.join("\n"));
    }
}
