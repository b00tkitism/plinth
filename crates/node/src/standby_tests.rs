//! A standby: a learner in another DC than its group's. No etcd names its
//! address to the group's voters, nor theirs to it (docs/SCALE.md, "Links").

use crate::cluster_tests::{activate, ask, send, World};
use crate::testkit::*;
use plinth_core::config::EngineConfig;
use plinth_core::control::{Admin, FromEngine, ToEngine};
use plinth_core::io::Listener;
use plinth_core::{DcId, NodeId};
use plinth_kvtest::{key, KvReply};
use plinth_wire::from_bytes;

/// The standby's engine: node 4 of the world, in DC 2.
const STANDBY: usize = 3;

fn standby() -> NodeId {
    NodeId::in_dc(DcId(2), 4).expect("a DC 2 id")
}

/// `c`, in DC 2 if it is the standby's.
fn placed(c: EngineConfig) -> EngineConfig {
    if c.node == nid(STANDBY as u64 + 1) {
        EngineConfig { node: standby(), dc: DcId(2), ..c }
    } else {
        c
    }
}

/// Front doors of DC 1 on which no engine listens.
fn dead_doors() -> Vec<(NodeId, String)> {
    [8, 9].map(|n| (nid(n), format!("dead{n}"))).to_vec()
}

/// Answer the lookups of DC 1 that came to `helper` with `doors`; for each,
/// whether it asked past the helper's cache. S3 has all an engine that leaves
/// asks for.
fn answer_lookups(w: &mut World, helper: u64, doors: &[(NodeId, String)]) -> Vec<bool> {
    let mut asked = Vec::new();
    for frame in w.take_frames(helper) {
        match from_bytes::<FromEngine>(&frame) {
            Ok(FromEngine::Discover { dc: DcId(1), fresh }) => {
                asked.push(fresh);
                w.control(helper, &ToEngine::Dc { dc: DcId(1), doors: doors.to_vec() });
            }
            Ok(FromEngine::Leaving { request, .. }) => w.control(helper, &ToEngine::Stored { request }),
            _ => {}
        }
    }
    asked
}

fn committed(w: &World, i: usize) -> Option<u64> {
    w.nodes[i].group_status(DC_GROUP).map(|s| s.commit.0)
}

/// Nothing but the group's own log goes between the DCs. The standby must
/// get it from the first leader and from the next one, though two of the
/// front doors it is given are dead and the third never leads.
#[test]
fn a_standby_finds_its_groups_leader_without_other_traffic() {
    let mut w = World::with_config(4, placed);
    w.group = DC_GROUP;
    let (mut w, helpers) = created_cluster_on(w);
    assert!(w.run_until(20_000, |w| w.leader().is_some_and(|l| w.serving(l))), "no leader: {}", w.describe());
    let l = w.leader().expect("leader");
    let (door, next) = ((l + 1) % 3, (l + 2) % 3);
    let (voters, learners) = (vec![nid(1), nid(2), nid(3)], vec![standby()]);
    let helper = w.connect_test(STANDBY, Listener::Control);
    w.control(helper, &ToEngine::Admin(Admin::CreateGroup { group: DC_GROUP, voters: voters.clone(), learners: learners.clone() }));
    w.control(helpers[l], &ToEngine::Admin(Admin::ChangeMembers { group: DC_GROUP, voters, learners }));
    let doors = [dead_doors(), vec![(nid(door as u64 + 1), w.addrs[door].clone())]].concat();
    activate(&mut w, helpers[l], key(7));
    for (n, leader) in [(1, l), (2, next)] {
        if leader != l {
            w.control(helpers[l], &ToEngine::Admin(Admin::TransferLeader { group: DC_GROUP, to: nid(leader as u64 + 1) }));
            assert!(w.run_until(20_000, |w| w.leader() == Some(leader) && w.serving(leader)), "no transfer: {}", w.describe());
        }
        let client = w.connect_test(leader, Listener::Client);
        assert!(matches!(ask(&mut w, client, n, send(key(7), n)), KvReply::Done { .. }));
        let target = committed(&w, leader);
        let followed = w.run_until(10_000, |w| {
            answer_lookups(w, helper, &doors);
            committed(w, STANDBY) >= target
        });
        assert!(followed, "the standby gets nothing from leader {n}: {}", w.describe());
    }
}

/// Nobody tells it, and it knows no address in the group's DC but front doors:
/// two dead ones and a follower.
#[test]
fn a_removed_standby_asks_through_a_front_door_and_leaves() {
    let mut w = World::with_config(4, placed);
    w.group = DC_GROUP;
    let (mut w, helpers) = created_cluster_on(w);
    assert!(w.run_until(20_000, |w| w.leader().is_some_and(|l| w.serving(l))), "no leader: {}", w.describe());
    let l = w.leader().expect("leader");
    let door = (l + 1) % 3;
    let doors = [dead_doors(), vec![(nid(door as u64 + 1), w.addrs[door].clone())]].concat();
    let (voters, learners) = (vec![nid(1), nid(2), nid(3)], vec![standby()]);
    let helper = w.connect_test(STANDBY, Listener::Control);
    w.control(helper, &ToEngine::Admin(Admin::CreateGroup { group: DC_GROUP, voters: voters.clone(), learners: learners.clone() }));
    w.control(helpers[l], &ToEngine::Admin(Admin::ChangeMembers { group: DC_GROUP, voters: voters.clone(), learners }));
    let follows = |w: &mut World| {
        answer_lookups(w, helper, &doors);
        committed(w, STANDBY).is_some_and(|c| c > 0) && committed(w, STANDBY) == committed(w, l)
    };
    assert!(w.run_until(20_000, follows), "{}", w.describe());
    assert!(!w.run_until(30_000, |w| {
        answer_lookups(w, helper, &doors);
        committed(w, STANDBY).is_none()
    }), "a member stays");
    w.control(helpers[l], &ToEngine::Admin(Admin::ChangeMembers { group: DC_GROUP, voters, learners: vec![] }));
    let log = format!("log/{}/", DC_GROUP.0);
    assert!(w.run_until(60_000, |w| {
        answer_lookups(w, helper, &doors);
        committed(w, STANDBY).is_none() && !w.disks[STANDBY].files.keys().any(|f| f.starts_with(&log))
    }), "it still holds the group: {}", w.describe());
}

/// The lookups of DC 1 a lone engine `i` of the world makes in 10 s, as a
/// member of a DC 1 group with `learners`; its doors are all dead. `noted`:
/// it was a member before, and its log lacks what it knew then.
fn lookups(i: usize, learners: Vec<NodeId>, noted: bool) -> Vec<bool> {
    let mut w = World::with_config(4, placed);
    if noted {
        w.disks[i].dirs.insert("log".into());
        w.disks[i].files.insert(format!("log/{}.past-1-1-99", DC_GROUP.0), Vec::new());
        w.restart(i, placed(config(i as u64 + 1)));
        w.quiesce();
    }
    let helper = w.connect_test(i, Listener::Control);
    w.control(helper, &ToEngine::Admin(Admin::CreateGroup { group: DC_GROUP, voters: vec![nid(5), nid(6), nid(7)], learners }));
    let mut asked = Vec::new();
    w.run_until(10_000, |w| {
        asked.extend(answer_lookups(w, helper, &dead_doors()));
        false
    });
    asked
}

/// A lookup first for want of doors, then again past the helper's cache
/// each time all of them failed.
#[test]
fn only_a_standby_looks_for_a_leader_in_another_dc() {
    for noted in [false, true] {
        let asked = lookups(STANDBY, vec![standby()], noted);
        assert!(asked.len() >= 3 && !asked[0] && asked[1..].iter().all(|fresh| *fresh), "{noted}: {asked:?}");
    }
    assert_eq!(lookups(0, vec![nid(1)], false), [], "a learner in the group's own DC");
    assert_eq!(lookups(STANDBY, Vec::new(), false), [], "no member of the group any more");
}
