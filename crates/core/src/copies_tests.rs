//! The rules one by one, then a model DC in which servers die, return, come
//! new and are emptied at random while `plan`'s steps run.

use super::*;
use crate::LogIndex;

fn n(e: u64) -> NodeId {
    NodeId(e)
}

fn g(i: u64) -> GroupId {
    GroupId(i)
}

fn nodes(of: &[u64]) -> Vec<NodeId> {
    of.iter().map(|e| n(*e)).collect()
}

/// `engines` engines on `servers` servers (engine e on server e % servers),
/// all up, and groups with these voters, each led by its first and whole.
fn dc(engines: u64, servers: u64, groups: &[[u64; 3]]) -> Copies {
    Copies {
        engines: (1..=engines).map(|e| (n(e), EngineView { server: format!("s{}", e % servers), ..EngineView::default() })).collect(),
        groups: groups.iter().zip(1..).map(|(v, id)| (g(id), group(v))).collect(),
        refused: Refused::default(),
    }
}

fn group(v: &[u64; 3]) -> GroupView {
    GroupView { voters: nodes(v), leader: Some(n(v[0])), caught_up: nodes(v).into_iter().collect(), ..GroupView::default() }
}

impl Copies {
    fn engine(&mut self, e: u64) -> &mut EngineView {
        self.engines.get_mut(&n(e)).unwrap()
    }

    fn group(&mut self, i: u64) -> &mut GroupView {
        self.groups.get_mut(&g(i)).unwrap()
    }

    fn gone(mut self, e: u64) -> Self {
        self.engine(e).presence = Presence::Gone;
        for v in self.groups.values_mut() {
            v.caught_up.remove(&n(e));
            if v.leader == Some(n(e)) {
                v.leader = v.voters.iter().copied().find(|x| *x != n(e));
            }
        }
        self
    }
}

/// What a member of group 1 says that has nothing.
fn told_status() -> GroupStatus {
    GroupStatus {
        group: g(1),
        role: Role::Keeper,
        term: 1,
        commit: LogIndex(0),
        applied: LogIndex(0),
        first_index: LogIndex(1),
        learner_match: None,
        loading: false,
        load: 0,
        hot: vec![],
        keep_warm: vec![],
        warm_floor: None,
        snap_floor: None,
        snap_whole: None,
        dead_blocks: None,
        dead_goes_on: false,
        trim_stopped: false,
        state_bytes: 0,
        tail_guard: false,
        tail_unguarded: 0,
        applies: false,
        replicas: 0,
        members: None,
        frozen: vec![],
        strays: vec![],
    }
}

/// Without a leader the copy with the most committed knows the newest change
/// of the members. One that hears a leader, or has more, may know better.
#[test]
fn the_last_copy_knows_the_members() {
    let copy = |role, commit, voters: &[u64]| GroupStatus {
        role,
        commit: LogIndex(commit),
        members: Some(Members { voters: nodes(voters), learners: vec![] }),
        ..told_status()
    };
    let last = copy(Role::NoLeader, 56, &[2, 4, 5]);
    let left = copy(Role::NoLeader, 55, &[2, 3, 4]);
    let told = [(n(3), &left), (n(4), &last)];
    // 5 was on its way to 3's place.
    let recorded = Members { voters: nodes(&[2, 3, 4]), learners: nodes(&[5]) };
    assert_eq!(last_known(&told, n(4), &recorded), last.members.as_ref());
    assert_eq!(last_known(&told, n(3), &recorded), None, "it is behind");
    assert_eq!(last_known(&told, n(7), &recorded), None, "it has no copy");
    let later = Members { voters: nodes(&[2, 4, 6]), learners: vec![] };
    assert_eq!(last_known(&told, n(4), &later), None, "6 came in 5's place since");
    for voters in [&[][..], &[2, 3, 5]] {
        let none = copy(Role::NoLeader, 56, voters);
        assert_eq!(last_known(&[(n(4), &none)], n(4), &recorded), None, "it is no voter of {voters:?}");
    }
    for role in [Role::Leader, Role::Keeper, Role::Learner] {
        let hears = copy(role, 55, &[2, 3, 4]);
        assert_eq!(last_known(&[(n(3), &hears), (n(4), &last)], n(4), &recorded), None, "{role:?}");
    }
}

#[test]
fn a_gone_engines_copies_are_made_again_one_per_engine_at_a_time() {
    let c = dc(6, 6, &[[1, 2, 3], [2, 1, 3], [2, 3, 1]]).gone(1);
    let p = plan(&c, true);
    assert_eq!(p.steps, vec![CopyStep::Add { group: g(1), node: n(4) }, CopyStep::Add { group: g(2), node: n(5) }, CopyStep::Add { group: g(3), node: n(6) }]);
    assert!(p.no_place.is_empty() && p.too_many_gone.is_none());
    // Not gone yet: it may be starting again.
    let mut c = dc(6, 6, &[[1, 2, 3]]).gone(1);
    c.engine(1).presence = Presence::Down;
    assert_eq!(plan(&c, true), CopyPlan::default());
    // Nothing without a leader.
    let mut c = dc(6, 6, &[[1, 2, 3]]).gone(1);
    c.group(1).leader = None;
    assert_eq!(plan(&c, true).steps, vec![]);
}

#[test]
fn the_new_copy_takes_the_place_once_it_has_the_log() {
    let mut c = dc(4, 4, &[[1, 2, 3]]).gone(1);
    c.group(1).incoming = nodes(&[4]);
    assert_eq!(plan(&c, true), CopyPlan::default(), "still behind");
    c.group(1).absent.insert(n(4));
    assert_eq!(plan(&c, true).steps, vec![CopyStep::Add { group: g(1), node: n(4) }], "its engine lost it: again");
    c.group(1).absent.clear();
    c.group(1).caught_up.insert(n(4));
    assert_eq!(plan(&c, true).steps, vec![CopyStep::Swap { group: g(1), out: Some(n(1)), node: n(4) }]);
}

#[test]
fn a_copy_nobody_waits_for_or_whose_engine_went_is_given_up() {
    // Engine 1 came back: every engine holds as many copies or fewer.
    let mut c = dc(4, 4, &[[1, 2, 3], [4, 2, 3]]);
    c.group(1).incoming = nodes(&[4]);
    c.group(1).caught_up.insert(n(4));
    let cancel = CopyStep::Cancel { group: g(1), node: n(4) };
    c.group(2).busy = true;
    assert_eq!(plan(&c, true).steps, vec![CopyStep::Swap { group: g(1), out: Some(n(3)), node: n(4) }], "as full as it");
    c.groups.insert(g(3), group(&[4, 2, 1]));
    c.group(3).busy = true;
    c.group(2).voters = nodes(&[4, 2, 1]);
    c.group(1).voters = nodes(&[1, 2, 3]);
    assert_eq!(plan(&c, true).steps, vec![CopyStep::Swap { group: g(1), out: Some(n(2)), node: n(4) }], "the fullest one gives");
    c.group(2).voters = nodes(&[4, 5, 6]);
    c.group(3).voters = nodes(&[4, 5, 6]);
    assert_eq!(plan(&c, true).steps, vec![cancel], "it is fuller than all");
    // The new engine is gone, or emptied.
    let mut c = dc(5, 5, &[[1, 2, 3]]).gone(1).gone(4);
    c.group(1).incoming = nodes(&[4]);
    assert_eq!(plan(&c, true).steps, vec![cancel]);
    let mut c = dc(5, 5, &[[1, 2, 3]]).gone(1);
    c.group(1).incoming = nodes(&[4]);
    c.engine(4).drained = true;
    assert_eq!(plan(&c, true).steps, vec![cancel]);
    // Two at once (two planners): one stays.
    let mut c = dc(5, 5, &[[1, 2, 3]]).gone(1);
    c.group(1).incoming = nodes(&[4, 5]);
    assert_eq!(plan(&c, true).steps, vec![CopyStep::Cancel { group: g(1), node: n(5) }]);
}

#[test]
fn two_copies_never_share_a_server() {
    // Engines 1 and 4 on one server, 2 and 5, 3 and 6: no fourth server.
    let c = dc(6, 3, &[[1, 2, 3]]).gone(1).gone(4);
    let p = plan(&c, true);
    assert_eq!((p.steps, p.no_place), (vec![], vec![g(1)]));
    // Only engine 1 is gone: its server's other engine takes the copy.
    let c = dc(6, 3, &[[1, 2, 3]]).gone(1);
    assert_eq!(plan(&c, true).steps, vec![CopyStep::Add { group: g(1), node: n(4) }]);
}

/// A group got two of its voters on one server (engines 1 and 4), while a server
/// was missing. The one that does not lead goes to the third server.
#[test]
fn a_group_with_two_voters_on_a_server_is_spread() {
    let mut c = dc(6, 3, &[[1, 2, 4]]);
    assert_eq!(plan(&c, false).steps, vec![CopyStep::Add { group: g(1), node: n(3) }]);
    c.group(1).incoming = nodes(&[3]);
    c.group(1).caught_up.insert(n(3));
    assert_eq!(plan(&c, false).steps, vec![CopyStep::Swap { group: g(1), out: Some(n(4)), node: n(3) }]);
    c.group(1).leader = Some(n(4));
    assert_eq!(plan(&c, false).steps, vec![CopyStep::Swap { group: g(1), out: Some(n(1)), node: n(3) }]);
    // A lost voter comes first, and nobody leaves while one is behind.
    let mut c = dc(6, 3, &[[1, 2, 4]]).gone(2);
    assert_eq!(plan(&c, false).steps, vec![CopyStep::Add { group: g(1), node: n(3) }]);
    c.group(1).incoming = nodes(&[3]);
    c.group(1).caught_up.insert(n(3));
    assert_eq!(plan(&c, false).steps, vec![CopyStep::Swap { group: g(1), out: Some(n(2)), node: n(3) }]);
    let mut c = dc(6, 3, &[[1, 2, 4]]);
    c.group(1).caught_up.remove(&n(2));
    assert_eq!(plan(&c, false).steps, vec![]);
    // The third server is not there: the operator is told.
    let c = dc(6, 3, &[[1, 2, 4]]).gone(3).gone(6);
    let p = plan(&c, false);
    assert_eq!((p.steps, p.no_place), (vec![], vec![g(1)]));
}

#[test]
fn many_servers_gone_at_once_are_left_alone_but_for_one_an_operator_empties() {
    let groups: Vec<[u64; 3]> = (0..20).map(|i| [i % 20 + 1, (i + 1) % 20 + 1, (i + 2) % 20 + 1]).collect();
    let c = dc(25, 25, &groups).gone(1).gone(10);
    let p = plan(&c, true);
    assert!(p.too_many_gone.is_none() && p.steps.len() == 6, "two of twenty: {p:?}");
    let c = c.gone(15);
    let p = plan(&c, true);
    assert_eq!((p.too_many_gone, p.steps.len()), (Some(3), 0), "three of twenty");
    let mut c = c;
    c.engine(15).drained = true;
    assert_eq!(plan(&c, true).too_many_gone, None, "one of them on purpose");
    // One of three always is replaced, if there is a place.
    let c = dc(4, 4, &[[1, 2, 3]]).gone(2);
    assert_eq!(plan(&c, true).steps.len(), 1);
}

#[test]
fn an_emptied_engine_gives_its_copies_and_its_leadership_away() {
    let mut c = dc(4, 4, &[[1, 2, 3]]);
    c.engine(1).drained = true;
    assert_eq!(plan(&c, false).steps, vec![CopyStep::Add { group: g(1), node: n(4) }]);
    c.group(1).incoming = nodes(&[4]);
    c.group(1).caught_up.insert(n(4));
    assert_eq!(plan(&c, false).steps, vec![CopyStep::Lead { group: g(1), to: n(2) }], "the leader does not remove itself");
    c.group(1).leader = Some(n(2));
    assert_eq!(plan(&c, false).steps, vec![CopyStep::Swap { group: g(1), out: Some(n(1)), node: n(4) }]);
    // By choice only while the others are whole.
    c.group(1).caught_up.remove(&n(3));
    assert_eq!(plan(&c, false).steps, vec![]);
    c.group(1).incoming.clear();
    assert_eq!(plan(&c, false).steps, vec![]);
}

#[test]
fn copies_go_from_full_engines_to_a_new_one_one_at_a_time() {
    let mut c = dc(4, 4, &[[1, 2, 3], [2, 3, 1], [3, 1, 2]]);
    assert_eq!(plan(&c, false), CopyPlan::default(), "switched off");
    // Engine 1 gives one it does not lead.
    assert_eq!(plan(&c, true).steps, vec![CopyStep::Add { group: g(2), node: n(4) }]);
    c.group(2).incoming = nodes(&[4]);
    assert_eq!(plan(&c, true).steps, vec![], "one at a time");
    c.group(2).caught_up.insert(n(4));
    let p = plan(&c, true);
    assert!(matches!(p.steps[..], [CopyStep::Swap { node, .. }] if node == n(4)), "{p:?}");
    // A difference of one stays; a disk that fills up gets nothing.
    let c2 = dc(4, 4, &[[1, 2, 3], [1, 2, 4]]);
    assert_eq!(plan(&c2, true), CopyPlan::default());
    let mut c = dc(4, 4, &[[1, 2, 3], [2, 3, 1], [3, 1, 2]]);
    c.engine(4).filling = true;
    assert_eq!(plan(&c, true), CopyPlan::default());
}

#[test]
fn only_so_many_copies_are_on_their_way() {
    let groups: Vec<[u64; 3]> = (0..30).map(|i| [1, 2 + i % 14, 2 + (i + 5) % 14]).collect();
    let mut c = dc(45, 45, &groups).gone(1);
    let first = plan(&c, true).steps;
    assert_eq!(first.len(), COPIES_AT_ONCE);
    let to: BTreeSet<NodeId> = first.iter().map(|s| if let CopyStep::Add { node, .. } = s { *node } else { panic!("{s:?}") }).collect();
    assert_eq!(to.len(), COPIES_AT_ONCE, "each engine one");
    for s in &first {
        let CopyStep::Add { group, node } = s else { unreachable!() };
        c.groups.get_mut(group).unwrap().incoming.push(*node);
    }
    assert_eq!(plan(&c, true).steps, vec![]);
}

/// A member never started, or its engine lost it.
#[test]
fn a_voter_that_is_not_there_is_started_again() {
    let mut c = dc(5, 5, &[[1, 2, 3]]);
    c.group(1).leader = Some(n(2));
    c.group(1).caught_up = nodes(&[2, 3]).into_iter().collect();
    c.group(1).absent.insert(n(1));
    assert_eq!(plan(&c, true).steps, vec![CopyStep::Add { group: g(1), node: n(1) }]);
    c.engine(1).drained = true;
    assert_eq!(plan(&c, true).steps, vec![CopyStep::Add { group: g(1), node: n(4) }], "not on an engine that is emptied");
    c.engine(1).drained = false;
    // A copy is on its way already: it takes the place.
    c.group(1).incoming = nodes(&[4]);
    c.group(1).caught_up.insert(n(4));
    assert_eq!(plan(&c, true).steps, vec![CopyStep::Swap { group: g(1), out: Some(n(1)), node: n(4) }]);
}

/// A group rescued from its last copy gets the other two one after the
/// other, before anything else.
#[test]
fn a_rescued_group_gets_its_other_copies_back() {
    let mut c = dc(6, 6, &[[1, 2, 3], [4, 5, 6]]);
    let short = |c: &mut Copies, voters: &[u64], incoming: &[u64]| {
        let g = c.group(1);
        (g.voters, g.incoming) = (nodes(voters), nodes(incoming));
        g.caught_up = nodes(voters).into_iter().collect();
    };
    short(&mut c, &[1], &[]);
    // A move does not hold it up, nor many servers that are gone.
    c.group(1).busy = true;
    let p = plan(&c, true);
    assert!(matches!(p.steps[..], [CopyStep::Add { group, node }] if group == g(1) && node != n(1)), "{p:?}");
    short(&mut c, &[1], &[2]);
    assert_eq!(plan(&c, true).steps, vec![], "it has not got the log yet");
    c.group(1).caught_up.insert(n(2));
    assert_eq!(plan(&c, true).steps, vec![CopyStep::Swap { group: g(1), out: None, node: n(2) }]);
    // Its last copy is on an engine an operator empties: first the others.
    c.engine(1).drained = true;
    assert_eq!(plan(&c, true).steps, vec![CopyStep::Swap { group: g(1), out: None, node: n(2) }]);
    short(&mut c, &[1, 2], &[]);
    let p = plan(&c, true);
    assert!(matches!(p.steps[..], [CopyStep::Add { group, node }] if group == g(1) && node != n(1) && node != n(2)), "{p:?}");
    short(&mut c, &[1, 2], &[3]);
    c.group(1).caught_up.insert(n(3));
    assert_eq!(plan(&c, true).steps, vec![CopyStep::Swap { group: g(1), out: None, node: n(3) }]);
    // Two copies on one server are not two.
    c.engine(3).server = c.engine(2).server.clone();
    assert_eq!(plan(&c, true).steps, vec![CopyStep::Cancel { group: g(1), node: n(3) }]);
    // Nowhere to go.
    let mut c = dc(2, 1, &[[1, 2, 3]]);
    short(&mut c, &[1], &[]);
    assert_eq!(plan(&c, true).no_place, vec![g(1)]);
}

/// A move may stay unfinished for long.
#[test]
fn a_move_holds_up_no_copy_that_is_lost() {
    let mut c = dc(4, 4, &[[1, 2, 3]]);
    c.group(1).busy = true;
    c.engine(1).drained = true;
    assert_eq!(plan(&c, true).steps, vec![], "by choice: once the move is over");
    c.engine(1).presence = Presence::Gone;
    assert_eq!(plan(&c, true).steps, vec![CopyStep::Add { group: g(1), node: n(4) }]);
}

/// A copy on its way inside one server (the voter there was to give its
/// place) cannot take that of a voter that is lost meanwhile: it is given up
/// for one that can.
#[test]
fn a_copy_that_cannot_take_the_lost_voters_place_is_given_up() {
    let mut c = dc(8, 4, &[[1, 2, 3]]).gone(2);
    c.group(1).incoming = nodes(&[5]);
    c.group(1).caught_up.insert(n(5));
    assert_eq!(plan(&c, true).steps, vec![CopyStep::Cancel { group: g(1), node: n(5) }]);
    c.group(1).incoming.clear();
    c.group(1).caught_up.remove(&n(5));
    assert_eq!(plan(&c, true).steps, vec![CopyStep::Add { group: g(1), node: n(4) }]);
}

/// Whoever loses what it is given waits twice as long each time, up to half an
/// hour at a round every ten seconds, and is forgiven once it went well.
#[test]
fn an_engine_that_loses_its_leaderships_waits_longer_each_time() {
    let mut r = Refused::default();
    let waits = |r: &mut Refused| {
        assert!(r.to_lead(n(2)) && !r.did_not_keep(n(2)), "a second group of the same round");
        let mut rounds = 0;
        while r.to_lead(n(2)) {
            r.next_round();
            rounds += 1;
        }
        rounds - 1
    };
    for (wait, over_and_over) in [(6, false), (12, false), (24, true), (48, true), (96, true), (180, true), (180, true)] {
        assert_eq!(r.did_not_keep(n(2)), over_and_over, "{wait}");
        assert_eq!(waits(&mut r), wait);
        (1..LOST_KNOWN).for_each(|_| r.next_round());
    }
    r.next_round();
    assert!(!r.did_not_keep(n(2)));
    assert_eq!(waits(&mut r), LEAD_ROUNDS, "long ago");
}

/// Whoever refused to lead is asked again only if the others did too.
#[test]
fn an_engine_that_refused_to_lead_is_asked_last() {
    let mut c = dc(4, 4, &[[1, 2, 3]]);
    c.engine(1).drained = true;
    c.group(1).incoming = nodes(&[4]);
    c.group(1).caught_up.insert(n(4));
    let to = |c: &Copies| match plan(c, true).steps[..] {
        [CopyStep::Lead { to, .. }] => to.0,
        ref other => panic!("{other:?}"),
    };
    assert_eq!(to(&c), 2);
    c.refused.did_not_lead(n(2));
    for round in 1..=LEAD_ROUNDS {
        c.refused.next_round();
        assert_eq!(to(&c), 3, "round {round}");
    }
    c.refused.next_round();
    assert_eq!(to(&c), 2, "long ago");
    c.refused.did_not_lead(n(2));
    // Engine 3 is emptied too: it leads for a while all the same.
    c.engine(3).drained = true;
    assert_eq!(to(&c), 3);
    c.refused.did_not_lead(n(3));
    assert_eq!(to(&c), 2, "both refused");
}

/// An engine that answers, but that the leaders do not reach: what is on its way
/// to it was waited for for ever, no copy was evened out meanwhile, its groups
/// stayed on two copies, and it could not be emptied.
#[test]
fn a_copy_that_gets_no_further_is_made_elsewhere() {
    let add = |group, node| CopyStep::Add { group: g(group), node: n(node) };
    // On its way to engine 4, to even out.
    let mut c = dc(5, 5, &[[1, 2, 3], [1, 2, 3], [1, 2, 3]]);
    c.group(1).incoming = nodes(&[4]);
    assert_eq!(plan(&c, true).steps, vec![], "it may still come");
    c.group(1).stuck.insert(n(4));
    assert_eq!(plan(&c, true).steps, vec![CopyStep::Cancel { group: g(1), node: n(4) }]);
    c.group(1).incoming.clear();
    c.group(1).stuck.clear();
    c.refused.is_stuck(n(4));
    for _ in 0..COPY_ROUNDS {
        c.refused.next_round();
        assert_eq!(plan(&c, true).steps, vec![add(1, 5)], "no copy of any group to engine 4");
    }
    c.refused.next_round();
    assert_eq!(plan(&c, true).steps, vec![add(1, 4)], "long ago");
    // A voter: another engine gets its copy, and it leaves.
    let mut c = dc(4, 4, &[[1, 2, 3]]);
    c.group(1).caught_up.remove(&n(3));
    assert_eq!(plan(&c, true).steps, vec![], "it may still come");
    c.group(1).stuck.insert(n(3));
    assert_eq!(plan(&c, true).steps, vec![add(1, 4)]);
    c.group(1).incoming = nodes(&[4]);
    c.group(1).caught_up.insert(n(4));
    assert_eq!(plan(&c, true).steps, vec![CopyStep::Swap { group: g(1), out: Some(n(3)), node: n(4) }]);
    // Too many at once: rather a broken network. One that is emptied goes.
    let mut c = dc(5, 5, &[[1, 2, 3], [2, 3, 1]]);
    for (group, node) in [(1, 3), (2, 1)] {
        c.group(group).caught_up.remove(&n(node));
        c.group(group).stuck.insert(n(node));
    }
    let p = plan(&c, true);
    assert_eq!((p.too_many_gone, p.steps), (Some(2), vec![]));
    // They do not hold up the copies of a server that is gone.
    c.engine(2).presence = Presence::Gone;
    let p = plan(&c, true);
    assert_eq!((p.too_many_gone, p.steps), (Some(3), vec![add(1, 4), add(2, 5)]));
    c.engine(2).presence = Presence::Up;
    c.engine(3).drained = true;
    assert_eq!(plan(&c, true).steps, vec![add(1, 4), add(2, 5)]);
}

/// Only a member that is behind in every round, and moves in none, is stuck.
/// Engine 3 left the group, and still has its files.
#[test]
fn a_member_that_catches_up_is_not_stuck() {
    let copy = |commit, role| GroupStatus { commit: LogIndex(commit), role, members: Some(Members { voters: nodes(&[1, 2]), learners: vec![] }), ..told_status() };
    let mut b = Behind::default();
    let mut look = |now, leads: Option<u64>, follows: u64| {
        let list = [(n(1), copy(leads.unwrap_or(follows), if leads.is_some() { Role::Leader } else { Role::NoLeader })), (n(2), copy(follows, Role::Keeper)), (n(3), copy(1, Role::NoLeader))];
        let told: Told<'_> = [(g(1), list.iter().map(|(n, s)| (*n, s)).collect())].into();
        b.look(&told, now);
        assert_eq!(b.stuck(now, 0), BTreeMap::new());
        let stuck = b.stuck(now, 100);
        assert!(stuck.values().flatten().all(|who| *who == n(2)), "{stuck:?}");
        !stuck.is_empty()
    };
    assert!(!look(0, Some(10), 5) && !look(99, Some(20), 5) && look(100, Some(20), 5), "it got no further");
    assert!(!look(101, Some(20), 6) && !look(200, Some(30), 6) && look(201, Some(30), 6), "counted anew once it moved");
    assert!(!look(202, Some(30), 30) && !look(290, Some(40), 30) && !look(389, Some(40), 30) && look(390, Some(40), 30), "or was not behind");
    assert!(!look(391, None, 30) && !look(392, Some(40), 30) && !look(491, Some(40), 30) && look(492, Some(40), 30), "or nobody led");
}

/// An engine that cannot write ends and is started again, over and over: it is
/// away, reads its log (commit 0), has what it had, and is away again. It was
/// neither silent nor behind for long at a time, and never replaced.
#[test]
fn a_member_whose_engine_ends_again_and_again_is_stuck() {
    let copy = |commit, role| GroupStatus { commit: LogIndex(commit), role, members: Some(Members { voters: nodes(&[1, 2]), learners: vec![] }), ..told_status() };
    let mut b = Behind::default();
    let mut look = |now: u64, follows: Option<u64>| {
        let mut list = vec![(n(1), copy(1_000 + now, Role::Leader))];
        list.extend(follows.map(|c| (n(2), copy(c, Role::Keeper))));
        b.look(&[(g(1), list.iter().map(|(n, s)| (*n, s)).collect())].into(), now);
        !b.stuck(now, 100).is_empty()
    };
    let loops = [Some(7), None, Some(0), Some(7), None, None, Some(0), None, Some(7), None];
    for (now, told) in (0..100).step_by(10).zip(loops) {
        assert!(!look(now, told), "{now}");
    }
    assert!(look(100, None) && look(110, Some(0)) && look(120, Some(7)), "it had 7 all the time");
    assert!(!look(130, Some(8)) && !look(229, None) && look(230, Some(8)), "more than it ever had");
    assert!(!look(240, Some(2_000)) && !look(250, None) && !look(400, None), "it was not behind: whether it is silent is another count");
}

/// Whoever refused a group's copy is asked for it again only if no other is
/// left, and after the groups that did not ask yet.
#[test]
fn an_engine_that_refused_a_copy_is_asked_last() {
    let add = |group, node| CopyStep::Add { group: g(group), node: n(node) };
    let mut c = dc(5, 5, &[[1, 2, 3]]).gone(1);
    assert_eq!(plan(&c, true).steps, vec![add(1, 4)]);
    c.refused.did_not_copy(g(1), n(4));
    for _ in 0..COPY_ROUNDS {
        c.refused.next_round();
        assert_eq!(plan(&c, true).steps, vec![add(1, 5)]);
    }
    c.refused.next_round();
    assert_eq!(plan(&c, true).steps, vec![add(1, 4)], "long ago");
    // A rescued group too: it has only its last copy.
    c.group(1).voters = nodes(&[2]);
    assert_eq!(plan(&c, true).steps, vec![add(1, 3)]);
    c.refused.did_not_copy(g(1), n(3));
    assert_eq!(plan(&c, true).steps, vec![add(1, 4)]);
    // Only engine 4 is left, for both groups.
    let mut c = dc(4, 4, &[[1, 2, 3], [1, 2, 3]]).gone(1);
    c.refused.did_not_copy(g(1), n(4));
    assert_eq!(plan(&c, true).steps, vec![add(2, 4)]);
    c.refused.did_not_copy(g(2), n(4));
    assert_eq!(plan(&c, true).steps, vec![add(1, 4)], "both refused");
    c.engine(4).filling = true;
    let p = plan(&c, true);
    assert_eq!((p.steps, p.no_place), (vec![], vec![g(1), g(2)]));
}

/// Evening out goes on with another group.
#[test]
fn copies_are_evened_out_past_an_engine_that_refused_one() {
    let mut c = dc(4, 4, &[[1, 2, 3], [2, 3, 1], [3, 1, 2]]);
    c.refused.did_not_copy(g(2), n(4));
    assert_eq!(plan(&c, true).steps, vec![CopyStep::Add { group: g(3), node: n(4) }]);
    c.refused.did_not_copy(g(3), n(4));
    c.refused.did_not_copy(g(1), n(4));
    assert_eq!(plan(&c, true), CopyPlan::default(), "nothing needs it");
}

/// Numbers from a seed (xorshift): the crate has no dependency for it.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// A DC the steps are carried out in.
struct Model {
    c: Copies,
    /// Members on each engine's disk.
    held: BTreeMap<NodeId, BTreeSet<GroupId>>,
    /// Engines that run.
    up: BTreeSet<NodeId>,
    rng: Rng,
    swaps: usize,
    /// Members that found out they are outside their group.
    left: usize,
    /// Groups started again from one copy.
    rescued: usize,
}

impl Model {
    fn new(seed: u64, servers: u64, groups: u64) -> Self {
        let mut c = dc(servers * 2, servers, &[]);
        let up: BTreeSet<NodeId> = c.engines.keys().copied().collect();
        let engines = c.engines.clone();
        let mut place = Placement::new(engines.iter().map(|(e, v)| (*e, v.server.as_str())).collect(), BTreeMap::new(), Pairs::new());
        let mut held: BTreeMap<NodeId, BTreeSet<GroupId>> = BTreeMap::new();
        for id in 1..=groups {
            let v = place.place_group(3).unwrap();
            for e in &v {
                held.entry(*e).or_default().insert(g(id));
            }
            c.groups.insert(g(id), GroupView { voters: v, ..GroupView::default() });
        }
        Self { c, held, up, rng: Rng(seed * 2 + 1), swaps: 0, left: 0, rescued: 0 }
    }

    fn holds(&self, e: NodeId, id: GroupId) -> bool {
        self.held.get(&e).is_some_and(|h| h.contains(&id))
    }

    /// What a planner would read now.
    fn look(&mut self) {
        let groups: Vec<GroupId> = self.c.groups.keys().copied().collect();
        for id in groups {
            let mut v = self.c.groups.remove(&id).unwrap();
            let runs = |e: &NodeId| self.up.contains(e) && self.holds(*e, id);
            let members: Vec<NodeId> = v.voters.iter().chain(&v.incoming).copied().collect();
            v.caught_up = members.iter().copied().filter(|e| runs(e)).collect();
            v.absent = members.iter().copied().filter(|e| self.up.contains(e) && !self.holds(*e, id)).collect();
            let voters: Vec<NodeId> = v.voters.iter().copied().filter(|e| runs(e)).collect();
            if v.leader.is_none_or(|l| !voters.contains(&l)) || voters.len() * 2 <= v.voters.len() {
                v.leader = (voters.len() * 2 > v.voters.len()).then(|| voters[self.rng.below(voters.len() as u64) as usize]);
            }
            // A member its group does not list finds out by itself, late.
            if v.leader.is_some() {
                for (_, h) in self.held.iter_mut().filter(|(e, _)| self.up.contains(e) && !members.contains(e)) {
                    if self.rng.below(6) == 0 && h.remove(&id) {
                        self.left += 1;
                    }
                }
            }
            self.c.groups.insert(id, v);
        }
    }

    /// Members of no group on engines that run.
    fn outside(&self) -> usize {
        let is_member = |e: &NodeId, id: &GroupId| self.c.groups[id].voters.contains(e) || self.c.groups[id].incoming.contains(e);
        self.held.iter().filter(|(e, _)| self.up.contains(e)).map(|(e, h)| h.iter().filter(|id| !is_member(e, id)).count()).sum()
    }

    /// Carry `steps` out; some are lost, or half done: the member started,
    /// but the planner ended before it was added.
    fn run(&mut self, steps: &[CopyStep], lossy: bool) {
        for s in steps {
            let (lost, half) = (lossy && self.rng.below(5) == 0, self.rng.below(2) == 0);
            if let (&CopyStep::Add { group, node }, true) = (s, !lost || half) {
                if self.up.contains(&node) {
                    self.held.entry(node).or_default().insert(group);
                }
            }
            if lost {
                continue;
            }
            let v = self.c.groups.get_mut(&s.group()).unwrap();
            match *s {
                CopyStep::Add { node, .. } => {
                    if !v.incoming.contains(&node) && !v.voters.contains(&node) {
                        v.incoming.push(node);
                    }
                }
                CopyStep::Swap { out, node, .. } => {
                    // Nobody leaves a group that has too few.
                    assert_eq!(out.is_none(), v.voters.len() < 3, "{s:?}: {v:?}");
                    assert!(out.is_none_or(|o| v.voters.contains(&o) && v.leader != Some(o)) && v.incoming.contains(&node), "{s:?}: {v:?}");
                    // Never fewer good copies than before, and never a voter
                    // without the log.
                    let good = |of: &[NodeId]| of.iter().filter(|e| v.caught_up.contains(e)).count();
                    let voters = [out.map_or_else(|| v.voters.clone(), |o| v.without(o)), vec![node]].concat();
                    assert!(v.caught_up.contains(&node) && good(&voters) >= good(&v.voters) && good(&voters) >= 2, "{s:?}: {v:?}");
                    v.voters = voters;
                    v.incoming.retain(|e| *e != node);
                    self.swaps += 1;
                }
                CopyStep::Cancel { node, .. } => v.incoming.retain(|e| *e != node),
                CopyStep::Lead { to, .. } => v.leader = Some(to),
            }
        }
    }

    fn set_server(&mut self, server: &str, presence: Presence) {
        for (e, v) in self.c.engines.iter_mut().filter(|(_, v)| v.server == server) {
            v.presence = presence;
            if presence == Presence::Up { self.up.insert(*e) } else { self.up.remove(e) };
        }
    }

    /// Start group `id` again from one of its copies that run, as if the
    /// others were lost.
    fn rescue(&mut self, id: GroupId) {
        let v = self.c.groups.get_mut(&id).unwrap();
        let Some(last) = v.voters.iter().copied().find(|e| v.caught_up.contains(e)) else { return };
        *v = GroupView { voters: vec![last], ..GroupView::default() };
        self.rescued += 1;
    }

    fn slots(&self, e: NodeId) -> usize {
        self.c.groups.values().filter(|g| g.voters.contains(&e)).count()
    }

    fn check_apart(&self) {
        for (id, v) in &self.c.groups {
            let servers: BTreeSet<Option<&str>> = v.voters.iter().map(|e| self.c.server(*e)).collect();
            assert_eq!(v.voters.len(), servers.len(), "group {}: {v:?}", id.0);
            assert!(v.voters.len() == 3 || (self.rescued > 0 && v.voters.len() < 3), "group {}: {v:?}", id.0);
        }
    }
}

/// One server at a time dies (for good, or for a while), comes back with
/// its old members or is emptied; in every other run the last one never
/// comes back. In every third run groups are rescued from their last copy
/// beside that. At the end every group has three good
/// copies on three servers, the engines are about even, nothing is left of
/// the members that were replaced, and nothing more is to do.
#[test]
fn whatever_happens_to_one_server_at_a_time_every_group_ends_whole_and_even() {
    let (mut swaps, mut left, mut uneven, mut rescued) = (0, 0, 0, 0);
    for seed in 1..=30 {
        let servers = 5 + seed % 4;
        let mut m = Model::new(seed, servers, 10 + seed);
        for _ in 0..6 {
            let server = format!("s{}", m.rng.below(servers));
            let what = m.rng.below(4);
            match what {
                0 => m.c.engines.values_mut().filter(|e| e.server == server).for_each(|e| e.drained = true),
                _ => m.set_server(&server, if what == 1 { Presence::Down } else { Presence::Gone }),
            }
            for _ in 0..m.rng.below(60) {
                m.look();
                if seed % 3 == 0 && m.rng.below(10) == 0 {
                    let id = g(1 + m.rng.below(10 + seed));
                    m.rescue(id);
                    m.look();
                }
                let steps = plan(&m.c, true).steps;
                m.run(&steps, true);
                m.check_apart();
            }
            m.c.engines.values_mut().for_each(|e| e.drained = false);
            m.set_server(&server, Presence::Up);
        }
        if seed % 2 == 0 {
            let server = format!("s{}", m.rng.below(servers));
            m.set_server(&server, Presence::Gone);
        }
        let mut rounds = 0;
        loop {
            let outside = m.outside();
            m.look();
            // A server took one of the two copies a rescued group had.
            for id in m.c.groups.iter().filter(|(_, v)| v.leader.is_none()).map(|(id, _)| *id).collect::<Vec<_>>() {
                assert!(m.c.groups[&id].voters.len() < 3, "group {} has no leader", id.0);
                m.rescue(id);
            }
            m.look();
            let p = plan(&m.c, true);
            if p == CopyPlan::default() && outside == 0 {
                break;
            }
            m.run(&p.steps, false);
            m.check_apart();
            rounds += 1;
            assert!(rounds < 2_000, "seed {seed}: never done: {p:?}");
        }
        for (id, v) in &m.c.groups {
            assert!(v.voters.len() == 3 && v.whole() && v.incoming.is_empty() && v.leader.is_some(), "seed {seed}: group {}: {v:?}", id.0);
        }
        let slots: Vec<usize> = m.up.iter().map(|e| m.slots(*e)).collect();
        // By two if every group of the fullest has a copy on the emptiest's server.
        let apart = slots.iter().max().unwrap() - slots.iter().min().unwrap();
        assert!(apart <= 2, "seed {seed}: {slots:?}");
        uneven += usize::from(apart == 2);
        swaps += m.swaps;
        left += m.left;
        rescued += m.rescued;
    }
    assert!(swaps > 300 && left > 300 && uneven < 5 && rescued > 50, "{swaps}, {left}, {uneven}, {rescued}");
}

/// The first planner's placement of new groups, as before.
#[test]
fn new_groups_spread_over_servers_and_few_partners() {
    let c = dc(24, 3, &[]);
    let mut place = Placement::new(c.engines.iter().map(|(e, v)| (*e, v.server.as_str())).collect(), BTreeMap::new(), Pairs::new());
    for _ in 0..96 {
        let v = place.place_group(3).unwrap();
        assert!(c.apart(v[0], &v[1..]) && c.apart(v[1], &v[2..]));
    }
    assert!(c.engines.keys().all(|e| place.slot(*e) == 12), "{:?}", place.slots);
    assert!(place.partners.values().all(|p| p.len() <= PARTNERS_MAX), "{:?}", place.partners);
    let mut two = Placement::new(c.engines.iter().take(2).map(|(e, v)| (*e, v.server.as_str())).collect(), BTreeMap::new(), Pairs::new());
    assert_eq!(two.place_group(3), None);
    let mut two = Placement::new(c.engines.iter().filter(|(_, v)| v.server != "s0").map(|(e, v)| (*e, v.server.as_str())).collect(), BTreeMap::new(), Pairs::new());
    assert_eq!((two.place_group(3), two.slots.len()), (None, 0), "16 engines, but on two servers");
}

/// An absent voter marked stuck is still retried on its own engine when no
/// spare server can replace it, or when too many servers are cut off at once
/// to replace stuck copies elsewhere. A drained one is not restarted, and a
/// spare server still replaces it when allowed.
#[test]
fn a_stuck_absent_voter_is_still_retried_when_it_cannot_be_replaced() {
    let add = |group, node| CopyStep::Add { group: g(group), node: n(node) };
    // 3 servers, no 4th server to replace stuck absent voter 3.
    let mut c = dc(3, 3, &[[1, 2, 3]]);
    c.group(1).caught_up.remove(&n(3));
    c.group(1).absent.insert(n(3));
    c.group(1).stuck.insert(n(3));
    let p = plan(&c, true);
    assert_eq!(p.no_place, vec![g(1)], "still alarms no spare server");
    assert_eq!(p.steps, vec![add(1, 3)], "still retries JoinGroup on engine 3");
    // A drained absent stuck voter is not restarted.
    c.engine(3).drained = true;
    let p = plan(&c, true);
    assert_eq!((p.no_place, p.steps), (vec![g(1)], vec![]), "drained voter is not restarted");

    // Spare servers exist, but too many servers are stuck at once
    // (`replace_stuck == false`): no replacement elsewhere, still retry own engines.
    let mut c = dc(5, 5, &[[1, 2, 3], [2, 3, 1]]);
    for (group, node) in [(1, 3), (2, 1)] {
        c.group(group).caught_up.remove(&n(node));
        c.group(group).absent.insert(n(node));
        c.group(group).stuck.insert(n(node));
    }
    let p = plan(&c, true);
    assert_eq!(p.too_many_gone, Some(2));
    assert_eq!(p.steps, vec![add(1, 3), add(2, 1)], "retries absent voters without moving them");

    // Spare server exists and replacement is allowed -> still replaces on 4.
    let mut c = dc(4, 4, &[[1, 2, 3]]);
    c.group(1).caught_up.remove(&n(3));
    c.group(1).absent.insert(n(3));
    c.group(1).stuck.insert(n(3));
    let p = plan(&c, true);
    assert_eq!((p.no_place, p.steps), (vec![], vec![add(1, 4)]), "replaces on spare server 4");
}

/// A joining learner (or voter) whose `tail_guard` never clears at the
/// leader's commit is excluded from `caught_up` by `GroupView::new`, so
/// `Behind` must track it too; otherwise it stalls `plan` forever without
/// ever becoming stuck or cancelled. A healthy member that clears
/// `tail_guard` promptly is unaffected.
#[test]
fn a_member_stuck_in_tail_guard_at_the_leaders_commit_is_stuck_and_cancelled() {
    let members = Members { voters: nodes(&[1, 2, 3]), learners: nodes(&[4]) };
    let leader_status = GroupStatus { role: Role::Leader, commit: LogIndex(101), members: Some(members.clone()), ..told_status() };
    let voter_status = GroupStatus { role: Role::Keeper, commit: LogIndex(101), members: Some(members.clone()), ..told_status() };
    let learner = |commit, tail_guard| GroupStatus {
        role: if tail_guard { Role::NoLeader } else { Role::Learner },
        commit: LogIndex(commit),
        tail_guard,
        members: Some(members.clone()),
        ..told_status()
    };
    let answered: BTreeSet<NodeId> = nodes(&[1, 2, 3, 4]).into_iter().collect();

    // Healthy learner clears `tail_guard` before `after_ms`: never stuck.
    let mut b = Behind::default();
    for (now, guarded) in [(0, true), (50, true), (99, false), (200, false)] {
        let statuses = [(n(1), vec![leader_status.clone()]), (n(2), vec![voter_status.clone()]), (n(3), vec![voter_status.clone()]), (n(4), vec![learner(101, guarded)])];
        let by_group = told(&statuses);
        b.look_at(&by_group, &answered, now);
        assert_eq!(b.stuck(now, 100), BTreeMap::new(), "cleared at {now}");
    }

    // Learner stuck with `tail_guard == true` at `commit == leads.commit`:
    // not stuck before `after_ms`, becomes stuck at `after_ms`, and `plan` cancels it.
    let mut b = Behind::default();
    let statuses = [(n(1), vec![leader_status.clone()]), (n(2), vec![voter_status.clone()]), (n(3), vec![voter_status.clone()]), (n(4), vec![learner(101, true)])];
    let by_group = told(&statuses);
    b.look_at(&by_group, &answered, 0);
    assert_eq!(b.stuck(0, 100), BTreeMap::new());
    b.look_at(&by_group, &answered, 99);
    assert_eq!(b.stuck(99, 100), BTreeMap::new());
    b.look_at(&by_group, &answered, 100);
    let stuck = b.stuck(100, 100);
    assert_eq!(stuck, BTreeMap::from([(g(1), BTreeSet::from([n(4)]))]), "tail-guarded learner must become stuck");

    let mut gv = GroupView::new(&members, &by_group[&g(1)], &answered, |id| id == n(4), 10);
    assert!(!gv.caught_up.contains(&n(4)), "tail_guard excludes it from caught_up");
    gv.stuck = stuck.get(&g(1)).cloned().unwrap_or_default();
    let mut c = dc(4, 4, &[]);
    c.groups.insert(g(1), gv);
    assert_eq!(plan(&c, true).steps, vec![CopyStep::Cancel { group: g(1), node: n(4) }]);

    // Learner that advances commit from 50 to 101 while still `tail_guard == true`:
    // timer resets at the move, then becomes stuck `after_ms` later if guard never clears.
    let mut b = Behind::default();
    let at50 = [(n(1), vec![leader_status.clone()]), (n(2), vec![voter_status.clone()]), (n(3), vec![voter_status.clone()]), (n(4), vec![learner(50, true)])];
    b.look_at(&told(&at50), &answered, 0);
    let at101 = [(n(1), vec![leader_status.clone()]), (n(2), vec![voter_status.clone()]), (n(3), vec![voter_status.clone()]), (n(4), vec![learner(101, true)])];
    b.look_at(&told(&at101), &answered, 50);
    assert_eq!(b.stuck(50, 100), BTreeMap::new());
    b.look_at(&told(&at101), &answered, 149);
    assert_eq!(b.stuck(149, 100), BTreeMap::new());
    b.look_at(&told(&at101), &answered, 150);
    assert_eq!(b.stuck(150, 100), BTreeMap::from([(g(1), BTreeSet::from([n(4)]))]));

    // Voter stuck in `tail_guard == true` at `commit == leads.commit` also becomes stuck.
    let mut b = Behind::default();
    let v_members = Members { voters: nodes(&[1, 2, 3]), learners: vec![] };
    let v_leader = GroupStatus { members: Some(v_members.clone()), ..leader_status };
    let v_voter = GroupStatus { members: Some(v_members), ..voter_status };
    let guarded_voter = GroupStatus { tail_guard: true, ..v_voter.clone() };
    let v_statuses = [(n(1), vec![v_leader]), (n(2), vec![v_voter]), (n(3), vec![guarded_voter])];
    let v_answered: BTreeSet<NodeId> = nodes(&[1, 2, 3]).into_iter().collect();
    let v_told = told(&v_statuses);
    b.look_at(&v_told, &v_answered, 0);
    b.look_at(&v_told, &v_answered, 100);
    assert_eq!(b.stuck(100, 100), BTreeMap::from([(g(1), BTreeSet::from([n(3)]))]));
}
