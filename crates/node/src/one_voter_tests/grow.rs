//! A group of one voter gets its other copies: its engine starts again with
//! `voters = 3`, beside two engines that ran with that from the start
//! (docs/DESIGN.md, "From one voter to three").

use super::*;

const K: Key = Key { kind: plinth_kvtest::KV_KIND, id: 42 };
/// The engine of the group's first copy.
const FIRST: usize = 0;

/// Engine 1 for one voter, with group 1 and the writes 1 to 5, the last two
/// past the snapshot; engines 2 and 3, added later, for three.
fn one_and_two_more() -> Lone {
    let mut c = Lone::new(3, |cfg| {
        let voters = if cfg.node == nid(1) { Voters::ONE } else { Voters::THREE };
        EngineConfig { voters, ..restore_tune(cfg) }
    });
    assert_eq!(c.step(FIRST, create(G1, &[1], &[])), Ok(()));
    c.wait_serving(FIRST, G1, 5_000);
    assert_eq!(c.step(FIRST, Admin::Activate { group: G1, unit: MoveUnit::VShard(K.vshard()), epoch: 1 }), Ok(()));
    write(&mut c, 1..=3);
    let written = c.status(FIRST, G1).applied.0;
    assert!((0..30).any(|_| c.newest_snapshot(G1).is_some_and(|s| s >= written) || c.run_until(1_000, |_, _| false)), "no snapshot");
    write(&mut c, 4..=5);
    c
}

/// Write the values `ids` of the key on the first engine.
fn write(c: &mut Lone, ids: std::ops::RangeInclusive<u64>) {
    for n in ids {
        let r = c.ask(FIRST, n, send(K, n));
        assert!(matches!(r, KvReply::Done { .. }), "{r:?}: {}", c.w.describe());
    }
}

/// How often the key was written, as node `at` reads it.
fn writes(c: &mut Lone, at: usize) -> usize {
    history_len(&c.ask(at, 900, history(K)))
}

/// The first engine's settings with `voters` voters per group.
fn with(c: &Lone, voters: Voters) -> EngineConfig {
    EngineConfig { voters, ..c.w.nodes[FIRST].cfg.clone() }
}

fn change(voters: &[u64], learners: &[u64]) -> Admin {
    let nodes = |ids: &[u64]| ids.iter().map(|n| nid(*n)).collect();
    Admin::ChangeMembers { group: G1, voters: nodes(voters), learners: nodes(learners) }
}

fn last(w: &TestWorld<Kv>, at: usize) -> Option<u64> {
    w.nodes[at].groups.get(&G1).and_then(|g| g.last_index())
}

/// Node `new` gets a copy, as the planner gives it one: a learner until it has
/// the log, then a voter beside `before`.
fn add(c: &mut Lone, new: u64, before: &[u64]) {
    let at = new as usize - 1;
    assert_eq!(c.step(at, Admin::JoinGroup { group: G1 }), Ok(()));
    assert_eq!(c.step(FIRST, change(before, &[new])), Ok(()));
    let more = change(&[before, &[new]].concat(), &[]);
    let voter = (0..20).any(|_| c.step(FIRST, more.clone()).is_ok() || c.run_until(1_000, |_, _| false));
    assert!(voter && c.run_until(5_000, |w, _| last(w, at) == last(w, FIRST)), "{}", c.w.describe());
}

/// The first engine's log files.
fn log_files(c: &Lone) -> BTreeMap<String, Vec<u8>> {
    c.w.disks[FIRST].files.iter().filter(|(p, _)| p.starts_with("log/1/")).map(|(p, b)| (p.clone(), b.clone())).collect()
}

/// Change a bit of the last record in `files`, the first engine's log at some
/// moment, and put it on its disk as it is now.
fn damage(c: &mut Lone, files: &BTreeMap<String, Vec<u8>>) {
    let (path, bytes) = files.iter().next_back().unwrap();
    let end = bytes.iter().rposition(|b| *b != 0).unwrap();
    c.w.disks[FIRST].files.get_mut(path).unwrap()[end] ^= 0x10;
}

/// The group serves on with all its writes, each on the disk before its
/// answer while there is one copy, also if the engine syncs periodically from
/// now on. With three copies the loss of the first engine loses nothing.
#[test]
fn a_group_of_one_voter_gets_its_copies_after_a_restart_with_three() {
    for sync_on_commit in [true, false] {
        let mut c = one_and_two_more();
        let three = EngineConfig { sync_on_commit, ..with(&c, Voters::THREE) };
        c.restart(FIRST, three.clone());
        c.wait_serving(FIRST, G1, 20_000);
        assert_eq!(writes(&mut c, FIRST), 5);
        let syncs = |c: &Lone| c.w.log_syncs.iter().filter(|(n, _, g, _)| (*n, *g) == (FIRST, G1.0)).count();
        for n in 6..=8 {
            let before = syncs(&c);
            write(&mut c, n..=n);
            assert!(syncs(&c) > before, "write {n} not synced (sync on commit: {sync_on_commit})");
        }
        // The power goes: nothing answered is lost, and nobody is waited for.
        c.restart(FIRST, EngineConfig { boot_id: three.boot_id + 1, ..three });
        c.wait_serving(FIRST, G1, 20_000);
        assert_eq!(writes(&mut c, FIRST), 8);
        add(&mut c, 2, &[1]);
        write(&mut c, 9..=9);
        add(&mut c, 3, &[1, 2]);
        write(&mut c, 10..=10);
        c.w.dead.insert(FIRST);
        assert!(c.run_until(20_000, |w, _| serves(w, 1, G1) || serves(w, 2, G1)), "{}", c.w.describe());
        let l = if serves(&c.w, 1, G1) { 1 } else { 2 };
        assert_eq!(writes(&mut c, l), 10, "sync on commit: {sync_on_commit}");
    }
}

/// Damage in the log of the only copy stops an engine for one voter, as nobody
/// else has what is behind it. The change to three does not make that lost.
#[test]
fn a_damaged_only_copy_is_not_cut_after_the_change_to_three() {
    for grown in [false, true] {
        let mut c = one_and_two_more();
        let three = with(&c, Voters::THREE);
        if grown {
            c.restart(FIRST, three.clone());
            c.wait_serving(FIRST, G1, 20_000);
        }
        let before = log_files(&c);
        write(&mut c, 6..=8);
        damage(&mut c, &before);
        let damaged = log_files(&c);
        c.restart(FIRST, three);
        assert!(c.run_until(20_000, |w, _| w.nodes[FIRST].should_exit()), "grown {grown}: {}", c.w.describe());
        assert_eq!(log_files(&c), damaged, "grown {grown}: the log was changed");
    }
}

/// Once others have all of it too, the same damage costs nothing: the engine
/// starts, and takes what it lacks from them.
#[test]
fn a_damaged_first_copy_is_made_whole_by_the_others() {
    let mut c = one_and_two_more();
    let three = with(&c, Voters::THREE);
    c.restart(FIRST, three.clone());
    c.wait_serving(FIRST, G1, 20_000);
    let alone = log_files(&c);
    write(&mut c, 6..=6);
    add(&mut c, 2, &[1]);
    add(&mut c, 3, &[1, 2]);
    write(&mut c, 7..=8);
    assert!(alone.keys().all(|p| log_files(&c).contains_key(p)), "the log of then is gone already");
    damage(&mut c, &alone);
    c.restart(FIRST, three);
    assert!(c.run_until(20_000, |w, _| (0..3).any(|i| serves(w, i, G1))), "{}", c.w.describe());
    let l = (0..3).find(|i| serves(&c.w, *i, G1)).unwrap();
    assert_eq!(writes(&mut c, l), 8);
    assert!(c.run_until(20_000, |w, _| last(w, FIRST) == last(w, l)), "{}", c.w.describe());
    assert!(!c.w.nodes[FIRST].should_exit());
}

/// An engine set back to one voter runs the group as long as that has one
/// copy. With another one on its way or there it stops: the others may have
/// writes it lacks, and it would not ask them.
#[test]
fn an_engine_goes_back_to_one_voter_only_while_there_is_one() {
    let mut c = one_and_two_more();
    let (one, three) = (with(&c, Voters::ONE), with(&c, Voters::THREE));
    c.restart(FIRST, three.clone());
    c.wait_serving(FIRST, G1, 20_000);
    c.restart(FIRST, one.clone());
    c.wait_serving(FIRST, G1, 20_000);
    assert_eq!(writes(&mut c, FIRST), 5);
    c.restart(FIRST, three.clone());
    c.wait_serving(FIRST, G1, 20_000);
    assert_eq!(c.step(FIRST, change(&[1], &[2])), Ok(()));
    for voters in 1..=2 {
        if voters == 2 {
            add(&mut c, 2, &[1]);
        }
        c.restart(FIRST, one.clone());
        assert!(c.run_until(5_000, |w, _| w.nodes[FIRST].should_exit()), "{voters} voters: {}", c.w.describe());
        c.restart(FIRST, three.clone());
        assert!(c.run_until(20_000, |w, _| serves(w, 0, G1) || serves(w, 1, G1)), "{voters} voters: {}", c.w.describe());
        let l = usize::from(serves(&c.w, 1, G1));
        assert_eq!(writes(&mut c, l), 5, "{voters} voters");
    }
}
