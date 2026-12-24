//! The files of groups this engine is no longer a member of
//! (`PeerMsg::NotMember`), removed one group at a time.
//!
//! A marker `log/<group>.left` is durable before the first file goes and
//! until the last one is gone for good: a start that finds one does not
//! start the group, whose log may be there in part, but goes on removing.
//! While a group is listed here, a create, join or restore of it is refused:
//! its files would go too.
//!
//! A segment or block file here may be the last copy of one that S3 lost, so
//! the files go only once the helper answered that S3 holds them
//! (`FromEngine::Leaving`).
//!
//! The helper may still be downloading a snapshot of the group meanwhile, and
//! leave it here. So this engine looks now and then for files of groups it
//! has no log of, and removes them the same way.
//!
//! What stays for good is a note, the empty file
//! `log/<group>.past-<term>-<last term>-<last index>` ([`Past`]). The engine
//! may join the group again, and a member that was away since before the
//! group moved on may still count it as a voter: without the note, that one
//! could win its vote and lead a group of old members beside the real one
//! (sim seed 101022564).

use crate::sink::IoSink;
use plinth_core::control::FromEngine;
use plinth_core::io::{tag, IoError, Output};
use plinth_core::{GroupId, Mono};
use std::collections::{BTreeSet, VecDeque};

/// The suffix of the marker in `log/`.
pub(crate) const LEFT: &str = ".left";
/// Between the group and the numbers in a note's name in `log/`.
const PAST: &str = ".past-";
/// Where a group has files (`<kind>/<group>/`). The log goes last: without
/// its marker, a start would take what is left of it for a member.
const KINDS: [&str; 4] = ["snap", "warm", "runs", "log"];
/// The directories looked through for groups that are not here, the one that
/// tells which are here last: a group that starts meanwhile is seen there.
const LOOKS: [&str; 4] = ["snap", "warm", "runs", "log"];
/// How often.
pub(crate) const LOOK_MS: u64 = 60_000;
/// Wait before a group whose removal failed is tried again.
const RETRY_MS: u64 = 1_000;
/// Wait before the helper is asked again.
const ASK_MS: u64 = 10_000;

fn marker(group: GroupId) -> String {
    format!("log/{}{LEFT}", group.0)
}

/// What an engine remembers of a group it left. Every later leader has a
/// log at least as long: the one that said this engine is no member had
/// committed an entry of its own term, newer than anything here.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Past {
    /// Term and index of the last log entry.
    pub last: (u64, u64),
    /// The term; it may have voted in it.
    pub term: u64,
}

impl Past {
    /// All that `self` and `other` know.
    pub fn and(self, other: Self) -> Self {
        Self { last: self.last.max(other.last), term: self.term.max(other.term) }
    }

    fn path(&self, group: GroupId) -> String {
        format!("log/{}{PAST}{}-{}-{}", group.0, self.term, self.last.0, self.last.1)
    }

    /// The group and note of a name in `log/`.
    pub fn of_name(name: &str) -> Option<(GroupId, Self)> {
        let (group, numbers) = name.split_once(PAST)?;
        let mut n = numbers.split('-').map(|n| n.parse::<u64>().ok());
        let past = Self { term: n.next()??, last: (n.next()??, n.next()??) };
        n.next().is_none().then_some((GroupId(group.parse().ok()?), past))
    }
}

/// What the running file operation does.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Step {
    Note(Past),
    Mark,
    SyncMark,
    /// In the directory of `KINDS[k]`: list it, remove the files, then the
    /// directory, and sync that.
    List(usize),
    Remove(usize, Vec<String>),
    RemoveDir(usize),
    SyncDir(usize),
    Unmark,
    /// Remove a note that the newest one covers.
    Forget(Past),
    SyncUnmarked,
}

/// A group whose files go.
struct Leave {
    group: GroupId,
    /// What its member knew.
    past: Past,
    /// The id of the question to the helper.
    request: u64,
    /// The marker is durable: the helper is asked.
    marked: bool,
    /// The helper answered that S3 holds the files.
    stored: bool,
    /// When the helper is asked (again).
    ask_at: Mono,
}

/// The groups whose files go.
#[derive(Default)]
pub(crate) struct Leaves {
    /// The first is worked on.
    groups: VecDeque<Leave>,
    /// The notes in `log/`.
    notes: BTreeSet<(GroupId, Past)>,
    /// The running operation's token sequence and what it does.
    step: Option<(u64, Step)>,
    /// Not before this, after a failure.
    not_before: Mono,
    look: Look,
}

/// The search for files of groups that are not here.
#[derive(Default)]
struct Look {
    /// The running listing's token sequence, and of which of `LOOKS`.
    listing: Option<(u64, usize)>,
    /// The groups with files found so far.
    found: BTreeSet<GroupId>,
    /// When the next one starts, from the first call on.
    at: Option<Mono>,
}

impl Leaves {
    /// Whether files of `group` are still to go.
    pub fn contains(&self, group: GroupId) -> bool {
        self.groups.iter().any(|l| l.group == group)
    }

    /// A note found at start.
    pub fn found(&mut self, group: GroupId, past: Past) {
        self.notes.insert((group, past));
    }

    fn notes_of(&self, group: GroupId) -> impl Iterator<Item = Past> + '_ {
        self.notes.range((group, Past::default())..).take_while(move |(g, _)| *g == group).map(|(_, p)| *p)
    }

    /// What this engine knew of `group` as it left it, if it ever did.
    pub fn past(&self, group: GroupId) -> Past {
        self.notes_of(group).fold(Past::default(), Past::and)
    }

    /// Whether `seq` is the token of the running operation.
    pub fn owns(&self, seq: u64) -> bool {
        self.step.as_ref().is_some_and(|(s, _)| *s == seq)
    }

    /// Remove the files of `group`, which is closed here and knew `past`.
    pub fn add(&mut self, group: GroupId, past: Past, sink: &mut IoSink) {
        if !self.contains(group) {
            let request = sink.next_id();
            self.groups.push_back(Leave { group, past, request, marked: false, stored: false, ask_at: sink.now });
        }
        self.start(sink);
    }

    /// Go on with the first group that does not wait for the helper, unless
    /// an operation runs or the wait after a failure is not over (called
    /// again every second).
    pub fn start(&mut self, sink: &mut IoSink) {
        if self.step.is_some() || sink.now < self.not_before {
            return;
        }
        let Some(at) = self.groups.iter().position(|l| l.stored || !l.marked) else { return };
        self.groups.swap(0, at);
        let Some(Leave { group, past, marked, .. }) = self.groups.front() else { return };
        let past = past.and(self.past(*group));
        let noted = past == Past::default() || self.notes.contains(&(*group, past));
        self.issue(if *marked { Step::List(0) } else if noted { Step::Mark } else { Step::Note(past) }, sink);
    }

    /// Start to look for files of groups that are not here, if it is time.
    pub fn look(&mut self, sink: &mut IoSink) {
        let at = *self.look.at.get_or_insert(sink.now.plus_ms(LOOK_MS));
        if sink.now >= at && self.look.listing.is_none() {
            self.look.at = Some(sink.now.plus_ms(LOOK_MS));
            self.look.found.clear();
            self.list(0, sink);
        }
    }

    fn list(&mut self, k: usize, sink: &mut IoSink) {
        let token = sink.token(tag::META, GroupId(0));
        self.look.listing = Some((token.seq, k));
        sink.out.push(Output::List { token, path: LOOKS[k].into() });
    }

    /// Whether `seq` is the token of the running listing of [`Self::look`].
    pub fn looks(&self, seq: u64) -> bool {
        self.look.listing.is_some_and(|(s, _)| s == seq)
    }

    /// That listing ended. Without one of `log/` nothing is removed.
    /// `here`: whether this engine has the group (its log may be about to be
    /// made).
    pub fn looked(&mut self, result: Result<Vec<String>, IoError>, here: impl Fn(GroupId) -> bool, sink: &mut IoSink) {
        let Some((_, k)) = self.look.listing.take() else { return };
        if k + 1 < LOOKS.len() {
            let names = result.unwrap_or_default();
            self.look.found.extend(names.iter().filter_map(|n| n.parse().ok()).map(GroupId));
            self.list(k + 1, sink);
            return;
        }
        let Ok(names) = result else { return };
        // A log, or the marker of a group that left or was dropped (whose
        // files stay). A note says nothing of files.
        let known = names.iter().filter(|n| Past::of_name(n).is_none() && !n.ends_with(crate::takeover::ALONE));
        let known: BTreeSet<GroupId> = known.filter_map(|n| n.split('.').next()?.parse().ok()).map(GroupId).collect();
        for group in std::mem::take(&mut self.look.found) {
            if !known.contains(&group) && !here(group) {
                self.add(group, Past::default(), sink);
            }
        }
    }

    /// The questions to ask the helper now.
    pub fn questions(&mut self, now: Mono) -> Vec<FromEngine> {
        let due = self.groups.iter_mut().filter(|l| l.marked && !l.stored && now >= l.ask_at);
        due.map(|l| {
            l.ask_at = now.plus_ms(ASK_MS);
            FromEngine::Leaving { request: l.request, group: l.group }
        })
        .collect()
    }

    /// The helper answered `request`: S3 holds the files.
    pub fn stored(&mut self, request: u64, sink: &mut IoSink) {
        for l in self.groups.iter_mut().filter(|l| l.marked && l.request == request) {
            l.stored = true;
        }
        self.start(sink);
    }

    fn issue(&mut self, step: Step, sink: &mut IoSink) {
        let Some(group) = self.groups.front().map(|l| l.group) else { return };
        let token = sink.token(tag::META, GroupId(0));
        let dir = |k: usize| format!("{}/{}", KINDS[k], group.0);
        sink.out.push(match &step {
            Step::Note(past) => Output::Open { token, path: past.path(group), create: true },
            Step::Mark => Output::Open { token, path: marker(group), create: true },
            Step::SyncMark | Step::SyncUnmarked => Output::SyncDir { token, path: "log".into() },
            Step::List(k) => Output::List { token, path: dir(*k) },
            Step::Remove(k, names) => Output::Remove { token, path: format!("{}/{}", dir(*k), names.last().map_or("", String::as_str)) },
            Step::RemoveDir(k) => Output::RemoveDir { token, path: dir(*k) },
            Step::SyncDir(k) => Output::SyncDir { token, path: KINDS[*k].into() },
            Step::Unmark => Output::Remove { token, path: marker(group) },
            Step::Forget(past) => Output::Remove { token, path: past.path(group) },
        });
        self.step = Some((token.seq, step));
    }

    /// The running operation finished, a listing with the names it found.
    /// The group whose last file is gone for good now, if any; or why the
    /// first group's turn ended without that.
    pub fn done(&mut self, result: Result<Vec<String>, IoError>, sink: &mut IoSink) -> Result<Option<GroupId>, String> {
        let (Some((_, step)), Some(group)) = (self.step.take(), self.groups.front().map(|l| l.group)) else { return Ok(None) };
        // The first note that is not the newest.
        let forget = |l: &Self| l.notes_of(group).find(|p| *p != l.past(group)).map_or(Step::SyncUnmarked, Step::Forget);
        let after = |k: usize| if k + 1 < KINDS.len() { Step::List(k + 1) } else { Step::Unmark };
        let next = match (step, result) {
            (Step::Note(past), Ok(_)) => {
                self.notes.insert((group, past));
                Step::Mark
            }
            (Step::Mark, Ok(_)) => Step::SyncMark,
            (Step::SyncMark, Ok(_)) => {
                if let Some(l) = self.groups.front_mut() {
                    l.marked = true;
                }
                self.start(sink);
                return Ok(None);
            }
            (Step::List(k), Ok(names)) if !names.is_empty() => Step::Remove(k, names),
            (Step::List(k), Ok(_)) => Step::RemoveDir(k),
            // Gone already: maybe by a removal that is not durable yet.
            (Step::List(k) | Step::RemoveDir(k), Err(IoError::NotFound)) => Step::SyncDir(k),
            (Step::Remove(k, mut names), Ok(_) | Err(IoError::NotFound)) => {
                names.pop();
                // Listed again at the end: the helper may have added one.
                if names.is_empty() { Step::List(k) } else { Step::Remove(k, names) }
            }
            (Step::RemoveDir(k), Ok(_)) => Step::SyncDir(k),
            // No such kind of file on this engine.
            (Step::SyncDir(k), Ok(_) | Err(IoError::NotFound)) => after(k),
            (Step::Unmark, Ok(_) | Err(IoError::NotFound)) => forget(self),
            (Step::Forget(past), Ok(_) | Err(IoError::NotFound)) => {
                self.notes.remove(&(group, past));
                forget(self)
            }
            (Step::SyncUnmarked, Ok(_)) => {
                self.groups.pop_front();
                self.start(sink);
                return Ok(Some(group));
            }
            (step, Err(e)) => {
                self.not_before = sink.now.plus_ms(RETRY_MS);
                self.groups.rotate_left(1);
                return Err(format!("group {}: {step:?}: {e:?}", group.0));
            }
        };
        self.issue(next, sink);
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::io::Token;
    use std::collections::{BTreeMap, BTreeSet};

    const G: GroupId = GroupId(7);
    const KNEW: Past = Past { last: (3, 40), term: 5 };

    /// What is left: the other group's file, and the note.
    fn rest() -> BTreeSet<String> {
        BTreeSet::from(["log/70/1.log".to_string(), "log/7.past-5-3-40".to_string()])
    }

    /// A disk whose names reach it for good only with a directory sync, as
    /// after a power loss; `fail` is the operation (counted from 0) that
    /// fails.
    #[derive(Clone, Default)]
    struct Disk {
        now: BTreeSet<String>,
        synced: BTreeSet<String>,
        ops: usize,
        fail: Option<usize>,
    }

    impl Disk {
        /// Group 7's files, and one of group 70, which is not to go.
        fn new() -> Self {
            let names = ["log/7/1.log", "log/7/2.log", "log/70/1.log", "snap/7/1.snap", "warm/7/1.seg", "warm/7/floor"];
            let now: BTreeSet<String> = names.iter().map(|n| n.to_string()).collect();
            Self { synced: now.clone(), now, ..Self::default() }
        }
        fn under(&self, dir: &str) -> Vec<String> {
            self.now.iter().filter_map(|n| n.strip_prefix(&format!("{dir}/"))).map(str::to_string).collect()
        }
        fn run(&mut self, o: &Output) -> (u64, Result<Vec<String>, IoError>) {
            let n = self.ops;
            self.ops += 1;
            let bad = self.fail == Some(n);
            let seq = |t: &Token| t.seq;
            match o {
                Output::Open { token, .. } | Output::SyncDir { token, .. } | Output::List { token, .. } | Output::Remove { token, .. } | Output::RemoveDir { token, .. } if bad => {
                    (seq(token), Err(IoError::Os(5)))
                }
                Output::Open { token, path, create: true } => {
                    self.now.insert(path.clone());
                    (seq(token), Ok(vec![]))
                }
                Output::SyncDir { token, path } => {
                    // Every change under it so far.
                    self.synced.retain(|n| !n.starts_with(&format!("{path}/")) || self.now.contains(n));
                    self.synced.extend(self.now.iter().filter(|n| n.starts_with(&format!("{path}/"))).cloned());
                    (seq(token), Ok(vec![]))
                }
                Output::List { token, path } => {
                    let names = self.under(path);
                    (seq(token), if names.is_empty() && *path == "runs/7" { Err(IoError::NotFound) } else { Ok(names) })
                }
                Output::Remove { token, path } => (seq(token), if self.now.remove(path) { Ok(vec![]) } else { Err(IoError::NotFound) }),
                Output::RemoveDir { token, path } => (seq(token), if self.under(path).is_empty() { Ok(vec![]) } else { Err(IoError::Os(39)) }),
                other => panic!("{other:?}"),
            }
        }
        fn has_log(&self, names: &BTreeSet<String>) -> bool {
            names.iter().any(|n| n.starts_with("log/7/"))
        }
        fn power_loss(&mut self) {
            self.now = self.synced.clone();
        }
    }

    /// Run until nothing is left to do, or `ops` operations ran; the groups
    /// done and the failures.
    fn run(l: &mut Leaves, d: &mut Disk, s: &mut IoSink, ops: usize) -> (Vec<GroupId>, usize) {
        let (mut done, mut failed) = (Vec::new(), 0);
        for _ in 0..ops {
            for question in l.questions(s.now) {
                let FromEngine::Leaving { request, group } = question else { panic!("{question:?}") };
                assert!(d.synced.contains(&marker(group)), "nothing goes before the answer");
                let running = s.out.len();
                l.stored(u64::MAX, s);
                assert_eq!(s.out.len(), running, "no answer to this question");
                l.stored(request, s);
            }
            let Some(o) = s.out.pop() else { break };
            assert!(s.out.is_empty(), "one operation at a time");
            let (seq, result) = d.run(&o);
            assert!(l.owns(seq));
            match l.done(result, s) {
                Ok(g) => done.extend(g),
                Err(_) => failed += 1,
            }
        }
        (done, failed)
    }

    #[test]
    fn every_file_of_the_group_goes_and_nothing_else() {
        let (mut l, mut d, mut s) = (Leaves::default(), Disk::new(), IoSink::new(Mono(0), 0, 0));
        l.add(G, KNEW, &mut s);
        l.add(G, KNEW, &mut s);
        assert!(l.contains(G));
        assert_eq!(run(&mut l, &mut d, &mut s, 1_000), (vec![G], 0));
        assert_eq!(d.now, rest());
        assert_eq!(d.synced, d.now, "for good");
        assert!(!l.contains(G));
        l.start(&mut s);
        assert!(s.out.is_empty());
    }

    #[test]
    fn a_power_loss_at_any_step_leaves_a_member_or_a_marker() {
        let steps = {
            let (mut l, mut d, mut s) = (Leaves::default(), Disk::new(), IoSink::new(Mono(0), 0, 0));
            l.add(G, KNEW, &mut s);
            run(&mut l, &mut d, &mut s, 1_000);
            d.ops
        };
        for at in 0..=steps {
            let (mut l, mut d, mut s) = (Leaves::default(), Disk::new(), IoSink::new(Mono(0), 0, 0));
            let whole = d.now.clone();
            l.add(G, KNEW, &mut s);
            run(&mut l, &mut d, &mut s, at);
            d.power_loss();
            let marked = d.now.contains("log/7.left");
            let noted = d.now.contains("log/7.past-5-3-40");
            assert!(marked || d.has_log(&d.now) || noted, "after {at}: {:?}", d.now);
            assert!(marked || !d.has_log(&d.now) || whole.is_subset(&d.now), "after {at}: {:?}", d.now);
            if marked {
                // The next start goes on: it knows no more than the notes.
                assert!(noted, "after {at}: {:?}", d.now);
                let (mut l, mut s) = (Leaves::default(), IoSink::new(Mono(0), 0, 0));
                for (g, p) in d.now.iter().filter_map(|n| Past::of_name(n.strip_prefix("log/")?)) {
                    l.found(g, p);
                }
                l.add(G, Past::default(), &mut s);
                assert_eq!(run(&mut l, &mut d, &mut s, 1_000), (vec![G], 0));
                assert_eq!(d.synced, rest(), "after {at}");
            }
        }
    }

    #[test]
    fn a_failed_step_is_tried_again_after_a_wait() {
        for at in 0..14 {
            let (mut l, mut d, mut s) = (Leaves::default(), Disk::new(), IoSink::new(Mono(0), 0, 0));
            d.fail = Some(at);
            l.add(G, KNEW, &mut s);
            l.add(GroupId(8), Past::default(), &mut s);
            let (done, failed) = run(&mut l, &mut d, &mut s, 1_000);
            assert_eq!((done.len(), failed), (0, 1), "at {at}");
            l.start(&mut s);
            assert!(s.out.is_empty(), "not at once");
            let mut s = IoSink::new(Mono(0).plus_ms(RETRY_MS), 1_000, 0);
            l.start(&mut s);
            let (done, failed) = run(&mut l, &mut d, &mut s, 1_000);
            assert_eq!((done.into_iter().collect(), failed), (BTreeSet::from([G, GroupId(8)]), 0), "at {at}");
            assert_eq!(d.synced, rest());
        }
    }

    /// S3 does not get the files of one group: they stay, its question comes
    /// again, and another group's files go meanwhile.
    #[test]
    fn a_group_that_waits_for_s3_holds_up_no_other() {
        let (mut l, mut d, mut s) = (Leaves::default(), Disk::new(), IoSink::new(Mono(0), 0, 0));
        d.now.insert("log/8/1.log".to_string());
        l.add(G, KNEW, &mut s);
        l.add(GroupId(8), KNEW, &mut s);
        let mut asked = Vec::new();
        while let Some(o) = s.out.pop() {
            let (_, result) = d.run(&o);
            assert!(l.done(result, &mut s).is_ok());
            for question in l.questions(s.now) {
                let FromEngine::Leaving { request, group } = question else { panic!("{question:?}") };
                asked.push((group, request));
                if group != G {
                    l.stored(request, &mut s);
                }
            }
        }
        assert_eq!(asked.iter().map(|(g, _)| g.0).collect::<Vec<_>>(), [7, 8]);
        assert!(l.contains(G) && !l.contains(GroupId(8)));
        assert!(d.now.contains("warm/7/1.seg") && !d.now.contains("log/8/1.log"));
        assert!(l.questions(Mono(0).plus_ms(ASK_MS - 1)).is_empty());
        let again = l.questions(Mono(0).plus_ms(ASK_MS));
        assert_eq!(again, [FromEngine::Leaving { request: asked[0].1, group: G }], "the same question");
    }

    #[test]
    fn a_file_added_meanwhile_goes_too() {
        let (mut l, mut d, mut s) = (Leaves::default(), Disk::new(), IoSink::new(Mono(0), 0, 0));
        l.add(G, KNEW, &mut s);
        let mut added = BTreeMap::from([("snap/7", "snap/7/2.snap"), ("warm/7", "warm/7/2.seg")]);
        for _ in 0..1_000 {
            for question in l.questions(s.now) {
                let FromEngine::Leaving { request, .. } = question else { panic!("{question:?}") };
                l.stored(request, &mut s);
            }
            let Some(o) = s.out.pop() else { break };
            if let Output::Remove { path, .. } = &o {
                let dir = path.rsplit_once('/').map_or("", |(d, _)| d).to_string();
                d.now.extend(added.remove(dir.as_str()).map(str::to_string));
            }
            let (_, result) = d.run(&o);
            assert!(l.done(result, &mut s).is_ok());
        }
        assert!(added.is_empty());
        assert_eq!(d.now, rest());
    }

    #[test]
    fn a_note_holds_all_that_was_known_and_older_ones_go() {
        let (mut l, mut d, mut s) = (Leaves::default(), Disk::new(), IoSink::new(Mono(0), 0, 0));
        assert_eq!(l.past(G), Past::default());
        for (last, term, all) in [((3, 40), 5, "5-3-40"), ((2, 90), 9, "9-3-40"), ((3, 40), 9, "9-3-40"), ((0, 0), 0, "9-3-40"), ((9, 1), 9, "9-9-1")] {
            l.add(G, Past { last, term }, &mut s);
            assert_eq!(run(&mut l, &mut d, &mut s, 1_000), (vec![G], 0));
            let note = format!("7.past-{all}");
            assert_eq!(d.synced, BTreeSet::from(["log/70/1.log".to_string(), format!("log/{note}")]));
            assert_eq!(Past::of_name(&note), Some((G, l.past(G))));
        }
        for bad in ["7", "7.left", "7.past-", "7.past-1-2", "7.past-1-2-3-4", "x.past-1-2-3", "7.past-1-2-x"] {
            assert_eq!(Past::of_name(bad), None, "{bad}");
        }
    }
}
