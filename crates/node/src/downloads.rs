//! Files that are not on the local disk (a warm segment past its window or
//! of another group, a block file), downloaded from S3 by the helper: one
//! download per file, whichever groups and lanes of the engine read it.
//!
//! S3 may take seconds, or not answer at all, so a read that waits for it
//! holds no place in [`crate::fds::ReadSlots`] and waits at most
//! [`DOWNLOAD_WAIT_MS`] (`Reads::expire_downloads`): its request is then
//! answered "retry later". The download goes on, and the request finds the
//! copy when it is asked again.

use crate::files::warm_location;
use crate::sink::IoSink;
use plinth_core::cmd::ObjectRef;
use plinth_core::control::Uploaded;
use plinth_core::{cold, FastMap, GroupId, LogIndex, Mono};
use std::collections::VecDeque;

/// A request waits this long for downloads. With `READ_QUEUE_WAIT_MS` before
/// it, it is answered within the client's 1 s attempt timeout, so the client
/// asks again instead of guessing.
pub(crate) const DOWNLOAD_WAIT_MS: u64 = 500;
/// Downloads running at once: each is a whole file (a segment has up to
/// 256 MiB), and more would only share the same link and fill the disk.
const DOWNLOADS_MAX: usize = 64;
/// The helper removes a copy 5 minutes after its download; no read opens it
/// any more a while before that, and its handle is closed then
/// (`DiskReads::drop_old_copies`).
const COPY_KEEP_MS: u64 = 240_000;
/// Copies remembered at most, oldest forgotten first.
const COPIES_MAX: usize = 4_096;

/// How a read gets at a file that is not on the local disk.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Wanted {
    /// Its copy is here.
    Here(String),
    /// Its download runs: the read is counted as waiting (`end_waits`), and
    /// its group hears the end (`Downloads::ended`).
    Coming,
    /// Too many downloads run, or reads wait for them.
    Full,
    /// S3 keeps no file of this name.
    Unknown,
}

struct Running {
    path: String,
    /// The helper's answer names it.
    request: u64,
    /// The groups whose reads wait, each once.
    groups: Vec<GroupId>,
}

/// The downloads of one engine, and the copies they left.
pub(crate) struct Downloads {
    /// At most `DOWNLOADS_MAX`.
    running: Vec<Running>,
    /// Reads waiting, of every group, at most `waiting_max`.
    waiting: usize,
    waiting_max: usize,
    /// Path -> its copy.
    copies: FastMap<String, String>,
    /// The file of each copy, once, and since when it was not looked at: its
    /// handle may be open longer than the copy has a name. Oldest first.
    came: VecDeque<(Mono, String)>,
}

impl Downloads {
    /// At most `waiting_max` reads waiting.
    pub fn new(waiting_max: usize) -> Self {
        Self { running: Vec::new(), waiting: 0, waiting_max, copies: FastMap::default(), came: VecDeque::new() }
    }

    /// A read of `group` needs `path`, which is not on the local disk.
    pub fn want(&mut self, path: &str, group: GroupId, sink: &mut IoSink) -> Wanted {
        if let Some(at) = self.copies.get(path) {
            return Wanted::Here(at.clone());
        }
        if self.waiting >= self.waiting_max {
            return Wanted::Full;
        }
        let full = self.running.len() >= DOWNLOADS_MAX;
        match self.running.iter_mut().find(|d| d.path == path) {
            Some(d) if d.groups.contains(&group) => {}
            Some(d) => d.groups.push(group),
            None if full => return Wanted::Full,
            None => {
                let Some(request) = ask(path, group, sink) else { return Wanted::Unknown };
                self.running.push(Running { path: path.to_string(), request, groups: vec![group] });
            }
        }
        self.waiting += 1;
        Wanted::Coming
    }

    /// `n` reads wait no more: their file came, or they gave up.
    pub fn end_waits(&mut self, n: usize) {
        self.waiting = self.waiting.saturating_sub(n);
    }

    /// The helper answered `request` at `now`: the path if it was a download
    /// of ours, and the groups to tell. The copy is remembered.
    pub fn ended(&mut self, request: u64, result: &Result<String, String>, now: Mono) -> Option<(String, Vec<GroupId>)> {
        let i = self.running.iter().position(|d| d.request == request)?;
        let Running { path, groups, .. } = self.running.swap_remove(i);
        if let Ok(at) = result {
            self.copies.insert(path.clone(), at.clone());
            self.keep_open(path.clone(), now);
        }
        Some((path, groups))
    }

    /// The copy of `path` did not open, or the file at `path` changed.
    pub fn forget(&mut self, path: &str) {
        self.copies.remove(path);
    }

    /// The file of a copy to let go of: one the helper is about to remove
    /// (true), or the oldest past the bound (false). No read opens it any more.
    pub fn next_old(&mut self, now: Mono) -> Option<(String, bool)> {
        let aged = self.came.front().is_some_and(|(at, _)| now >= at.plus_ms(COPY_KEEP_MS));
        if !aged && self.came.len() <= COPIES_MAX {
            return None;
        }
        let (_, path) = self.came.pop_front()?;
        self.copies.remove(&path);
        Some((path, aged))
    }

    /// `next_old` is to name `path` again, as if its copy had come at `now`.
    pub fn keep_open(&mut self, path: String, now: Mono) {
        self.came.retain(|(_, p)| *p != path);
        self.came.push_back((now, path));
    }

    /// Reads waiting, and downloads running.
    #[cfg(test)]
    pub fn counts(&self) -> (usize, usize) {
        (self.waiting, self.running.len())
    }
}

/// Ask the helper for `path` on behalf of the engine; `None` if S3 keeps no
/// file of this name.
fn ask(path: &str, group: GroupId, sink: &mut IoSink) -> Option<u64> {
    if let Some((owner, index)) = warm_location(path) {
        // S3 keeps it under the group named in the path: the source group
        // of an imported key, not necessarily ours.
        return Some(sink.fetch_for(NODE, owner, Uploaded::Warm { index }, None));
    }
    // A block file's path is its S3 key, and its name carries the length and
    // crc the helper checks the download against. With a named key the helper
    // fetches exactly that object and ignores `object` (no contract variant
    // for blocks).
    let id = cold::FileId::parse(path)?;
    let key = ObjectRef { key: path.to_string(), len: id.len, crc: id.crc };
    Some(sink.fetch_for(NODE, group, Uploaded::Warm { index: LogIndex(0) }, Some(key)))
}

/// The engine itself: a download outlives the group that asked first, as
/// others may wait for it (`Uploads::forget`).
const NODE: GroupId = GroupId(0);

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::control::FromEngine;

    const G: GroupId = GroupId(2);
    const H: GroupId = GroupId(3);

    fn seg(i: usize) -> String {
        format!("warm/1/{i:020}.seg")
    }

    fn sink() -> IoSink {
        IoSink::new(Mono(0), 0, 0)
    }

    fn requests(s: &IoSink) -> Vec<u64> {
        s.helper.iter().filter_map(|m| if let FromEngine::Fetch { request, .. } = m { Some(*request) } else { None }).collect()
    }

    #[test]
    fn groups_share_one_download_and_then_its_copy() {
        let mut d = Downloads::new(8);
        let mut s = sink();
        assert_eq!(d.want(&seg(1), G, &mut s), Wanted::Coming);
        assert_eq!(d.want(&seg(1), H, &mut s), Wanted::Coming);
        assert_eq!(d.want(&seg(1), G, &mut s), Wanted::Coming);
        assert_eq!(requests(&s).len(), 1);
        assert_eq!(s.fetch_requesters, vec![(requests(&s)[0], NODE)], "it outlives both groups");
        assert_eq!(d.counts(), (3, 1));
        let copy = Ok("fetch/1".to_string());
        assert_eq!(d.ended(requests(&s)[0] + 1, &copy, s.now), None, "another fetch");
        assert_eq!(d.ended(requests(&s)[0], &copy, s.now), Some((seg(1), vec![G, H])));
        d.end_waits(3);
        assert_eq!(d.counts(), (0, 0));
        assert_eq!(d.want(&seg(1), G, &mut s), Wanted::Here("fetch/1".into()));
        // One that failed leaves no copy: asked for again.
        assert_eq!(d.want(&seg(2), G, &mut s), Wanted::Coming);
        d.ended(requests(&s)[1], &Err("gone".into()), s.now);
        assert_eq!(d.want(&seg(2), G, &mut s), Wanted::Coming);
        assert_eq!(requests(&s).len(), 3);
        assert_eq!(d.want("snap/1/x.snap", G, &mut s), Wanted::Unknown);
    }

    #[test]
    fn a_copy_is_forgotten_before_the_helper_removes_it() {
        let mut d = Downloads::new(8);
        let mut s = sink();
        for i in 1..=2 {
            d.want(&seg(i), G, &mut s);
            d.ended(requests(&s)[i - 1], &Ok(format!("fetch/{i}")), s.now);
            s.now = s.now.plus_ms(1_000);
        }
        s.now = Mono(0).plus_ms(COPY_KEEP_MS);
        assert_eq!(d.next_old(s.now), Some((seg(1), true)));
        assert_eq!(d.next_old(s.now), None);
        assert_eq!(d.want(&seg(2), G, &mut s), Wanted::Here("fetch/2".into()));
        assert_eq!(d.want(&seg(1), G, &mut s), Wanted::Coming, "too old");
        d.forget(&seg(2));
        assert_eq!(d.want(&seg(2), G, &mut s), Wanted::Coming, "bad, or the file changed");
        assert_eq!(requests(&s).len(), 4);
    }

    #[test]
    fn downloads_waiting_reads_and_copies_are_bounded() {
        let mut d = Downloads::new(DOWNLOADS_MAX + 1);
        let mut s = sink();
        for i in 0..DOWNLOADS_MAX {
            assert_eq!(d.want(&seg(i), G, &mut s), Wanted::Coming);
        }
        assert_eq!(d.want(&seg(DOWNLOADS_MAX), G, &mut s), Wanted::Full, "one download too many");
        assert_eq!(d.want(&seg(0), G, &mut s), Wanted::Coming, "it runs already");
        assert_eq!(d.want(&seg(0), G, &mut s), Wanted::Full, "one read too many");
        assert_eq!((d.counts(), requests(&s).len()), ((DOWNLOADS_MAX + 1, DOWNLOADS_MAX), DOWNLOADS_MAX));

        let mut d = Downloads::new(1);
        for i in 0..=COPIES_MAX + 1 {
            let mut s = sink();
            assert_eq!(d.want(&seg(i), G, &mut s), Wanted::Coming);
            d.end_waits(1);
            d.ended(requests(&s)[0], &Ok("fetch/1".into()), s.now);
            while let Some((_, aged)) = d.next_old(s.now) {
                assert!(!aged, "not old, only one too many");
            }
        }
        assert_eq!(d.want(&seg(0), G, &mut sink()), Wanted::Coming, "the oldest went");
        assert!(d.copies.len() <= COPIES_MAX && d.came.len() <= COPIES_MAX);
    }
}
