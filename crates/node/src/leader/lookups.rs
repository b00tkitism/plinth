//! The next-segment lookups of one leader's feed
//! (`FromEngine::NextSegment`): one asked of the helper per question,
//! whichever readers wait for it.
//!
//! The helper may have to list S3, which may take seconds, so a reader waits
//! at most [`DOWNLOAD_WAIT_MS`], as for a download (`crate::downloads`), and
//! is then to ask again. The lookup goes on: a reader that asks the same
//! again waits for it too, or finds its answer, kept for a while. So a
//! listing that takes longer than a reader waits still gets it on. The
//! helper answers every lookup in the end: it gives S3 up after a while, and
//! what its link lost is sent again (`crate::uploads`).

use crate::downloads::DOWNLOAD_WAIT_MS;
use plinth_core::{FastMap, GroupId, LogIndex, Mono};
use std::collections::VecDeque;

/// An answer nobody waited for is kept this long: past the wait of a
/// reader told to ask again.
const ANSWER_KEEP_MS: u64 = 10_000;

/// What a lookup asks: the fields of `FromEngine::NextSegment`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Question {
    /// Whose segments.
    pub owner: GroupId,
    pub after: LogIndex,
    pub read: LogIndex,
    pub below: Option<LogIndex>,
}

/// A lookup asked of the helper.
struct Asked {
    request: u64,
    /// The segment it named, once it answered with nobody waiting.
    answer: Option<(Mono, Option<LogIndex>)>,
}

/// What `Lookups::want` did with a reader.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Wanted<W> {
    /// It waits for the helper.
    Waits,
    /// The answer is here: the segment named.
    Named(W, Option<LogIndex>),
    /// Too many lookups run.
    Full(W),
}

/// The lookups of one leader, and the readers (`W`) that wait for them.
pub(crate) struct Lookups<W> {
    /// Oldest first.
    waiting: VecDeque<(Mono, Question, W)>,
    asked: FastMap<Question, Asked>,
    /// Most lookups asked, answers kept included.
    max: usize,
}

impl<W> Lookups<W> {
    pub fn new(max: usize) -> Self {
        Self { waiting: VecDeque::new(), asked: FastMap::default(), max }
    }

    /// Readers waiting.
    pub fn waiting(&self) -> usize {
        self.waiting.len()
    }

    /// Reader `w` wants the answer to `q`; `ask` asks the helper, if it is
    /// not asked already, and returns the request.
    pub fn want(&mut self, q: Question, w: W, now: Mono, ask: impl FnOnce() -> u64) -> Wanted<W> {
        match self.asked.get(&q) {
            Some(Asked { answer: Some((_, named)), .. }) => {
                let named = *named;
                self.asked.remove(&q);
                return Wanted::Named(w, named);
            }
            Some(_) => {}
            None if self.asked.len() >= self.max => return Wanted::Full(w),
            None => {
                self.asked.insert(q, Asked { request: ask(), answer: None });
            }
        }
        self.waiting.push_back((now, q, w));
        Wanted::Waits
    }

    /// The helper answered `request`: the readers that wait for it, or
    /// `None` if it is not ours. Without any, a segment named is kept for the
    /// next (an error is not: the next asks anew).
    pub fn answered(&mut self, request: u64, result: &Result<Option<LogIndex>, String>, now: Mono) -> Option<Vec<W>> {
        let q = *self.asked.iter().find(|(_, a)| a.request == request)?.0;
        let (ours, others): (VecDeque<_>, _) = std::mem::take(&mut self.waiting).into_iter().partition(|(_, of, _)| *of == q);
        self.waiting = others;
        match result {
            Ok(named) if ours.is_empty() => {
                self.asked.insert(q, Asked { request, answer: Some((now, *named)) });
            }
            _ => {
                self.asked.remove(&q);
            }
        }
        Some(ours.into_iter().map(|(_, _, w)| w).collect())
    }

    /// The readers that waited `DOWNLOAD_WAIT_MS`, and wait no more. The
    /// lookups go on; answers kept long enough are dropped.
    pub fn expire(&mut self, now: Mono) -> Vec<W> {
        let mut late = Vec::new();
        while self.waiting.front().is_some_and(|(at, ..)| now >= at.plus_ms(DOWNLOAD_WAIT_MS)) {
            late.extend(self.waiting.pop_front().map(|(_, _, w)| w));
        }
        self.asked.retain(|_, a| a.answer.is_none_or(|(at, _)| now < at.plus_ms(ANSWER_KEEP_MS)));
        late
    }

    /// The leadership is over: every reader waiting. No answer is ours any
    /// more.
    pub fn abandon(&mut self) -> Vec<W> {
        self.asked.clear();
        std::mem::take(&mut self.waiting).into_iter().map(|(_, _, w)| w).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn q(after: u64) -> Question {
        Question { owner: GroupId(1), after: LogIndex(after), read: LogIndex(after), below: None }
    }

    fn no_ask() -> u64 {
        panic!("asked again")
    }

    #[test]
    fn readers_share_a_lookup_and_each_question_is_its_own() {
        let mut l = Lookups::new(8);
        let t = Mono(0);
        assert_eq!(l.want(q(1), 'a', t, || 10), Wanted::Waits);
        assert_eq!(l.want(q(2), 'b', t, || 11), Wanted::Waits);
        assert_eq!(l.want(q(1), 'c', t, no_ask), Wanted::Waits);
        for other in [Question { owner: GroupId(2), ..q(1) }, Question { read: LogIndex(0), ..q(1) }, Question { below: Some(LogIndex(9)), ..q(1) }] {
            let mut asked = false;
            l.want(other, 'd', t, || {
                asked = true;
                20 + other.owner.0
            });
            assert!(asked, "{other:?}");
        }
        assert_eq!(l.waiting(), 6);
        assert_eq!(l.answered(99, &Ok(None), t), None, "not ours");
        assert_eq!(l.answered(10, &Ok(Some(LogIndex(5))), t), Some(vec!['a', 'c']));
        assert_eq!(l.answered(10, &Ok(None), t), None, "answered before");
        assert_eq!(l.answered(11, &Err("away".into()), t), Some(vec!['b']));
        assert_eq!(l.want(q(1), 'a', t, || 12), Wanted::Waits, "served its readers: asked anew");
        assert_eq!(l.abandon().len(), 4);
        assert_eq!((l.answered(12, &Ok(None), t), l.waiting()), (None, 0));
    }

    #[test]
    fn an_answer_that_comes_late_serves_the_next_reader_once() {
        let mut l = Lookups::new(8);
        let at = |ms| Mono(0).plus_ms(ms);
        l.want(q(1), 'a', at(0), || 10);
        l.want(q(1), 'b', at(1), no_ask);
        assert_eq!(l.expire(at(DOWNLOAD_WAIT_MS - 1)), vec![]);
        assert_eq!(l.expire(at(DOWNLOAD_WAIT_MS)), vec!['a']);
        assert_eq!(l.expire(at(DOWNLOAD_WAIT_MS + 1)), vec!['b']);
        assert_eq!(l.answered(10, &Ok(Some(LogIndex(5))), at(1_000)), Some(vec![]));
        assert_eq!(l.want(q(1), 'c', at(2_000), no_ask), Wanted::Named('c', Some(LogIndex(5))));
        assert_eq!(l.want(q(1), 'd', at(2_000), || 11), Wanted::Waits, "once");
        // An error is not kept, and an answer not for ever.
        l.expire(at(3_000));
        assert_eq!(l.answered(11, &Err("away".into()), at(3_000)), Some(vec![]));
        assert_eq!(l.want(q(1), 'e', at(3_000), || 12), Wanted::Waits);
        l.expire(at(4_000));
        l.answered(12, &Ok(None), at(4_000));
        l.expire(at(4_000 + ANSWER_KEEP_MS));
        assert_eq!(l.want(q(1), 'f', at(4_000 + ANSWER_KEEP_MS), || 13), Wanted::Waits);
    }

    #[test]
    fn lookups_are_bounded() {
        let mut l = Lookups::new(2);
        let t = Mono(0);
        for i in 0..2 {
            assert_eq!(l.want(q(i), i, t, || i), Wanted::Waits);
        }
        l.expire(t.plus_ms(DOWNLOAD_WAIT_MS));
        assert_eq!(l.want(q(7), 7, t, no_ask), Wanted::Full(7), "they still run");
        assert_eq!(l.want(q(1), 8, t, no_ask), Wanted::Waits);
        l.answered(0, &Err("away".into()), t);
        assert_eq!(l.want(q(7), 7, t, || 9), Wanted::Waits);
    }
}
