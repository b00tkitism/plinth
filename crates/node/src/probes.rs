//! The appends under way to members that raft probes.
//!
//! raft sends a probed member the same append again for every heartbeat it
//! answers: up to `batch_close_bytes` per `heartbeat_ms` and group, also
//! while the first one is still on a long line, or waits for that member's
//! disk (it answers heartbeats before). Here the append goes again only once
//! nothing came of it for a while (`step_answer`).

use plinth_core::Mono;
use raft::eraftpb::Message as RaftMessage;
use raft::{ProgressState, RawNode, Storage};

/// The members raft probes that answered a heartbeat with an append under
/// way: seldom one, at most the group's members.
#[derive(Debug, Default)]
pub(crate) struct Probes(Vec<Probe>);

#[derive(Debug)]
struct Probe {
    member: u64,
    /// The first entry of its append.
    next: u64,
    /// When its first answer after the append came, or the append went again.
    since: Mono,
}

impl Probes {
    /// Step `m`, a member's answer to a heartbeat. If raft probes the member,
    /// the append that it sent goes again only after `wait_ms`.
    pub fn step_answer<S: Storage>(&mut self, raw: &mut RawNode<S>, m: RaftMessage, now: Mono, wait_ms: u64) {
        let member = m.from;
        let probed = raw.raft.prs().get(member).filter(|pr| pr.state == ProgressState::Probe && pr.paused);
        let next = probed.map(|pr| pr.next_idx);
        let holds_back = self.holds_back(member, next, now, wait_ms);
        if holds_back {
            // raft counts the answer, and sends nothing in this state.
            set(raw, member, ProgressState::Snapshot);
        }
        // An error is a message of a removed member: dropped.
        let _ = raw.step(m);
        if holds_back {
            set(raw, member, ProgressState::Probe);
        }
    }

    /// Whether `member`'s append from entry `next` on is not to go again now.
    /// `next`: `None` if none is under way.
    fn holds_back(&mut self, member: u64, next: Option<u64>, now: Mono, wait_ms: u64) -> bool {
        let known = self.0.iter_mut().find(|p| p.member == member && Some(p.next) == next);
        if let Some(p) = known {
            let waits = now < p.since.plus_ms(wait_ms);
            if !waits {
                p.since = now;
            }
            return waits;
        }
        self.0.retain(|p| p.member != member);
        self.0.extend(next.map(|next| Probe { member, next, since: now }));
        next.is_some()
    }
}

/// Put `member`'s progress in `state`, with an append under way.
fn set<S: Storage>(raw: &mut RawNode<S>, member: u64, state: ProgressState) {
    if let Some(pr) = raw.raft.mut_prs().get_mut(member) {
        pr.state = state;
        pr.paused = true;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_append_goes_again_once_nothing_came_of_it() {
        let mut p = Probes::default();
        let mut holds = |member, next, ms: u64| p.holds_back(member, next, Mono(ms * 1_000_000), 300);
        assert!(!holds(2, None, 0), "none under way");
        assert!(holds(2, Some(5), 10));
        assert!(holds(3, Some(5), 200));
        assert!(holds(2, Some(5), 309));
        assert!(!holds(2, Some(5), 310), "nothing came of it");
        assert!(holds(2, Some(5), 320), "sent again just now");
        assert!(holds(3, Some(5), 499), "each member on its own");
        assert!(holds(3, Some(4), 500), "another append");
        assert!(holds(3, Some(4), 799));
        assert!(!holds(3, None, 800));
        assert!(holds(3, Some(4), 900), "a new probe");
        assert_eq!(p.0.len(), 2);
    }
}
