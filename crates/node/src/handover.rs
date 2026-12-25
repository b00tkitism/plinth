//! Handing the leadership on when this member cannot load the group: its log
//! starts after a snapshot that is not on its disk, and the stores are away
//! or hold a damaged file of the chain.
//!
//! The leader asks the voters (`PeerMsg::LoadAsk`). One that has all it needs
//! on its own disk says so (`PeerMsg::LoadsAlone`) and gets the leadership;
//! the others say nothing. A chain that a restore here refused once does not
//! count any more, so members with damaged files never pass the leadership
//! back and forth.

use crate::files;
use crate::sink::IoSink;
use plinth_core::io::{tag, IoError, Output};
use plinth_core::{GroupId, LogIndex, NodeId};

/// What this member tells a leader that cannot load.
#[derive(Default)]
pub(crate) struct OwnFiles {
    /// The listing of the group's snapshots under way: its token, and the
    /// leader that asked.
    listing: Option<(u64, NodeId)>,
    /// The newest local snapshot chain a restore refused.
    refused: LogIndex,
}

impl OwnFiles {
    /// A restore of the local chain at `index` refused it (0: none did).
    pub fn refused(&mut self, index: LogIndex) {
        self.refused = self.refused.max(index);
    }

    /// The leader `by` asked: look at the disk.
    pub fn asked(&mut self, group: GroupId, by: NodeId, sink: &mut IoSink) {
        let token = sink.token(tag::SNAPSHOT, group);
        sink.out.push(Output::List { token, path: files::snap_dir(group) });
        self.listing = Some((token.seq, by));
    }

    /// Whether the listing with token `seq` is the one under way.
    pub fn owns(&self, seq: u64) -> bool {
        self.listing.is_some_and(|(s, _)| s == seq)
    }

    /// The listing came. Returns whom to tell that this member, whose log
    /// starts after `needed`, loads `group` without the stores.
    pub fn on_listed(&mut self, group: GroupId, result: Result<Vec<String>, IoError>, needed: LogIndex) -> Option<NodeId> {
        let (_, by) = self.listing.take()?;
        let names = match result {
            Ok(names) => names,
            Err(IoError::NotFound) => Vec::new(),
            Err(_) => return None,
        };
        self.loads_alone(group, &names, needed).then_some(by)
    }

    /// As `Leader::on_listed` decides: the local chain reaches the log's
    /// start and has its side part, or the whole log is here.
    fn loads_alone(&self, group: GroupId, names: &[String], needed: LogIndex) -> bool {
        let (chain, index) = files::restore_chain(group, names);
        if chain.is_empty() {
            return needed == LogIndex(0);
        }
        let taken = needed == LogIndex(0) || index > self.refused;
        index >= needed && taken && files::local_side(group, names, index).is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::Mono;

    const G: GroupId = GroupId(1);

    fn names(names: &[&str]) -> Vec<String> {
        names.iter().filter_map(|n| n.split_once('.')).map(|(i, kind)| format!("{i:0>20}.{kind}")).collect()
    }

    #[test]
    fn a_member_loads_alone_with_a_whole_chain_or_the_whole_log() {
        let own = OwnFiles::default();
        let alone = |n: &[&str], needed| own.loads_alone(G, &names(n), LogIndex(needed));
        assert!(alone(&[], 0), "a group with no snapshot yet");
        assert!(!alone(&[], 5));
        assert!(alone(&["5.snap", "5.sec"], 5));
        assert!(alone(&["3.snap", "5.snap", "5.sec"], 4));
        assert!(!alone(&["5.snap", "5.sec"], 6), "the log starts after 6");
        assert!(!alone(&["5.snap", "4.sec"], 5), "no side part of 5");
    }

    #[test]
    fn a_refused_chain_counts_only_with_the_whole_log() {
        let mut own = OwnFiles::default();
        own.refused(LogIndex(5));
        own.refused(LogIndex(0));
        let alone = |n: &[&str], needed| own.loads_alone(G, &names(n), LogIndex(needed));
        assert!(!alone(&["5.snap", "5.sec"], 5));
        assert!(alone(&["5.snap", "5.sec"], 0), "the log is replayed instead");
        assert!(alone(&["5.snap", "6.snap", "6.sec"], 5), "a newer one");
    }

    #[test]
    fn only_its_own_listing_is_answered_and_once() {
        let mut own = OwnFiles::default();
        let mut sink = IoSink::new(Mono(0), 0, 0);
        assert_eq!(own.on_listed(G, Ok(vec![]), LogIndex(0)), None, "nobody asked");
        own.asked(G, NodeId(3), &mut sink);
        let Some(Output::List { token, path }) = sink.out.pop() else { panic!("no listing") };
        assert_eq!(path, "snap/1");
        assert!(own.owns(token.seq) && !own.owns(token.seq + 1));
        assert_eq!(own.on_listed(G, Err(IoError::NotFound), LogIndex(0)), Some(NodeId(3)), "no directory: no snapshot");
        assert!(!own.owns(token.seq));
        own.asked(G, NodeId(3), &mut sink);
        assert_eq!(own.on_listed(G, Err(IoError::Os(5)), LogIndex(0)), None, "nobody knows");
    }
}
