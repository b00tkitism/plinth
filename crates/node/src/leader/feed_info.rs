//! What a feed relay asks a leader (`CoreRequest::FeedInfo`): the group's
//! history and the segment name below which S3 holds every segment, so
//! the relay serves old positions from S3 under the leader's own rules.

use super::*;
use plinth_core::feed::FeedInfo;

impl<E: NodeEngine> Leader<E> {
    /// The group's feed info, once its history is all here (serving).
    /// `dc`: this engine's DC, whose S3 the relay reads.
    pub(crate) fn feed_info(&self, dc: DcId) -> Option<FeedInfo> {
        if self.phase != Phase::Serving {
            return None;
        }
        let history = self.state.feed_history();
        Some(FeedInfo {
            group: self.group,
            term: self.term,
            applied: self.state.applied(),
            stored: self.trim.safe_snapshot(dc, false).unwrap_or_default(),
            terms: history.terms().to_vec(),
            restored: history.restored().to_vec(),
        })
    }
}
