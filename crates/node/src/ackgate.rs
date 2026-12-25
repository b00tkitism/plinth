//! Periodic sync: a destination acknowledges only what a quorum of its
//! voters holds on disk.
//!
//! The source drops its entries up to the mark it recorded from an
//! acknowledgement. Acknowledged before the batch that applied them was on
//! disk, a lost sync window here would take back their effects after the
//! source dropped them: lost for good, while their source's effects stay.
//! So in periodic mode each acknowledgement waits, with the log index the
//! state had applied when it was asked for, until the quorum-durable index
//! reaches that index (`Leader::open_durable`); the mark it then carries is
//! the one the state had at that index. Syncing on commit an applied entry
//! is durable and nothing waits.

use std::collections::VecDeque;

use plinth_core::{FastMap, NodeId, SourceEpoch, StreamKey, StreamSeq};

/// One acknowledgement that waits for its log index to be durable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct GatedAck {
    /// The state's applied log index when it was asked for.
    pub index: u64,
    /// The inbound stream.
    pub stream: StreamKey,
    /// The source node it goes to.
    pub to: NodeId,
    /// The stream's applied mark at `index`.
    pub applied: StreamSeq,
    /// The stream's source epoch at `index`.
    pub epoch: SourceEpoch,
}

/// Acknowledgements waiting for the quorum-durable index, ascending by
/// log index (they are asked for in apply order).
#[derive(Default)]
pub(crate) struct AckGate {
    waiting: VecDeque<GatedAck>,
    /// Scratch of `durable`: the place in its output of each stream's
    /// acknowledgement. Empty between calls; its room is kept.
    placed: FastMap<StreamKey, usize>,
}

impl AckGate {
    /// Hold `ack` until its index is durable. A later one for the same
    /// stream at the same index replaces it (the state moved on within
    /// the batch). O(1).
    pub fn wait(&mut self, ack: GatedAck) {
        match self.waiting.back_mut() {
            Some(last) if last.index == ack.index && last.stream == ack.stream => *last = ack,
            _ => self.waiting.push_back(ack),
        }
    }

    /// A quorum holds the log up to `index` on disk: the acknowledgements
    /// it covers, the newest per stream only, in the order they were
    /// first asked for. O(acknowledgements passed).
    pub fn durable(&mut self, index: u64, out: &mut Vec<GatedAck>) {
        while let Some(ack) = self.waiting.front().copied().filter(|a| a.index <= index) {
            self.waiting.pop_front();
            match self.placed.get(&ack.stream) {
                Some(&at) => out[at] = ack,
                None => {
                    self.placed.insert(ack.stream, out.len());
                    out.push(ack);
                }
            }
        }
        self.placed.clear();
    }

    /// Some acknowledgement waits.
    pub fn waits(&self) -> bool {
        !self.waiting.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::{DcId, GroupId};

    fn stream(src: u64) -> StreamKey {
        StreamKey { src_dc: DcId(1), src_group: GroupId(src), dst_dc: DcId(1), dst_group: GroupId(9) }
    }

    fn ack(index: u64, src: u64, applied: u64) -> GatedAck {
        GatedAck { index, stream: stream(src), to: NodeId(src), applied: StreamSeq(applied), epoch: 1 }
    }

    #[test]
    fn an_acknowledgement_goes_once_its_index_is_durable() {
        let mut g = AckGate::default();
        let mut out = Vec::new();
        g.wait(ack(10, 1, 3));
        g.wait(ack(11, 2, 1));
        g.durable(9, &mut out);
        assert!(out.is_empty() && g.waits(), "below both");
        g.durable(10, &mut out);
        assert_eq!(out, vec![ack(10, 1, 3)]);
        out.clear();
        g.durable(20, &mut out);
        assert_eq!(out, vec![ack(11, 2, 1)]);
        assert!(!g.waits());
    }

    #[test]
    fn only_the_newest_acknowledgement_of_a_stream_goes() {
        let mut g = AckGate::default();
        g.wait(ack(10, 1, 3));
        g.wait(ack(10, 1, 4));
        g.wait(ack(11, 2, 1));
        g.wait(ack(12, 1, 6));
        assert_eq!(g.waiting.len(), 3, "one per stream and index");
        let mut out = Vec::new();
        g.durable(12, &mut out);
        assert_eq!(out, vec![ack(12, 1, 6), ack(11, 2, 1)], "stream 1 in its first place, at its newest mark");
        assert!(g.placed.is_empty());
    }
}
