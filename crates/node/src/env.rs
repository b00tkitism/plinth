//! Shared, read-mostly context handed to groups and leaders on each call.

use crate::admission::{MemoryLevel, WriteGate};
use crate::fds::DiskReads;
use crate::routing::Routing;
use crate::subs::Subs;
use crate::NodeEngine;
use plinth_core::config::EngineConfig;
use plinth_log::RaftLog;
use raft::RawNode;

/// A group member's Raft node over its log.
pub(crate) type Raw = RawNode<RaftLog>;

/// Process-wide context.
pub(crate) struct Env<'a, E: NodeEngine> {
    /// Configuration.
    pub cfg: &'a EngineConfig,
    /// Map, members and key homes.
    pub routing: &'a mut Routing,
    /// Memory pressure of the process.
    pub memory: MemoryLevel,
    /// The engine's client write gate.
    pub gate: &'a mut WriteGate,
    /// The engine's read cache (leaders only).
    pub cache: &'a mut E::Cache,
    /// The engine's open read handles and read job slots.
    pub disk: &'a mut DiskReads,
    /// Client push subscriptions: leaders feed them.
    pub subs: &'a mut Subs<E::Push>,
    /// Periodic mode: a log write completed that no syncfs issued since
    /// covers (`Node::start_syncfs`).
    pub sync_wanted: &'a mut bool,
    /// The engine fenced itself (its helper went silent): leaders propose
    /// nothing of their own.
    pub fenced: bool,
}
