//! A feed relay: one process per DC between the groups' leaders and every
//! consumer of their applied-change feed (`CoreRequest::ReadFeed`).
//!
//! - **Same request, same answer.** Consumers send the relay the
//!   `ReadFeed` they would send a leader, and get the answer a leader
//!   gives: the same records in the same order, the same rewinds. Only
//!   where an answer is cut may differ.
//! - **One reader per group.** The relay reads each group's feed from its
//!   leader once and keeps recent records in RAM (`cache`), as the leader
//!   sent them, so the leader's cost does not grow with the consumers.
//! - **Old positions from S3.** A position in a closed segment that S3
//!   holds is served from S3 under the leader's own rules
//!   (`plinth_node::scan`, `FeedHistory::check`, the restore limit), with
//!   the history the leader sends (`CoreRequest::FeedInfo`). Only what
//!   neither the cache nor S3 can answer goes to the leader.
//!
//! The relay's logic is `Relay`, a state machine with no I/O (inputs in,
//! actions out), driven by the tokio shell (`shell`) or by tests.

#![deny(missing_docs)]

pub mod cache;
mod relay;
#[cfg(feature = "shell")]
pub mod shell;

pub use relay::{Answer, Config, GroupView, In, Lane, Out, Relay, Stats, Upstream, REPLY_MAX};

#[cfg(test)]
mod tests;
