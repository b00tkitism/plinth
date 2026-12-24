//! Shared types and contracts of the plinth core.
//!
//! Every other crate depends on this one; this one depends on none of them.
//! Changing a type here changes a contract between crates: do it only in a
//! coordinated way.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

pub mod buf;
pub mod cmd;
pub mod cold;
pub mod config;
pub mod control;
pub mod copies;
pub mod engine;
pub mod fast;
pub mod feed;
pub mod hist;
pub mod ids;
pub mod io;
pub mod limits;
pub mod peer;
pub mod request;
pub mod time;

pub use engine::DEFAULT_ETCD_ROOT;
pub use fast::{FastMap, FastSet};
pub use hist::Hist;
pub use ids::*;
pub use time::{LogTime, Mono};
