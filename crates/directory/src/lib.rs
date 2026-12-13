//! What the client and the helper share about a cluster: the etcd key and
//! value formats (`keys`), the view of the vshard map and the members kept
//! in sync with etcd (`view`), and the directory of key homes
//! (`directory`).

#![forbid(unsafe_code)]
#![deny(missing_docs)]

pub mod directory;
pub mod keys;
pub mod view;

pub use directory::{DirError, Directory, Home, MemDirectory};
pub use view::{spawn_etcd_view, static_view, ClusterView};
