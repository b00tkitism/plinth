//! The client requests every engine shares: the node answers them itself,
//! without the engine. An engine's request type carries
//! them as its own arms, with these tags.

use crate::feed::{FeedFrom, FeedMark};
use crate::GroupId;

/// A client request the node answers itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CoreRequest {
    /// Change stream: the committed log entries of a group after `after`.
    /// Served by any voter of the group.
    ReadLog {
        /// Group.
        group: GroupId,
        /// The last entry read (`FeedMark::default()`: none yet).
        after: FeedMark,
        /// Reply size cap (capped by `limits::CLIENT_FRAME_MAX`).
        max_bytes: u32,
    },
    /// Push to this connection what is applied in `groups` while this
    /// engine leads them. Connection state, not routed to a group.
    Subscribe {
        /// Groups, at most `limits::SUBSCRIBE_GROUPS_MAX`.
        groups: Vec<GroupId>,
        /// True: these become the connection's whole set; false: added to it.
        replace: bool,
    },
    /// Stop pushing these groups to this connection.
    Unsubscribe {
        /// Groups, at most `limits::SUBSCRIBE_GROUPS_MAX`.
        groups: Vec<GroupId>,
    },
    /// The feed records after each position (`crate::feed`), answered by
    /// the groups' leader on this engine. If none has a record yet, the
    /// answer waits until one is written or `wait_ms` passes. Connection
    /// state, not routed to a group.
    ReadFeed {
        /// Positions, at most `limits::SUBSCRIBE_GROUPS_MAX`, one per group.
        from: Vec<FeedFrom>,
        /// Longest wait, at most `feed::FEED_WAIT_MS_MAX` (0: answer at once).
        wait_ms: u32,
        /// Reply size cap (capped by `limits::CLIENT_FRAME_MAX`).
        max_bytes: u32,
    },
    /// What a feed relay needs to serve these groups' feeds from S3
    /// (`crate::feed::FeedInfo`), answered by their leader on this engine.
    /// Connection state, not routed to a group.
    FeedInfo {
        /// Groups, at most `limits::SUBSCRIBE_GROUPS_MAX`.
        groups: Vec<GroupId>,
    },
    /// The wire handshake: `wire` is the client's version of the engine's
    /// wire (`Engine::WIRE_VERSION`). Answered at once, in any state, with
    /// the engine's (`CoreAnswer::Hello`). Connection state.
    Hello {
        /// The client's wire version.
        wire: u32,
    },
    /// Push to this connection what is applied in every group this engine
    /// leads and serves, now and later: each group the engine starts
    /// serving is announced first (`Started`), and a group it stops
    /// leading just stops. The connection keeps it until it closes; its
    /// `Subscribe`d groups are kept apart. Connection state.
    SubscribeLed,
}

/// The core requests' tags inside every engine's request encoding
/// (`plinth_wire::put_core_request`). An engine's own requests must use
/// other tags: a core tag is decoded as the core request.
impl CoreRequest {
    /// Tag of `ReadLog` in every engine's request encoding.
    pub const READ_LOG: u8 = 13;
    /// Tag of `Subscribe`.
    pub const SUBSCRIBE: u8 = 26;
    /// Tag of `Unsubscribe`.
    pub const UNSUBSCRIBE: u8 = 27;
    /// Tag of `ReadFeed`: far above an engine's own tags, which are
    /// usually numbered from 0.
    pub const READ_FEED: u8 = 240;
    /// Tag of `FeedInfo`.
    pub const FEED_INFO: u8 = 241;
    /// Tag of `Hello`: never renumbered, so any engine reads any client's
    /// hello.
    pub const HELLO: u8 = 242;
    /// Tag of `SubscribeLed`.
    pub const SUBSCRIBE_LED: u8 = 243;
}

/// A core request inside an engine's request, borrowed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CoreRequestRef<'a> {
    /// See [`CoreRequest::ReadLog`].
    ReadLog {
        /// Group.
        group: GroupId,
        /// The last entry read.
        after: FeedMark,
        /// Reply size cap.
        max_bytes: u32,
    },
    /// See [`CoreRequest::Subscribe`].
    Subscribe {
        /// Groups.
        groups: &'a [GroupId],
        /// Replace the connection's set.
        replace: bool,
    },
    /// See [`CoreRequest::Unsubscribe`].
    Unsubscribe {
        /// Groups.
        groups: &'a [GroupId],
    },
    /// See [`CoreRequest::ReadFeed`].
    ReadFeed {
        /// Positions.
        from: &'a [FeedFrom],
        /// Longest wait.
        wait_ms: u32,
        /// Reply size cap.
        max_bytes: u32,
    },
    /// See [`CoreRequest::FeedInfo`].
    FeedInfo {
        /// Groups.
        groups: &'a [GroupId],
    },
    /// See [`CoreRequest::Hello`].
    Hello {
        /// The client's wire version.
        wire: u32,
    },
    /// See [`CoreRequest::SubscribeLed`].
    SubscribeLed,
}

/// An engine's client request type: the core requests are among its arms.
pub trait ClientRequest: From<CoreRequest> {
    /// The core request this is, if it is one. O(1), no allocation.
    fn core(&self) -> Option<CoreRequestRef<'_>>;
}
