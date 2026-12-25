//! Hard limits of the core: frame sizes, send queues, cursor names,
//! client batches and push subscriptions. Frames over a limit close the
//! connection. Engines keep their own limits.

/// Milliseconds per day.
pub const DAY_MS: u64 = 86_400_000;
/// Largest client or control frame: an engine's largest reply page fits.
pub const CLIENT_FRAME_MAX: usize = 8 << 20;
/// Most bytes one feed record costs a reply: its frame and every byte its
/// entries attach. A step's feed entries are split into records under it,
/// so any record fits a reply frame with room for the reply's other
/// groups; one entry over it is refused (`FeedError::TooLarge`).
///
/// 1 MiB: an eighth of `CLIENT_FRAME_MAX`, so a reply holding the largest
/// record also holds the envelope of `SUBSCRIBE_GROUPS_MAX` groups; a
/// record cut by a read window is read again in one bounded read; a
/// reply overshoots a reader's `max_bytes` by at most this; and the
/// split costs a record head (30 bytes) per MiB of feed.
pub const FEED_RECORD_MAX: usize = 1 << 20;
/// Largest peer frame (Raft messages carry batches of up to `batch_close_bytes`).
pub const PEER_FRAME_MAX: usize = 8 << 20;
/// Largest `Tune::batch_close_bytes`: an append of that many bytes of
/// entries fits a peer frame with what the framing of each entry adds.
pub const BATCH_CLOSE_MAX: usize = PEER_FRAME_MAX / 2;
/// Most bytes queued for sending on one connection. Past it, `Send` bytes
/// between engines (small control frames) close the connection as slow
/// (replies to clients: `CLIENT_PAUSE_BYTES`, `CLIENT_SEND_MAX`); a `SendBulk` buffer (appends and delivery runs
/// between engines) that would take the connection's unsent bytes past it
/// is dropped instead, so the connection and its control frames stay up
/// (Raft retransmits, the outbox resends; a dead peer is cut by
/// the runtime's `TCP_USER_TIMEOUT` first). So a connection between engines
/// holds up to twice this: control bytes on top of full bulk.
pub const SEND_QUEUE_MAX: usize = 16 << 20;
/// A client with more reply bytes than this not sent yet reads slower than
/// it asks: its next requests wait until half of them are gone.
pub const CLIENT_PAUSE_BYTES: usize = SEND_QUEUE_MAX / 2;
/// A client with more reply bytes than this not sent yet (the replies to
/// requests taken in before it was made to wait) is closed.
pub const CLIENT_SEND_MAX: usize = 4 * SEND_QUEUE_MAX;
/// Longest cursor name.
pub const CURSOR_NAME_MAX: usize = 64;
/// Most items in one `ClientFrame::RequestBatch` / `ReplyBatch`; the whole
/// frame is still bounded by `CLIENT_FRAME_MAX` bytes.
pub const CLIENT_BATCH_MAX_ITEMS: usize = 1024;
// CONTRACT: added (push of delivered copies).
/// Most groups in one `Subscribe` or `Unsubscribe`, and subscribed by one
/// connection.
pub const SUBSCRIBE_GROUPS_MAX: usize = 16_384;
// CONTRACT: added (push of delivered copies).
/// Most `Delivered` events queued for one connection in one engine turn
/// (one `Pushed` frame, under 1 MiB); later ones of that turn are dropped
/// and counted, and the frame's `next` shows the gap to the client.
pub const PUSH_EVENTS_MAX: usize = 16_384;
