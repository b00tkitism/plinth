//! Hard limits of the core: frame sizes, send queues, cursor names,
//! client batches and push subscriptions. Frames over a limit close the
//! connection. Engines keep their own limits.

/// Milliseconds per day.
pub const DAY_MS: u64 = 86_400_000;
/// Largest client or control frame: an engine's largest reply page fits.
pub const CLIENT_FRAME_MAX: usize = 8 << 20;
/// Largest peer frame (Raft messages carry batches of up to `batch_close_bytes`).
pub const PEER_FRAME_MAX: usize = 8 << 20;
/// Most bytes queued for sending on one connection. Past it, `Send` bytes
/// (client replies, small control frames between engines) close the
/// connection as slow; a `SendBulk` buffer (appends and delivery runs
/// between engines) that would take the connection's unsent bytes past it
/// is dropped instead, so the connection and its control frames stay up
/// (Raft retransmits, the outbox resends; a dead peer is cut by
/// the runtime's `TCP_USER_TIMEOUT` first). So a connection between engines
/// holds up to twice this: control bytes on top of full bulk.
pub const SEND_QUEUE_MAX: usize = 16 << 20;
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
