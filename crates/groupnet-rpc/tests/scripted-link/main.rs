//! Integration test: **RPC over a scripted link**, a `BulkTransport` that this
//! test defines itself (`link`).
//!
//! * `wire` — two ends with their default config exchange the frames of the
//!   call and nothing else;
//! * `slow` — a frame that takes long to cross keeps its connection.
//! * `dial` — the caller reads why the link did not open;
//! * `keepalive` — a peer that is gone without a word is given up, by an end
//!   that asked for it only.
//!
//! Time is paused, so the clock moves only when every task waits.

mod dial;
mod keepalive;
mod link;
mod slow;
mod wire;
