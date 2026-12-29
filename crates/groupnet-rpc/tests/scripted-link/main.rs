//! Integration test: **RPC over a scripted link**, a `BulkTransport` that this
//! test defines itself (`link`).
//!
//! * `slow` — a frame that takes long to cross keeps its connection.
//! * `keepalive` — a peer that is gone without a word is given up, by an end
//!   that asked for it only.
//!
//! Time is paused, so the clock moves only when every task waits.

mod keepalive;
mod link;
mod slow;
