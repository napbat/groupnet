//! Integration test: **RPC over a scripted link**, a `BulkTransport` that this
//! test defines itself (`link`).
//!
//! * `slow` — a frame that takes long to cross keeps its connection.
//!
//! Time is paused, so the clock moves only when every task waits.

mod link;
mod slow;
