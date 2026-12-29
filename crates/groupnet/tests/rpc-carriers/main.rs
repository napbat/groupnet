//! Integration test: **RPC over every bulk carrier**, through the facade. One
//! suite (`suite`) runs unchanged over memory, local IPC, TCP and TCP with
//! TLS (`carriers`), because the RPC layer promises the same over each.
//!
//! The two tests of the keepalive control the clock themselves; no test
//! sleeps.

#![cfg(all(
    feature = "rpc",
    feature = "mem",
    feature = "ipc",
    feature = "tcp",
    feature = "tls"
))]

mod carriers;
mod suite;

/// Declares the suite once for each carrier.
macro_rules! over_every_carrier {
    ($($test:ident),* $(,)?) => {
        over_every_carrier!(@carrier memory [$($test)*]);
        over_every_carrier!(@carrier ipc [$($test)*]);
        over_every_carrier!(@carrier tcp [$($test)*]);
        over_every_carrier!(@carrier tls [$($test)*]);
    };
    (@carrier $carrier:ident [$($test:ident)*]) => {
        mod $carrier {
            $(
                #[tokio::test]
                async fn $test() {
                    super::suite::$test(super::carriers::$carrier().await).await;
                }
            )*
        }
    };
}

over_every_carrier!(
    concurrent_calls_share_one_connection,
    a_subscription_streams_ends_and_cancels,
    a_call_without_a_place_to_wait_is_refused,
    a_disconnected_peer_loses_its_calls,
    a_dial_to_an_unknown_peer_says_so,
    a_peer_that_never_answers_is_given_up,
    a_busy_handler_keeps_its_connection,
);
