//! Integration test: **RPC under connection faults** over the in-memory data
//! plane — timeouts, broken and dropped streams, restarts and shutdown.
//!
//! * a slow handler under a short timeout fails the call `Timeout`; the
//!   server drops the expired work, and its late answer is discarded without
//!   costing the connection later calls;
//! * a client that goes away ends its server-side connection task;
//! * a server killed mid-call fails that call `ConnectionLost`, and a
//!   restarted server is reached by the next call over a fresh connection;
//! * an unregistered peer is `Unreachable`, with the cause of the transport;
//! * a call whose timeout ends during the connect, or while it waits for
//!   another call's dial, is `NotSent`, not `Timeout`: no connection opened,
//!   so nothing was sent (napbat/groupnet#12);
//! * a shut-down client fails in-flight and later calls `Shutdown`; a
//!   shut-down server drops its connections and is no longer reachable.
//!
//! All waiting is a bounded poll (`eventually`) or paused time, never a bare
//! sleep.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use groupnet_core::NodeId;
use groupnet_rpc::{DialErrorKind, RpcClient, RpcError, RpcServer, RpcServerHandle, RpcStatus};
use groupnet_testkit::cluster::eventually;
use groupnet_transport::bulk::{BulkTransport, DataPlane};
use groupnet_transport_mem::{MemBulkNet, MemBulkTransport};
use tokio::sync::mpsc;

/// A call budget no healthy in-process call comes near.
const CALL: Duration = Duration::from_secs(5);

/// A client endpoint that counts the connections it opens, so a test can
/// tell a reused connection from a replaced one.
#[derive(Debug)]
struct Counting {
    inner: MemBulkTransport,
    connects: Arc<AtomicUsize>,
}

impl BulkTransport for Counting {
    type Error = io::Error;
    type Stream = <MemBulkTransport as BulkTransport>::Stream;

    fn connect(&self, to: &NodeId) -> impl Future<Output = io::Result<Self::Stream>> + Send {
        self.connects.fetch_add(1, Ordering::SeqCst);
        self.inner.connect(to)
    }

    fn accept(&self) -> impl Future<Output = io::Result<(NodeId, Self::Stream)>> + Send {
        self.inner.accept()
    }
}

/// A client on `net` as `id`, and its connection counter.
fn counting_client(net: &MemBulkNet, id: &str) -> (RpcClient<Counting>, Arc<AtomicUsize>) {
    let connects = Arc::new(AtomicUsize::new(0));
    let plane = DataPlane::new(Counting {
        inner: net.endpoint(NodeId::new(id)),
        connects: connects.clone(),
    });
    (RpcClient::new(plane), connects)
}

/// A server on `net` as `id` (re-registering `id` evicts any earlier one):
/// it echoes, and for `b"block"` reports on `started` and never answers.
fn blocking_echo(
    net: &MemBulkNet,
    id: &str,
    started: mpsc::UnboundedSender<()>,
) -> RpcServerHandle {
    RpcServer::bind(
        DataPlane::new(net.endpoint(NodeId::new(id))),
        move |_from: NodeId, request: Bytes| {
            let started = started.clone();
            async move {
                if &request[..] == b"block" {
                    let _ = started.send(());
                    std::future::pending::<()>().await;
                }
                Ok::<_, RpcStatus>(request)
            }
        },
    )
}

/// Sets its flag when dropped: proof that the server abandoned a handler.
struct DroppedFlag(Arc<AtomicBool>);

impl Drop for DroppedFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn a_timed_out_call_is_dropped_server_side_and_its_late_answer_discarded() {
    let net = MemBulkNet::new();
    let abandoned = Arc::new(AtomicBool::new(false));
    let handler = {
        let abandoned = abandoned.clone();
        move |_from: NodeId, request: Bytes| {
            let abandoned = abandoned.clone();
            async move {
                if &request[..] == b"slow" {
                    let _flag = DroppedFlag(abandoned);
                    std::future::pending::<()>().await;
                }
                Ok::<_, RpcStatus>(request)
            }
        }
    };
    let server = RpcServer::bind(DataPlane::new(net.endpoint(NodeId::new("s"))), handler);
    let (client, connects) = counting_client(&net, "c");
    let to = NodeId::new("s");

    assert_eq!(
        client
            .call(&to, Bytes::from_static(b"slow"), Duration::from_millis(50))
            .await,
        Err(RpcError::Timeout)
    );
    // The deadline travelled with the request: the server drops the work
    // (and answers an id the client has already forgotten).
    eventually("the server to abandon the expired handler", || {
        abandoned.load(Ordering::SeqCst)
    })
    .await;

    for _ in 0..3 {
        assert_eq!(
            client.call(&to, Bytes::from_static(b"fast"), CALL).await,
            Ok(Bytes::from_static(b"fast"))
        );
    }
    assert_eq!(
        connects.load(Ordering::SeqCst),
        1,
        "the timeout cost no reconnect"
    );
    assert_eq!(server.connections(), 1);
}

#[tokio::test]
async fn a_dropped_client_ends_its_server_connection() {
    let net = MemBulkNet::new();
    let (started, _) = mpsc::unbounded_channel();
    let server = blocking_echo(&net, "s", started);
    let (client, _) = counting_client(&net, "c");

    assert!(
        client
            .call(&NodeId::new("s"), Bytes::from_static(b"hi"), CALL)
            .await
            .is_ok()
    );
    assert_eq!(server.connections(), 1);

    drop(client);
    eventually("the server to retire the dropped peer's connection", || {
        server.connections() == 0
    })
    .await;
}

#[tokio::test]
async fn a_server_killed_mid_call_loses_the_call_and_a_restart_is_reached() {
    let net = MemBulkNet::new();
    let (started, mut on_start) = mpsc::unbounded_channel();
    let server = blocking_echo(&net, "s", started.clone());
    let (client, connects) = counting_client(&net, "c");

    let in_flight = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .call(&NodeId::new("s"), Bytes::from_static(b"block"), CALL)
                .await
        }
    });
    on_start.recv().await.expect("the handler started");
    server.shutdown();
    assert_eq!(
        in_flight.await.expect("call task"),
        Err(RpcError::ConnectionLost),
        "the request was delivered and never answered: its outcome is unknown"
    );

    let _restarted = blocking_echo(&net, "s", started);
    assert_eq!(
        client
            .call(&NodeId::new("s"), Bytes::from_static(b"again"), CALL)
            .await,
        Ok(Bytes::from_static(b"again"))
    );
    assert_eq!(
        connects.load(Ordering::SeqCst),
        2,
        "the broken connection was replaced"
    );
}

#[tokio::test]
async fn an_unregistered_peer_is_unreachable() {
    let net = MemBulkNet::new();
    let (client, _) = counting_client(&net, "c");
    assert_eq!(
        client
            .call(&NodeId::new("nobody"), Bytes::from_static(b"hi"), CALL)
            .await,
        Err(RpcError::Unreachable(DialErrorKind::UnknownPeer.into()))
    );
}

/// A client endpoint whose connect never completes: it reports each dial on
/// `dials` and then holds it, as a Windows loopback connect to a closed port
/// holds for about two seconds before it is refused.
#[derive(Debug)]
struct Held {
    dials: mpsc::UnboundedSender<()>,
}

impl BulkTransport for Held {
    type Error = io::Error;
    type Stream = <MemBulkTransport as BulkTransport>::Stream;

    fn connect(&self, _to: &NodeId) -> impl Future<Output = io::Result<Self::Stream>> + Send {
        let _ = self.dials.send(());
        std::future::pending()
    }

    fn accept(&self) -> impl Future<Output = io::Result<(NodeId, Self::Stream)>> + Send {
        std::future::pending()
    }
}

/// napbat/groupnet#12: a call whose own timeout ends before the connect
/// completes sent nothing, so it answers `NotSent`. A caller can then tell it
/// from a sent request whose outcome is unknown (`Timeout`). The connect
/// timeout ending first stays `Unreachable`, and a call that waits for the
/// dial of another call and runs out of time first is `NotSent` too.
#[tokio::test(start_paused = true)]
async fn a_deadline_that_ends_during_the_connect_is_not_sent() {
    let (dials, mut on_dial) = mpsc::unbounded_channel();
    let client = RpcClient::new(DataPlane::new(Held { dials }));
    let to = NodeId::new("s");
    let short = Duration::from_secs(1);

    // The default connect timeout (3 s) is longer than the call's timeout.
    assert_eq!(
        client.call(&to, Bytes::from_static(b"hi"), short).await,
        Err(RpcError::NotSent)
    );

    // A call with a longer timeout holds the dial; a second call waits for it.
    let dialing = tokio::spawn({
        let client = client.clone();
        let to = to.clone();
        async move { client.call(&to, Bytes::from_static(b"hi"), CALL).await }
    });
    on_dial.recv().await.expect("the short call dialed");
    on_dial.recv().await.expect("the long call dials");
    assert_eq!(
        client.call(&to, Bytes::from_static(b"hi"), short).await,
        Err(RpcError::NotSent),
        "the call ran out of time while another call dialed"
    );
    assert_eq!(
        dialing.await.expect("call task"),
        Err(RpcError::Unreachable(DialErrorKind::TimedOut.into())),
        "the connect timeout ended first"
    );
}

#[tokio::test]
async fn a_shut_down_client_fails_in_flight_and_later_calls() {
    let net = MemBulkNet::new();
    let (started, mut on_start) = mpsc::unbounded_channel();
    let server = blocking_echo(&net, "s", started);
    let (client, _) = counting_client(&net, "c");

    let in_flight = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .call(&NodeId::new("s"), Bytes::from_static(b"block"), CALL)
                .await
        }
    });
    on_start.recv().await.expect("the handler started");
    client.shutdown();
    assert_eq!(in_flight.await.expect("call task"), Err(RpcError::Shutdown));
    assert_eq!(
        client
            .call(&NodeId::new("s"), Bytes::from_static(b"hi"), CALL)
            .await,
        Err(RpcError::Shutdown)
    );
    eventually("the server to see the client's connection close", || {
        server.connections() == 0
    })
    .await;
}

#[tokio::test]
async fn a_shut_down_server_drops_its_connections_and_stops_accepting() {
    let net = MemBulkNet::new();
    let (started, _) = mpsc::unbounded_channel();
    let server = blocking_echo(&net, "s", started);
    let (first, _) = counting_client(&net, "c1");
    assert!(
        first
            .call(&NodeId::new("s"), Bytes::from_static(b"hi"), CALL)
            .await
            .is_ok()
    );

    server.shutdown();
    eventually("the server's connections to close", || {
        server.connections() == 0
    })
    .await;

    // A client with no cached connection must dial — and nothing listens.
    let (second, _) = counting_client(&net, "c2");
    assert_eq!(
        second
            .call(&NodeId::new("s"), Bytes::from_static(b"hi"), CALL)
            .await,
        Err(RpcError::Unreachable(DialErrorKind::UnknownPeer.into()))
    );
}
