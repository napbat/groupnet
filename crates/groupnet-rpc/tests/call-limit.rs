//! Integration test: **a connection at its call limit** over the in-memory
//! data plane. A gate holds the running handlers, so each test decides when
//! one ends.
//!
//! * with every handler busy and one more call waiting, the server still
//!   reads the connection: a cancel ends its subscription, and a client that
//!   leaves ends the connection with its handlers;
//! * waiting calls run in arrival order; one over the count or the bytes of
//!   the line is refused `TOO_MANY_CALLS` without running, and a call of any
//!   size waits in an empty line;
//! * without a line, a call over the limit is refused at once, which also
//!   ends a circle of two nodes that call each other from their handlers;
//! * a waiting call whose deadline ends leaves the line and never runs;
//! * a client that sends calls without end and reads no answer is held back
//!   by the transport, and its connection still ends when it leaves.
//!
//! Every order is forced: a frame is in the connection's queue before the
//! next step starts. Time is paused, so an event that never comes fails at
//! once and nothing sleeps.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::FutureExt;
use groupnet_core::NodeId;
use groupnet_rpc::{
    CallLine, QueueCapacity, RpcClient, RpcConfig, RpcError, RpcServer, RpcServerConfig,
    RpcServerHandle, RpcStatus, Subscription, SubscriptionSink,
};
use groupnet_testkit::cluster::eventually;
use groupnet_transport::bulk::DataPlane;
use groupnet_transport_mem::{MemBulkNet, MemBulkTransport};
use tokio::sync::{Semaphore, mpsc};
use tokio::time::timeout;

/// A call budget that outlives every wait of a test.
const CALL: Duration = Duration::from_secs(3600);

/// How long a test waits, in virtual time, for what must happen while the
/// handlers are still held.
const SETTLE: Duration = Duration::from_secs(60);

/// A line for one call.
const ONE_CALL: CallLine = CallLine {
    calls: QueueCapacity::MIN,
    bytes: NonZeroUsize::MAX,
};

/// What the server's handlers report, in order.
#[derive(Debug, PartialEq, Eq)]
enum Seen {
    /// The call handler started with this payload.
    Call(Bytes),
    /// The future of the subscribe handler dropped.
    SubscriptionDropped,
}

/// Reports the drop of the subscribe handler that holds it.
struct ReportDrop(mpsc::UnboundedSender<Seen>);

impl Drop for ReportDrop {
    fn drop(&mut self) {
        let _ = self.0.send(Seen::SubscriptionDropped);
    }
}

/// A server whose call handlers each take one permit of `gate` before they
/// echo, and whose subscriptions send `ready` and then hold.
struct Hub {
    server: RpcServerHandle,
    gate: Arc<Semaphore>,
    seen: mpsc::UnboundedReceiver<Seen>,
}

impl Hub {
    fn start(net: &MemBulkNet, config: RpcServerConfig) -> Self {
        let (report, seen) = mpsc::unbounded_channel();
        let gate = Arc::new(Semaphore::new(0));
        let calls = {
            let (report, gate) = (report.clone(), gate.clone());
            move |_from: NodeId, request: Bytes| {
                let (report, gate) = (report.clone(), gate.clone());
                async move {
                    let _ = report.send(Seen::Call(request.clone()));
                    gate.acquire().await.expect("the gate stays open").forget();
                    Ok::<_, RpcStatus>(request)
                }
            }
        };
        let subscriptions = move |_from: NodeId, _payload: Bytes, mut sink: SubscriptionSink| {
            let dropped = ReportDrop(report.clone());
            async move {
                let _dropped = dropped;
                let _ = sink.send(Bytes::from_static(b"ready")).await;
                std::future::pending::<Result<(), RpcStatus>>().await
            }
        };
        let server = RpcServer::with_subscriptions_config(calls, subscriptions, config)
            .expect("valid server limits")
            .accept_on(DataPlane::new(net.endpoint(NodeId::new("s"))));
        Self { server, gate, seen }
    }

    /// The next report, which must come while the handlers are held.
    async fn next(&mut self, what: &str) -> Seen {
        timeout(SETTLE, self.seen.recv())
            .await
            .unwrap_or_else(|_| panic!("the server never reached: {what}"))
            .expect("the hub lives")
    }

    /// Waits until the handler of the call `payload` starts.
    async fn started(&mut self, payload: &'static [u8]) {
        assert_eq!(
            self.next("the start of a call").await,
            Seen::Call(Bytes::from_static(payload))
        );
    }
}

fn client(net: &MemBulkNet) -> RpcClient<MemBulkTransport> {
    RpcClient::with_config(
        DataPlane::new(net.endpoint(NodeId::new("c"))),
        RpcConfig::default(),
    )
    .expect("valid client limits")
}

/// Calls the hub with `payload`.
fn call(
    client: &RpcClient<MemBulkTransport>,
    payload: &'static [u8],
) -> impl Future<Output = Result<Bytes, RpcError>> + Send + 'static {
    let client = client.clone();
    async move {
        client
            .call(&NodeId::new("s"), Bytes::from_static(payload), CALL)
            .await
    }
}

/// Asserts that the server refused a call because its line is full.
fn assert_refused(answer: &Result<Bytes, RpcError>) {
    assert!(
        matches!(answer, Err(RpcError::Remote(status)) if status.code == RpcStatus::TOO_MANY_CALLS),
        "expected the refusal of a full line, got {answer:?}"
    );
}

async fn ready(client: &RpcClient<MemBulkTransport>) -> Subscription {
    let mut subscription = client
        .subscribe(&NodeId::new("s"), Bytes::new(), CALL)
        .await
        .expect("the subscribe is sent");
    assert_eq!(
        subscription.next().await,
        Some(Ok(Bytes::from_static(b"ready")))
    );
    subscription
}

fn one_handler() -> RpcServerConfig {
    RpcServerConfig {
        max_concurrent_per_connection: QueueCapacity::MIN,
        ..RpcServerConfig::default()
    }
}

#[tokio::test(start_paused = true)]
async fn a_cancel_is_read_while_a_call_over_the_limit_waits() {
    let net = MemBulkNet::new();
    let mut hub = Hub::start(&net, one_handler());
    let client = client(&net);
    let subscription = ready(&client).await;

    let _running = tokio::spawn(call(&client, b"running"));
    hub.started(b"running").await;
    // One poll puts the request in the connection's queue, ahead of the
    // cancel that the drop sends.
    let mut waiting = Box::pin(call(&client, b"waiting"));
    assert!((&mut waiting).now_or_never().is_none());
    drop(subscription);

    assert_eq!(hub.next("the cancel").await, Seen::SubscriptionDropped);
    assert_eq!(hub.server.connections(), 1, "the calls go on");
}

#[tokio::test(start_paused = true)]
async fn a_disconnect_is_seen_while_a_call_over_the_limit_waits() {
    let net = MemBulkNet::new();
    let mut hub = Hub::start(&net, one_handler());
    let client = client(&net);
    let _subscription = ready(&client).await;

    let _running = tokio::spawn(call(&client, b"running"));
    hub.started(b"running").await;
    let _waiting = tokio::spawn(call(&client, b"waiting"));
    // The writer of the client drains its queue before the runtime idles, and
    // paused time advances only then: the waiting call is with the server.
    tokio::time::advance(Duration::from_millis(1)).await;
    client.shutdown();

    assert_eq!(hub.next("the disconnect").await, Seen::SubscriptionDropped);
}

#[tokio::test(start_paused = true)]
async fn waiting_calls_run_in_order_and_one_over_the_line_is_refused() {
    let net = MemBulkNet::new();
    let mut hub = Hub::start(
        &net,
        RpcServerConfig {
            waiting: Some(CallLine {
                calls: QueueCapacity::of(2),
                ..CallLine::default()
            }),
            ..one_handler()
        },
    );
    let client = client(&net);

    let running = tokio::spawn(call(&client, b"running"));
    hub.started(b"running").await;
    let mut first = Box::pin(call(&client, b"first"));
    let mut second = Box::pin(call(&client, b"second"));
    assert!((&mut first).now_or_never().is_none());
    assert!((&mut second).now_or_never().is_none());
    assert_refused(&call(&client, b"over").await);

    hub.gate.add_permits(3);
    hub.started(b"first").await;
    hub.started(b"second").await;
    assert_eq!(
        running.await.expect("call task"),
        Ok(Bytes::from_static(b"running"))
    );
    assert_eq!(first.await, Ok(Bytes::from_static(b"first")));
    assert_eq!(second.await, Ok(Bytes::from_static(b"second")));
    assert_eq!(hub.server.connections(), 1, "the refusal kept it");
}

#[tokio::test(start_paused = true)]
async fn the_line_is_bounded_in_bytes_and_takes_one_call_of_any_size() {
    let net = MemBulkNet::new();
    let mut hub = Hub::start(
        &net,
        RpcServerConfig {
            waiting: Some(CallLine {
                bytes: NonZeroUsize::MIN,
                ..CallLine::default()
            }),
            ..one_handler()
        },
    );
    let client = client(&net);

    let _running = tokio::spawn(call(&client, b"running"));
    hub.started(b"running").await;
    let mut large = Box::pin(call(&client, &[7; 4096]));
    assert!((&mut large).now_or_never().is_none());
    assert_refused(&call(&client, b"small").await);

    // The large call leaves the line, so the small one finds it empty.
    hub.gate.add_permits(1);
    hub.started(&[7; 4096]).await;
    let small = tokio::spawn(call(&client, b"small"));
    hub.gate.add_permits(2);
    hub.started(b"small").await;
    assert_eq!(large.await, Ok(Bytes::from_static(&[7; 4096])));
    assert_eq!(
        small.await.expect("call task"),
        Ok(Bytes::from_static(b"small"))
    );
}

#[tokio::test(start_paused = true)]
async fn without_a_line_a_call_over_the_limit_is_refused_at_once() {
    let net = MemBulkNet::new();
    let mut hub = Hub::start(
        &net,
        RpcServerConfig {
            waiting: None,
            ..one_handler()
        },
    );
    let client = client(&net);

    let running = tokio::spawn(call(&client, b"running"));
    hub.started(b"running").await;
    assert_refused(&call(&client, b"over").await);
    hub.gate.add_permits(1);
    assert_eq!(
        running.await.expect("call task"),
        Ok(Bytes::from_static(b"running"))
    );
}

/// A node that serves and calls: its one handler passes each request on to
/// `onto` and answers what came back.
fn relay(net: &MemBulkNet, id: &str, onto: &'static str) -> RpcServerHandle {
    let onward = RpcClient::new(DataPlane::new(
        net.endpoint(NodeId::new(format!("{id}-out"))),
    ));
    RpcServer::bind_with(
        DataPlane::new(net.endpoint(NodeId::new(id))),
        move |_from: NodeId, request: Bytes| {
            let onward = onward.clone();
            async move {
                match onward.call(&NodeId::new(onto), request, CALL).await {
                    Err(RpcError::Remote(status)) => Err(status),
                    other => other.map_err(|error| RpcStatus::new(500, error.to_string())),
                }
            }
        },
        RpcServerConfig {
            waiting: None,
            ..one_handler()
        },
    )
    .expect("valid server limits")
}

#[tokio::test(start_paused = true)]
async fn two_nodes_that_wait_for_each_other_are_refused_and_not_stuck() {
    let net = MemBulkNet::new();
    let _a = relay(&net, "a", "b");
    let _b = relay(&net, "b", "a");
    let outside = client(&net);
    // Around the circle until a node's one handler for the other is busy.
    let answer = timeout(
        SETTLE,
        outside.call(&NodeId::new("a"), Bytes::from_static(b"round"), CALL),
    )
    .await
    .expect("the circle ends at once");
    assert_refused(&answer);
}

#[tokio::test(start_paused = true)]
async fn a_waiting_call_leaves_the_line_at_its_deadline() {
    let net = MemBulkNet::new();
    let mut hub = Hub::start(
        &net,
        RpcServerConfig {
            waiting: Some(ONE_CALL),
            ..one_handler()
        },
    );
    let client = client(&net);

    let _running = tokio::spawn(call(&client, b"running"));
    hub.started(b"running").await;
    let expired = client
        .call(
            &NodeId::new("s"),
            Bytes::from_static(b"expired"),
            Duration::from_secs(1),
        )
        .await;
    assert_eq!(expired, Err(RpcError::Timeout));
    // The server counts the deadline from the receipt, in whole milliseconds.
    tokio::time::advance(Duration::from_millis(2)).await;

    let later = tokio::spawn(call(&client, b"later"));
    hub.gate.add_permits(2);
    hub.started(b"later").await;
    assert_eq!(
        later.await.expect("call task"),
        Ok(Bytes::from_static(b"later"))
    );
}

#[tokio::test(start_paused = true)]
async fn a_client_that_only_sends_is_held_back_and_can_still_leave() {
    /// Far more calls than the line, the answers and the pipe hold.
    const FLOOD: u64 = 1 << 20;

    let net = MemBulkNet::new();
    let mut hub = Hub::start(
        &net,
        RpcServerConfig {
            waiting: Some(ONE_CALL),
            ..one_handler()
        },
    );
    let plane = DataPlane::new(net.endpoint(NodeId::new("c")));
    let mut stream = plane.connect(&NodeId::new("s")).await.expect("in memory");

    let mut sent = 0;
    while sent < FLOOD {
        // Version 1, kind 0 (Request), id, deadline.
        let mut frame = vec![1, 0];
        frame.extend_from_slice(&sent.to_be_bytes());
        frame.extend_from_slice(&u32::MAX.to_be_bytes());
        if timeout(SETTLE, stream.send(Bytes::from(frame)))
            .await
            .is_err()
        {
            break;
        }
        sent += 1;
    }
    assert!(sent < FLOOD, "the server read {sent} calls without a bound");
    hub.started(b"").await;
    assert_eq!(hub.server.connections(), 1);

    drop(stream);
    eventually("the connection of the client that left to end", || {
        hub.server.connections() == 0
    })
    .await;
}
