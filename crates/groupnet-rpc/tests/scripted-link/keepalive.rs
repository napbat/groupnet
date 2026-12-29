//! The keepalive of each end: a link that dies ends the connection at an end
//! with a keepalive within `interval + timeout`, and at one without it not at
//! all; a call that runs for an hour and a frame that crosses slowly go on.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use groupnet_core::NodeId;
use groupnet_rpc::{
    Keepalive, RpcClient, RpcConfig, RpcError, RpcServer, RpcServerConfig, RpcServerHandle,
    RpcStatus, SubscriptionSink,
};
use groupnet_transport::bulk::DataPlane;
use groupnet_transport_mem::MemBulkNet;
use tokio::sync::{Semaphore, mpsc};
use tokio::time::{Instant, timeout};

use crate::link::{CHUNK, Scripted};

const HOUR: Duration = Duration::from_secs(3600);

/// Within this time after a link dies, an end with [`keepalive`] notices.
const BOUND: Duration = Duration::from_secs(30);

fn keepalive() -> Keepalive {
    Keepalive::new(Duration::from_secs(10), Duration::from_secs(20)).expect("valid timers")
}

/// Reports when the server drops the handler that holds it.
struct ReportDrop(mpsc::UnboundedSender<Instant>);

impl Drop for ReportDrop {
    fn drop(&mut self) {
        let _ = self.0.send(Instant::now());
    }
}

/// A server and one client over a scripted link. Calls echo once `gate` lets
/// them; subscriptions hold.
struct Pair {
    client: RpcClient<Scripted>,
    server: RpcServerHandle,
    gate: Arc<Semaphore>,
    dead: Arc<AtomicBool>,
    dropped: mpsc::UnboundedReceiver<Instant>,
}

impl Pair {
    fn start(keepalive: Option<Keepalive>, slow: bool) -> Self {
        Self::with_ends(keepalive, keepalive, slow)
    }

    /// A pair whose client alone has a keepalive.
    fn start_client_only() -> Self {
        Self::with_ends(None, Some(keepalive()), false)
    }

    /// A pair whose ends have a keepalive each.
    fn with_ends(server: Option<Keepalive>, client: Option<Keepalive>, slow: bool) -> Self {
        let net = MemBulkNet::new();
        let gate = Arc::new(Semaphore::new(0));
        let (report, dropped) = mpsc::unbounded_channel();
        let server = RpcServer::with_subscriptions_config(
            {
                let gate = gate.clone();
                move |_from: NodeId, request: Bytes| {
                    let gate = gate.clone();
                    async move {
                        gate.acquire().await.expect("the gate stays open").forget();
                        Ok::<_, RpcStatus>(request)
                    }
                }
            },
            move |_from: NodeId, _payload: Bytes, _sink: SubscriptionSink| {
                let held = ReportDrop(report.clone());
                async move {
                    let _held = held;
                    std::future::pending::<Result<(), RpcStatus>>().await
                }
            },
            RpcServerConfig {
                keepalive: server,
                ..RpcServerConfig::default()
            },
        )
        .expect("valid server limits")
        .accept_on(DataPlane::new(net.endpoint(NodeId::new("s"))));
        let dead = Arc::new(AtomicBool::new(false));
        let client = RpcClient::with_config(
            DataPlane::new(Scripted {
                inner: net.endpoint(NodeId::new("c")),
                dead: dead.clone(),
                slow,
                crossed: Arc::default(),
            }),
            RpcConfig {
                keepalive: client,
                ..RpcConfig::default()
            },
        )
        .expect("valid client limits");
        Self {
            client,
            server,
            gate,
            dead,
            dropped,
        }
    }

    fn call(
        &self,
        payload: Bytes,
        budget: Duration,
    ) -> impl Future<Output = Result<Bytes, RpcError>> + Send + 'static {
        let client = self.client.clone();
        async move { client.call(&NodeId::new("s"), payload, budget).await }
    }
}

#[tokio::test(start_paused = true)]
async fn a_dead_link_ends_the_connection_at_both_ends() {
    let mut pair = Pair::start(Some(keepalive()), false);
    let mut subscription = pair
        .client
        .subscribe(&NodeId::new("s"), Bytes::new(), HOUR)
        .await
        .expect("sent");
    let mut call = tokio::spawn(pair.call(Bytes::from_static(b"held"), 24 * HOUR));

    // On the live link the call and the subscription outlast many asks.
    assert!(timeout(HOUR, &mut call).await.is_err());
    assert_eq!(pair.server.connections(), 1);

    pair.dead.store(true, Ordering::SeqCst);
    let died = Instant::now();
    assert_eq!(
        call.await.expect("call task"),
        Err(RpcError::ConnectionLost)
    );
    assert!(died.elapsed() <= BOUND, "client: {:?}", died.elapsed());
    assert_eq!(
        subscription.next().await,
        Some(Err(RpcError::ConnectionLost))
    );
    let dropped = pair.dropped.recv().await.expect("the server lives");
    assert!(dropped - died <= BOUND, "server: {:?}", dropped - died);
}

#[tokio::test(start_paused = true)]
async fn a_client_that_vanishes_is_dropped_though_its_end_stays_open() {
    // Only the server asks, so nothing but its own keepalive can end it.
    let mut pair = Pair::with_ends(Some(keepalive()), None, false);
    let _subscription = pair
        .client
        .subscribe(&NodeId::new("s"), Bytes::new(), HOUR)
        .await
        .expect("sent");
    assert!(
        timeout(HOUR, pair.dropped.recv()).await.is_err(),
        "a client that only answers stays"
    );

    pair.dead.store(true, Ordering::SeqCst);
    let died = Instant::now();
    let dropped = pair.dropped.recv().await.expect("the server lives");
    assert!(dropped - died <= BOUND, "server: {:?}", dropped - died);
}

#[tokio::test(start_paused = true)]
async fn a_long_call_on_a_live_link_is_answered() {
    let pair = Pair::start(Some(keepalive()), false);
    let mut call = tokio::spawn(pair.call(Bytes::from_static(b"long"), 24 * HOUR));
    assert!(timeout(HOUR, &mut call).await.is_err());
    pair.gate.add_permits(1);
    assert_eq!(
        call.await.expect("call task"),
        Ok(Bytes::from_static(b"long"))
    );
}

#[tokio::test(start_paused = true)]
async fn a_frame_that_crosses_slowly_keeps_its_connection() {
    let pair = Pair::start(Some(keepalive()), true);
    pair.gate.add_permits(1);
    let payload = Bytes::from(vec![7; 256 * CHUNK]);
    let started = Instant::now();
    let answer = pair.call(payload.clone(), 24 * HOUR).await;
    assert!(answer == Ok(payload), "{:?}", answer.map(|body| body.len()));
    // Each direction alone took many times the bound.
    assert!(started.elapsed() > 10 * BOUND, "{:?}", started.elapsed());
}

#[tokio::test(start_paused = true)]
async fn without_a_keepalive_only_the_timeout_of_the_call_ends_it() {
    let pair = Pair::start(None, false);
    let mut call = tokio::spawn(pair.call(Bytes::from_static(b"held"), HOUR));
    assert!(timeout(BOUND, &mut call).await.is_err());
    pair.dead.store(true, Ordering::SeqCst);
    assert!(timeout(10 * BOUND, &mut call).await.is_err());
    assert_eq!(call.await.expect("call task"), Err(RpcError::Timeout));
}

#[tokio::test(start_paused = true)]
async fn an_end_that_slept_with_an_open_question_asks_again() {
    let pair = Pair::start_client_only();
    let call = tokio::spawn(pair.call(Bytes::from_static(b"held"), 100 * HOUR));
    settle().await;
    // The question is asked, and it gets lost.
    pair.dead.store(true, Ordering::SeqCst);
    tokio::time::advance(Duration::from_secs(10) + TIMER_STEP).await;
    settle().await;
    pair.dead.store(false, Ordering::SeqCst);
    // The clock jumps past the end of the wait, as it does when a machine wakes.
    tokio::time::advance(24 * HOUR).await;
    settle().await;
    assert!(!call.is_finished(), "the sleep is no sign of a lost peer");
    pair.gate.add_permits(1);
    assert_eq!(
        call.await.expect("call task"),
        Ok(Bytes::from_static(b"held"))
    );
}

/// A timer fires at the next whole millisecond after its deadline.
const TIMER_STEP: Duration = Duration::from_millis(2);

/// Lets every task that is ready run, without moving the clock.
async fn settle() {
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
}
