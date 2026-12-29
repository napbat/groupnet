//! The tests that every carrier passes.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use futures_util::io::{AsyncRead, AsyncWrite};
use groupnet::core::NodeId;
use groupnet::rpc::{
    Bytes, DataPlane, DialErrorKind, Keepalive, QueueCapacity, RpcClient, RpcConfig, RpcError,
    RpcServer, RpcServerConfig, RpcServerHandle, RpcStatus, SubscriptionSink,
};
use groupnet::transport::bulk::BulkTransport;
use tokio::sync::{Notify, Semaphore, mpsc};
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::carriers::{CLIENT, Ends, SERVER};

/// Bounds only a hung regression; nothing waits for it to pass.
const CALL: Duration = Duration::from_secs(3600);

const INTERVAL: Duration = Duration::from_secs(10);
const TIMEOUT: Duration = Duration::from_secs(20);

fn text(text: &'static str) -> Bytes {
    Bytes::from_static(text.as_bytes())
}

/// A server whose calls echo: `held` first reports on `started` and waits for
/// `gate`. Its subscriptions count down from their first byte, and one that
/// starts at zero holds and reports on `dropped` when it ends.
struct Server {
    handle: RpcServerHandle,
    gate: Arc<Semaphore>,
    started: mpsc::UnboundedReceiver<()>,
    dropped: mpsc::UnboundedReceiver<()>,
}

struct ReportDrop(mpsc::UnboundedSender<()>);

impl Drop for ReportDrop {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

fn serve<B: BulkTransport>(plane: DataPlane<B>, config: RpcServerConfig) -> Server {
    let gate = Arc::new(Semaphore::new(0));
    let (start, started) = mpsc::unbounded_channel();
    let (end, dropped) = mpsc::unbounded_channel();
    let calls = {
        let gate = gate.clone();
        move |_from: NodeId, request: Bytes| {
            let (gate, start) = (gate.clone(), start.clone());
            async move {
                if request == "held" {
                    let _ = start.send(());
                    gate.acquire().await.expect("the gate stays open").forget();
                }
                Ok::<_, RpcStatus>(request)
            }
        }
    };
    let subscriptions = move |_from: NodeId, from: Bytes, mut sink: SubscriptionSink| {
        let end = ReportDrop(end.clone());
        async move {
            let count = from.first().copied().unwrap_or(0);
            for n in (1..=count).rev() {
                if sink.send(Bytes::from(vec![n])).await.is_err() {
                    return Ok(());
                }
            }
            if count == 0 {
                let _end = end;
                let _ = sink.send(Bytes::new()).await;
                std::future::pending::<()>().await;
            }
            Ok::<(), RpcStatus>(())
        }
    };
    let handle = RpcServer::with_subscriptions_config(calls, subscriptions, config)
        .expect("valid server limits")
        .accept_on(plane);
    Server {
        handle,
        gate,
        started,
        dropped,
    }
}

pub(crate) async fn concurrent_calls_share_one_connection<B: BulkTransport>(ends: Ends<B>) {
    let server = serve(ends.server, RpcServerConfig::default());
    let client = RpcClient::new(ends.client);
    let mut calls = JoinSet::new();
    for n in 0..16_u8 {
        let client = client.clone();
        calls.spawn(async move {
            // Above one buffer of every carrier, so the frames interleave.
            let payload = Bytes::from(vec![n; 200_000]);
            client.call(&SERVER, payload.clone(), CALL).await == Ok(payload)
        });
    }
    while let Some(echoed) = calls.join_next().await {
        assert!(echoed.expect("call task"), "each call got its own answer");
    }
    assert_eq!(server.handle.connections(), 1);
}

pub(crate) async fn a_subscription_streams_ends_and_cancels<B: BulkTransport>(ends: Ends<B>) {
    let mut server = serve(ends.server, RpcServerConfig::default());
    let client = RpcClient::new(ends.client);
    let mut countdown = client
        .subscribe(&SERVER, Bytes::from_static(&[100]), CALL)
        .await
        .expect("sent");
    let mut expected = 100;
    while let Some(item) = countdown.next().await {
        assert_eq!(item.expect("an item").as_ref(), [expected]);
        expected -= 1;
    }
    assert_eq!(expected, 0, "every item came before the end");

    let mut held = client
        .subscribe(&SERVER, Bytes::from_static(&[0]), CALL)
        .await
        .expect("sent");
    assert_eq!(held.next().await, Some(Ok(Bytes::new())));
    drop(held);
    server.dropped.recv().await.expect("the cancel arrives");
}

pub(crate) async fn a_call_without_a_place_to_wait_is_refused<B: BulkTransport>(ends: Ends<B>) {
    let mut server = serve(
        ends.server,
        RpcServerConfig {
            max_concurrent_per_connection: QueueCapacity::MIN,
            waiting: None,
            ..RpcServerConfig::default()
        },
    );
    let client = RpcClient::new(ends.client);
    let held = tokio::spawn({
        let client = client.clone();
        async move { client.call(&SERVER, text("held"), CALL).await }
    });
    server.started.recv().await.expect("the handler runs");
    match client.call(&SERVER, text("over"), CALL).await {
        Err(RpcError::Remote(status)) => assert_eq!(status.code, RpcStatus::TOO_MANY_CALLS),
        other => panic!("the call is refused: {other:?}"),
    }
    server.gate.add_permits(1);
    assert_eq!(held.await.expect("call task"), Ok(text("held")));
}

pub(crate) async fn a_disconnected_peer_loses_its_calls<B: BulkTransport>(ends: Ends<B>) {
    let mut server = serve(ends.server, RpcServerConfig::default());
    let client = RpcClient::new(ends.client);
    let held = tokio::spawn({
        let client = client.clone();
        async move { client.call(&SERVER, text("held"), CALL).await }
    });
    server.started.recv().await.expect("the handler runs");
    assert_eq!(server.handle.disconnect(|peer| *peer == *CLIENT), 1);
    assert_eq!(
        held.await.expect("call task"),
        Err(RpcError::ConnectionLost)
    );
    assert_eq!(
        client.call(&SERVER, text("again"), CALL).await,
        Ok(text("again"))
    );
}

pub(crate) async fn a_dial_to_an_unknown_peer_says_so<B: BulkTransport>(ends: Ends<B>) {
    let client = RpcClient::new(ends.client);
    assert_eq!(
        client
            .call(&NodeId::new("nobody"), Bytes::new(), CALL)
            .await,
        Err(RpcError::Unreachable(DialErrorKind::UnknownPeer.into()))
    );
}

fn asking() -> RpcConfig {
    RpcConfig {
        keepalive: Some(Keepalive::new(INTERVAL, TIMEOUT).expect("valid timers")),
        ..RpcConfig::default()
    }
}

/// The peer's end stays open and reads nothing more, as a process that hangs
/// does. From there on the clock is paused, and moves only when nothing runs.
pub(crate) async fn a_peer_that_never_answers_is_given_up<B: BulkTransport>(ends: Ends<B>) {
    let client = RpcClient::with_config(ends.client, asking()).expect("valid client limits");
    let call = tokio::spawn(async move { client.call(&SERVER, text("held"), CALL).await });
    let (_, mut hung) = ends.server.accept().await.expect("the client connects");
    hung.recv().await.expect("the request arrives");

    tokio::time::pause();
    let hangs = Instant::now();
    assert_eq!(
        call.await.expect("call task"),
        Err(RpcError::ConnectionLost)
    );
    let noticed = hangs.elapsed();
    assert!(noticed >= TIMEOUT, "it waited: {noticed:?}");
    // The last byte came at most a moment before the clock stopped.
    assert!(
        noticed <= INTERVAL + TIMEOUT + Duration::from_millis(10),
        "{noticed:?}"
    );
    drop(hung);
}

/// The handler is busy for ten intervals, and the server's connection answers
/// each question meanwhile.
pub(crate) async fn a_busy_handler_keeps_its_connection<B: BulkTransport>(ends: Ends<B>) {
    let mut server = serve(ends.server, RpcServerConfig::default());
    let arrivals = Arc::new(Arrivals::default());
    let watched = Watched {
        inner: ends.client,
        arrivals: arrivals.clone(),
    };
    let client =
        RpcClient::with_config(DataPlane::new(watched), asking()).expect("valid client limits");
    let call = tokio::spawn(async move { client.call(&SERVER, text("held"), CALL).await });
    server.started.recv().await.expect("the handler runs");

    // While a blocking task runs, a paused clock moves only by hand, so the
    // answers of a real carrier are awaited and not overtaken.
    let (release, released) = std::sync::mpsc::channel::<()>();
    let hold = tokio::task::spawn_blocking(move || released.recv());
    tokio::time::pause();
    for _ in 0..10 {
        let before = arrivals.count.load(Ordering::SeqCst);
        // A timer fires at the next whole millisecond, so step past it.
        tokio::time::advance(INTERVAL + Duration::from_millis(2)).await;
        while arrivals.count.load(Ordering::SeqCst) == before {
            arrivals.more.notified().await;
        }
        assert!(!call.is_finished(), "the connection is kept");
    }
    server.gate.add_permits(1);
    assert_eq!(call.await.expect("call task"), Ok(text("held")));
    drop(release);
    let _ = hold.await.expect("the hold ends");
}

/// The reads that brought bytes to the client.
#[derive(Default)]
struct Arrivals {
    count: AtomicU64,
    more: Notify,
}

/// A carrier that reports its [`Arrivals`].
struct Watched<B: BulkTransport> {
    inner: DataPlane<B>,
    arrivals: Arc<Arrivals>,
}

struct WatchedStream<S> {
    inner: S,
    arrivals: Arc<Arrivals>,
}

impl<B: BulkTransport> BulkTransport for Watched<B> {
    type Error = B::Error;
    type Stream = WatchedStream<B::Stream>;

    async fn connect(&self, to: &NodeId) -> Result<Self::Stream, B::Error> {
        Ok(WatchedStream {
            inner: self.inner.connect(to).await?.into_inner(),
            arrivals: self.arrivals.clone(),
        })
    }

    async fn accept(&self) -> Result<(NodeId, Self::Stream), B::Error> {
        std::future::pending().await
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for WatchedStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let read = ready!(Pin::new(&mut self.inner).poll_read(cx, buf));
        self.arrivals.count.fetch_add(1, Ordering::SeqCst);
        self.arrivals.more.notify_one();
        Poll::Ready(read)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for WatchedStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_close(cx)
    }
}
