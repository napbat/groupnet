//! One served connection: admission bookkeeping, the bounded frame reader,
//! the per-request handler and per-subscription tasks and the single answer
//! writer.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures_util::FutureExt;
use futures_util::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use groupnet_core::NodeId;
use groupnet_transport::bulk::DataStream;
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout_at};

use super::subscription::{Opening, SubscribeHandler, Subscriptions};
use super::turns::{Turn, Turns};
use crate::codec::{ERROR_HEAD, Encoded, Frame, RESPONSE_HEAD};
use crate::config::{CallLine, FrameLimit, RpcServerConfig};
use crate::{RpcStatus, write_frames};

/// Counts one live connection and holds its admission slot for as long as
/// it exists — including a task aborted before its first poll, since the
/// guard is moved into the future.
pub(super) struct Live {
    count: Arc<AtomicUsize>,
    _slot: OwnedSemaphorePermit,
}

impl Live {
    pub(super) fn enter(count: &Arc<AtomicUsize>, slot: OwnedSemaphorePermit) -> Self {
        count.fetch_add(1, Ordering::SeqCst);
        Self {
            count: count.clone(),
            _slot: slot,
        }
    }
}

impl Drop for Live {
    fn drop(&mut self) {
        self.count.fetch_sub(1, Ordering::SeqCst);
    }
}

/// How a connection's frame reader ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReadEnd {
    /// A clean end, a read error, or a frame a client must not send.
    Closed,
    /// No frame and no running handler or subscription for the idle timeout.
    Idle,
}

/// Serves one connection: requests and subscriptions are read and
/// dispatched, answers and items flow through a single writer. Either side
/// ending ends the connection, and with it every handler and subscription
/// still running for it; an idle connection first writes the answers its
/// finished handlers queued.
pub(super) async fn serve<T, H, F, S>(
    from: NodeId,
    stream: DataStream<T>,
    handlers: (H, S),
    config: RpcServerConfig,
    _live: Live,
) where
    T: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    H: Fn(NodeId, Bytes) -> F + Clone + Send + 'static,
    F: Future<Output = Result<Bytes, RpcStatus>> + Send + 'static,
    S: SubscribeHandler,
{
    let (read_half, write_half) = stream.into_inner().split();
    let mut reader = DataStream::new(read_half);
    let mut writer = DataStream::new(write_half);
    let (answers, mut queue) = mpsc::channel(config.max_concurrent_per_connection.get());
    let end = tokio::select! {
        end = read_frames(&mut reader, from, handlers, config, answers) => end,
        () = write_frames(&mut writer, &mut queue, config.max_frame_bytes) => ReadEnd::Closed,
    };
    if end == ReadEnd::Idle {
        // Every handler and subscription has finished and every answer
        // sender is gone (a sink keeps only a weak one), so the writer drains
        // the queue and returns.
        write_frames(&mut writer, &mut queue, config.max_frame_bytes).await;
    }
}

/// Resolves once every running handler and subscription has finished and
/// `idle` has then passed with nothing new to do.
async fn idle_out(work: &mut JoinSet<()>, idle: Duration) {
    while work.join_next().await.is_some() {}
    tokio::time::sleep(idle).await;
}

/// Reads frames until the connection ends: one bounded task per request,
/// one task per subscription, and credit and cancels applied to their
/// subscriptions. A request over the handler limit waits in its own task, so
/// the reader still sees the frames after it and the end of the connection.
/// Only a full answer queue holds the reader, and then the writer sees the
/// connection end. Returns on a clean end, a read error, any frame a client
/// must not send (or a subscription protocol violation), or idleness.
async fn read_frames<R, H, F, S>(
    reader: &mut DataStream<R>,
    from: NodeId,
    (handler, subscribe): (H, S),
    config: RpcServerConfig,
    answers: mpsc::Sender<Encoded>,
) -> ReadEnd
where
    R: AsyncRead + Unpin,
    H: Fn(NodeId, Bytes) -> F + Clone + Send + 'static,
    F: Future<Output = Result<Bytes, RpcStatus>> + Send + 'static,
    S: SubscribeHandler,
{
    let turns = Turns::new(&config);
    // Dropped with this future, which aborts every handler and subscription
    // still running. Declared first so it drops last: the table below ends
    // its subscriptions before their tasks are aborted.
    let mut work = JoinSet::new();
    let subscriptions = Subscriptions::new(
        config.max_subscriptions_per_connection.get(),
        config.max_frame_bytes,
    );
    loop {
        while work.try_join_next().is_some() {}
        let read = tokio::select! {
            read = reader.recv_bounded(config.max_frame_bytes.frame_bytes()) => read,
            () = idle_out(&mut work, config.idle_timeout) => return ReadEnd::Idle,
        };
        let Ok(Some(bytes)) = read else {
            return ReadEnd::Closed;
        };
        let received = Instant::now();
        let request = match Frame::decode(&bytes) {
            Ok(Frame::Request {
                id,
                deadline_ms,
                payload,
            }) => Request {
                from: from.clone(),
                id,
                deadline: received + Duration::from_millis(u64::from(deadline_ms)),
                payload,
            },
            Ok(Frame::Subscribe {
                id,
                window,
                payload,
            }) => {
                let opening = Opening {
                    from: from.clone(),
                    id,
                    window,
                    payload,
                };
                match subscriptions.open(opening, &subscribe, &answers, &mut work) {
                    Err(_violation) => return ReadEnd::Closed,
                    Ok(None) => {}
                    // The writer is gone only when the connection is; nobody
                    // to tell.
                    Ok(Some(refusal)) => {
                        let _ = answers.send(refusal).await;
                    }
                }
                continue;
            }
            Ok(Frame::Credit { id, grant }) => {
                if subscriptions.credit(id, grant).is_err() {
                    return ReadEnd::Closed;
                }
                continue;
            }
            Ok(Frame::Cancel { id }) => {
                subscriptions.cancel(id);
                continue;
            }
            Ok(
                Frame::Response { .. }
                | Frame::Error { .. }
                | Frame::Item { .. }
                | Frame::End { .. },
            )
            | Err(_) => return ReadEnd::Closed,
        };
        if let Some(turn) = turns.admit(bytes.len()) {
            work.spawn(answer(
                request,
                handler.clone(),
                answers.clone(),
                turn,
                config.max_frame_bytes,
            ));
        } else {
            let refusal = Frame::Error {
                id: request.id,
                status: too_many_calls(&config).truncated(config.max_frame_bytes.body(ERROR_HEAD)),
            };
            // The writer is gone only when the connection is; nobody to tell.
            let _ = answers.send(refusal.encode()).await;
        }
    }
}

/// The answer to a call that finds every handler busy and no place to wait.
fn too_many_calls(config: &RpcServerConfig) -> RpcStatus {
    let running = config.max_concurrent_per_connection.get();
    let message = match config.waiting {
        Some(CallLine { calls, bytes }) => format!(
            "at most {running} calls run and {calls} calls of {bytes} bytes wait per connection"
        ),
        None => format!("at most {running} calls run per connection"),
    };
    RpcStatus::new(RpcStatus::TOO_MANY_CALLS, message)
}

/// One decoded request, stamped with its server-side deadline.
struct Request {
    from: NodeId,
    id: u64,
    deadline: Instant,
    payload: Bytes,
}

/// Waits for the request's turn, runs its handler, both within its deadline,
/// and queues its answer. The turn is held until the answer is queued, so a
/// client that reads no answers cannot pile up finished calls.
async fn answer<H, F>(
    request: Request,
    handler: H,
    answers: mpsc::Sender<Encoded>,
    mut turn: Turn,
    max_frame_bytes: FrameLimit,
) where
    H: Fn(NodeId, Bytes) -> F + Send + 'static,
    F: Future<Output = Result<Bytes, RpcStatus>> + Send + 'static,
{
    let Request {
        from,
        id,
        deadline,
        payload,
    } = request;
    let deadline_exceeded = || RpcStatus::new(RpcStatus::DEADLINE_EXCEEDED, "deadline exceeded");
    let waited = timeout_at(deadline, turn.wait()).await;
    let outcome = if !matches!(waited, Ok(Ok(()))) || Instant::now() >= deadline {
        Err(deadline_exceeded())
    } else {
        // The call itself sits inside the guarded future, so a handler that
        // panics before returning its future is caught too.
        let run = AssertUnwindSafe(async move { handler(from, payload).await }).catch_unwind();
        match timeout_at(deadline, run).await {
            Err(_) => Err(deadline_exceeded()),
            Ok(Err(_panic)) => Err(RpcStatus::new(
                RpcStatus::HANDLER_PANICKED,
                "handler panicked",
            )),
            Ok(Ok(outcome)) => outcome,
        }
    };
    let max_message = max_frame_bytes.body(ERROR_HEAD);
    let frame = match outcome {
        Ok(body) if body.len() <= max_frame_bytes.body(RESPONSE_HEAD) => {
            Frame::Response { id, payload: body }
        }
        Ok(body) => Frame::Error {
            id,
            status: RpcStatus::new(
                RpcStatus::RESPONSE_TOO_LARGE,
                format!(
                    "response of {} bytes exceeds the {}-byte frame limit",
                    body.len(),
                    max_frame_bytes.get()
                ),
            )
            .truncated(max_message),
        },
        Err(status) => Frame::Error {
            id,
            status: status.truncated(max_message),
        },
    };
    // The writer is gone only when the connection is; nobody to tell.
    let _ = answers.send(frame.encode()).await;
}
