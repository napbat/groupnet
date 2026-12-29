//! A carrier of the test's own, as an application would write one: the
//! in-memory data plane behind a link that the test can slow down or cut, with
//! an error type that groupnet does not know.

use std::fmt;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use futures_util::io::{AsyncRead, AsyncWrite};
use groupnet_core::NodeId;
use groupnet_transport::bulk::BulkTransport;
use groupnet_transport_mem::MemBulkTransport;
use tokio::time::{Instant, Sleep, sleep};

/// Bytes a slow link carries in each [`TICK`], in each direction.
pub(crate) const CHUNK: usize = 4096;
pub(crate) const TICK: Duration = Duration::from_secs(1);

/// The carrier: it only dials.
#[derive(Debug)]
pub(crate) struct Scripted {
    pub(crate) inner: MemBulkTransport,
    pub(crate) slow: bool,
    /// Once set, writes vanish, nothing arrives, and nobody is told.
    pub(crate) dead: Arc<AtomicBool>,
    pub(crate) crossed: Arc<Mutex<Crossed>>,
}

/// Every byte that crossed the link.
#[derive(Debug, Default)]
pub(crate) struct Crossed {
    pub(crate) to_server: Vec<u8>,
    pub(crate) to_client: Vec<u8>,
}

/// The carrier's own error.
#[derive(Debug)]
pub(crate) enum ScriptedError {
    /// The network behind the link refused; its error may state a kind.
    Network(io::Error),
    /// A cause that only this carrier has.
    CableUnplugged,
}

impl fmt::Display for ScriptedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Network(_) => "the scripted link did not open",
            Self::CableUnplugged => "the cable is unplugged",
        })
    }
}

impl std::error::Error for ScriptedError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Network(error) => Some(error),
            Self::CableUnplugged => None,
        }
    }
}

impl BulkTransport for Scripted {
    type Error = ScriptedError;
    type Stream = Link;

    async fn connect(&self, to: &NodeId) -> Result<Link, ScriptedError> {
        if self.dead.load(Ordering::SeqCst) {
            return Err(ScriptedError::CableUnplugged);
        }
        let inner = self
            .inner
            .connect(to)
            .await
            .map_err(ScriptedError::Network)?;
        let tick = || self.slow.then(|| Box::pin(sleep(TICK)));
        Ok(Link {
            inner,
            dead: self.dead.clone(),
            crossed: self.crossed.clone(),
            read: tick(),
            write: tick(),
        })
    }

    async fn accept(&self) -> Result<(NodeId, Link), ScriptedError> {
        std::future::pending().await
    }
}

/// When a slow link carries its next chunk; `None` on a fast one.
type Tick = Option<Pin<Box<Sleep>>>;

/// The client's end of the link.
pub(crate) struct Link {
    inner: <MemBulkTransport as BulkTransport>::Stream,
    dead: Arc<AtomicBool>,
    crossed: Arc<Mutex<Crossed>>,
    read: Tick,
    write: Tick,
}

/// Waits for the next tick of a slow link and returns how much of `len` it
/// carries.
fn carried(tick: &mut Tick, cx: &mut Context<'_>, len: usize) -> Poll<usize> {
    let Some(tick) = tick else {
        return Poll::Ready(len);
    };
    ready!(tick.as_mut().poll(cx));
    Poll::Ready(len.min(CHUNK))
}

fn carry_next(tick: &mut Tick) {
    if let Some(tick) = tick {
        tick.as_mut().reset(Instant::now() + TICK);
    }
}

impl AsyncRead for Link {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let link = &mut *self;
        if link.dead.load(Ordering::SeqCst) {
            return Poll::Pending;
        }
        let len = ready!(carried(&mut link.read, cx, buf.len()));
        let read = ready!(Pin::new(&mut link.inner).poll_read(cx, &mut buf[..len]));
        carry_next(&mut link.read);
        if let Ok(read) = read {
            let mut crossed = link.crossed.lock().expect("record");
            crossed.to_client.extend_from_slice(&buf[..read]);
        }
        Poll::Ready(read)
    }
}

impl AsyncWrite for Link {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let link = &mut *self;
        if link.dead.load(Ordering::SeqCst) {
            // As a carrier does: accepted, and never delivered.
            return Poll::Ready(Ok(buf.len()));
        }
        let len = ready!(carried(&mut link.write, cx, buf.len()));
        let written = ready!(Pin::new(&mut link.inner).poll_write(cx, &buf[..len]));
        carry_next(&mut link.write);
        if let Ok(written) = written {
            let mut crossed = link.crossed.lock().expect("record");
            crossed.to_server.extend_from_slice(&buf[..written]);
        }
        Poll::Ready(written)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_close(cx)
    }
}
