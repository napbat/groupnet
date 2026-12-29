//! What one end of a connection knows about the bytes that cross it.

use std::io::{self, IoSlice, IoSliceMut};
use std::pin::Pin;
use std::sync::Mutex;
use std::task::{Context, Poll};

use futures_util::io::{AsyncRead, AsyncWrite};
use tokio::time::Instant;

use crate::lock;

/// When bytes last crossed a connection, and whether they are part of a frame
/// that is not whole yet.
pub(crate) struct Pulse {
    signs: Mutex<Signs>,
}

struct Signs {
    /// When bytes last arrived, or the connection opened.
    read: Instant,
    /// When the stream last accepted bytes, or the connection opened.
    written: Instant,
    /// Whether bytes of a frame arrived whose rest did not.
    arriving: bool,
    /// Whether a queued frame is being written.
    writing: bool,
}

impl Pulse {
    pub(crate) fn new() -> Self {
        let now = Instant::now();
        Self {
            signs: Mutex::new(Signs {
                read: now,
                written: now,
                arriving: false,
                writing: false,
            }),
        }
    }

    fn arrived(&self) {
        let mut signs = lock(&self.signs);
        signs.read = Instant::now();
        signs.arriving = true;
    }

    fn accepted(&self) {
        lock(&self.signs).written = Instant::now();
    }

    /// Records that the bytes up to here made whole frames.
    pub(crate) fn frame_read(&self) {
        lock(&self.signs).arriving = false;
    }

    /// Records that the write of a queued frame starts or is done.
    pub(crate) fn writing(&self, writing: bool) {
        lock(&self.signs).writing = writing;
    }

    /// Whether a queued frame is written in part.
    pub(crate) fn is_writing(&self) -> bool {
        lock(&self.signs).writing
    }

    /// When the frame that is arriving or being written last made progress,
    /// if there is one.
    pub(crate) fn progress(&self) -> Option<Instant> {
        let signs = lock(&self.signs);
        let arriving = signs.arriving.then_some(signs.read);
        arriving.max(signs.writing.then_some(signs.written))
    }
}

/// A connection's stream that reports its bytes to a [`Pulse`].
pub(crate) struct Metered<'a, S> {
    stream: S,
    pulse: &'a Pulse,
}

impl<'a, S> Metered<'a, S> {
    pub(crate) fn new(stream: S, pulse: &'a Pulse) -> Self {
        Self { stream, pulse }
    }

    fn read(&self, polled: Poll<io::Result<usize>>) -> Poll<io::Result<usize>> {
        if matches!(polled, Poll::Ready(Ok(1..))) {
            self.pulse.arrived();
        }
        polled
    }

    fn wrote(&self, polled: Poll<io::Result<usize>>) -> Poll<io::Result<usize>> {
        if matches!(polled, Poll::Ready(Ok(1..))) {
            self.pulse.accepted();
        }
        polled
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Metered<'_, S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let polled = Pin::new(&mut self.stream).poll_read(cx, buf);
        self.read(polled)
    }

    fn poll_read_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &mut [IoSliceMut<'_>],
    ) -> Poll<io::Result<usize>> {
        let polled = Pin::new(&mut self.stream).poll_read_vectored(cx, bufs);
        self.read(polled)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Metered<'_, S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let polled = Pin::new(&mut self.stream).poll_write(cx, buf);
        self.wrote(polled)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let polled = Pin::new(&mut self.stream).poll_write_vectored(cx, bufs);
        self.wrote(polled)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_close(cx)
    }
}
