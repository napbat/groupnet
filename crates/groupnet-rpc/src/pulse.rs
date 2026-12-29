//! What one end of a connection knows about the bytes that cross it, and the
//! keepalive that rests on it.
//!
//! With a [`Keepalive`], an end that read nothing for the interval asks its
//! peer (Ping), and gives the connection up when nothing arrives within the
//! timeout. Without one it asks nothing and gives nothing up, but it answers a
//! peer that asks (Pong).
//!
//! Every byte that arrives is a sign of life, so a frame that takes long to
//! arrive keeps its connection. A Ping waits for the frame that is being
//! written; until it is out, progress of that write counts instead. Once the
//! Ping is out, only bytes that arrive count: a carrier accepts writes for a
//! while also after its peer is gone. What it accepted can take long to cross
//! a slow link, and the Ping then crosses it last. So an end with a keepalive
//! that receives and sent nothing itself for the interval says so unasked
//! (Pong), and the sender hears from it before the Ping arrives.

use std::io::{self, IoSlice, IoSliceMut};
use std::pin::Pin;
use std::sync::Mutex;
use std::task::{Context, Poll};

use futures_util::io::{AsyncRead, AsyncWrite};
use tokio::sync::Notify;
use tokio::time::{Instant, sleep_until};

use crate::codec::Frame;
use crate::config::Keepalive;
use crate::lock;

/// When bytes last crossed a connection, whether they are part of a frame that
/// is not whole yet, and what the ends asked each other.
pub(crate) struct Pulse {
    keepalive: Option<Keepalive>,
    signs: Mutex<Signs>,
    /// Wakes the writer for a Ping or a Pong.
    due: Notify,
    /// Wakes [`Pulse::lost`] when bytes answer its question.
    answered: Notify,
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
    question: Question,
    due: Due,
}

/// The state of this end's question to the peer.
#[derive(Clone, Copy)]
enum Question {
    /// Nothing is asked, or bytes answered.
    None,
    /// Asked at this time; the Ping is not written yet.
    Waiting(Instant),
    /// The Ping was written at this time.
    Sent(Instant),
}

/// The signs that wait for the writer.
#[derive(Default)]
struct Due {
    ping: bool,
    pong: bool,
}

/// A frame the connection itself sends, ahead of the queued frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Sign {
    Ping,
    Pong,
}

impl Sign {
    pub(crate) fn frame(self) -> Frame {
        match self {
            Self::Ping => Frame::Ping,
            Self::Pong => Frame::Pong,
        }
    }
}

impl Pulse {
    pub(crate) fn new(keepalive: Option<Keepalive>) -> Self {
        let now = Instant::now();
        Self {
            keepalive,
            signs: Mutex::new(Signs {
                read: now,
                written: now,
                arriving: false,
                writing: false,
                question: Question::None,
                due: Due::default(),
            }),
            due: Notify::new(),
            answered: Notify::new(),
        }
    }

    fn arrived(&self) {
        let mut signs = lock(&self.signs);
        signs.read = Instant::now();
        signs.arriving = true;
        // At most one in each interval, because its write starts the next.
        if let Some(keepalive) = self.keepalive
            && signs.read >= signs.written + keepalive.interval()
        {
            signs.due.pong = true;
            self.due.notify_one();
        }
        if !matches!(signs.question, Question::None) {
            signs.question = Question::None;
            self.answered.notify_one();
        }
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

    /// The peer asked: answer it. Any number of questions gets one answer
    /// while that answer waits, so a peer cannot pile them up.
    pub(crate) fn asked(&self) {
        lock(&self.signs).due.pong = true;
        self.due.notify_one();
    }

    /// The next frame the connection itself must send. Cancel-safe: a sign is
    /// taken only when the future completes.
    pub(crate) async fn due(&self) -> Sign {
        loop {
            {
                let mut signs = lock(&self.signs);
                if std::mem::take(&mut signs.due.ping) {
                    return Sign::Ping;
                }
                if std::mem::take(&mut signs.due.pong) {
                    return Sign::Pong;
                }
            }
            // A sign set since the check left its wake-up in the `Notify`.
            self.due.notified().await;
        }
    }

    /// Records that `sign` is written.
    pub(crate) fn sent(&self, sign: Sign) {
        let mut signs = lock(&self.signs);
        if sign == Sign::Ping && matches!(signs.question, Question::Waiting(_)) {
            signs.question = Question::Sent(Instant::now());
        }
    }

    /// Completes once the peer gave no sign of life for the keepalive's
    /// interval and then none for its timeout more. Never completes without a
    /// keepalive.
    pub(crate) async fn lost(&self) {
        let Some(keepalive) = self.keepalive else {
            return std::future::pending().await;
        };
        loop {
            let ask_at = lock(&self.signs).read + keepalive.interval();
            if Instant::now() < ask_at {
                sleep_until(ask_at).await;
                continue;
            }
            // Asking first, also when much more time passed than the
            // interval: a process that slept judges nobody by its own sleep.
            // The same holds when it slept while it waited for an answer.
            {
                let mut signs = lock(&self.signs);
                signs.question = Question::Waiting(Instant::now());
                signs.due.ping = true;
            }
            self.due.notify_one();
            loop {
                let since = {
                    let signs = lock(&self.signs);
                    match signs.question {
                        Question::None => break,
                        Question::Waiting(asked) => asked.max(signs.written),
                        Question::Sent(sent) => sent,
                    }
                };
                let give_up = since + keepalive.timeout();
                let now = Instant::now();
                if now >= give_up + keepalive.timeout() {
                    // This wait ended far too late: the process or the machine
                    // slept, and the answer can stand unread or be lost. Ask
                    // again.
                    break;
                }
                if now >= give_up {
                    return;
                }
                tokio::select! {
                    () = self.answered.notified() => {}
                    () = sleep_until(give_up) => {}
                }
            }
        }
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
