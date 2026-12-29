//! The two halves of one connection's stream, the same at the client and at
//! the server: one reads whole frames, one writes the queued ones.

use futures_util::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadHalf, WriteHalf};
use groupnet_transport::bulk::DataStream;
use tokio::sync::mpsc;

use crate::codec::{Encoded, Frame};
use crate::config::FrameLimit;
use crate::pulse::{Metered, Pulse};

/// The reading half.
pub(crate) struct FrameReader<'a, S> {
    stream: DataStream<ReadHalf<Metered<'a, S>>>,
    pulse: &'a Pulse,
    limit: FrameLimit,
}

/// The writing half: the only code that writes to the stream, so frames never
/// interleave.
pub(crate) struct FrameWriter<'a, S> {
    stream: DataStream<WriteHalf<Metered<'a, S>>>,
    pulse: &'a Pulse,
    limit: FrameLimit,
}

/// One frame as it arrived.
pub(crate) struct Received {
    pub(crate) frame: Frame,
    /// The bytes of the whole frame.
    pub(crate) bytes: usize,
}

/// Splits a connection's stream, whose traffic goes on record in `pulse`.
pub(crate) fn split<S: AsyncRead + AsyncWrite + Unpin>(
    stream: DataStream<S>,
    pulse: &Pulse,
    limit: FrameLimit,
) -> (FrameReader<'_, S>, FrameWriter<'_, S>) {
    let (read, write) = Metered::new(stream.into_inner(), pulse).split();
    (
        FrameReader {
            stream: DataStream::new(read),
            pulse,
            limit,
        },
        FrameWriter {
            stream: DataStream::new(write),
            pulse,
            limit,
        },
    )
}

impl<S: AsyncRead + AsyncWrite + Unpin> FrameReader<'_, S> {
    /// The next frame, or `None` when the connection must end: the peer closed
    /// it, a read failed, or the bytes are no frame. Dropping the future loses
    /// what arrived of a frame, so the connection must end then too.
    pub(crate) async fn next(&mut self) -> Option<Received> {
        let bytes = self
            .stream
            .recv_bounded(self.limit.frame_bytes())
            .await
            .ok()??;
        self.pulse.frame_read();
        let frame = Frame::decode(&bytes).ok()?;
        Some(Received {
            frame,
            bytes: bytes.len(),
        })
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> FrameWriter<'_, S> {
    /// Writes the frames of `queue`. Returns when every sender is gone or a
    /// write fails (the connection is then torn down by its owner).
    pub(crate) async fn drain(&mut self, queue: &mut mpsc::Receiver<Encoded>) {
        while let Some(frame) = queue.recv().await {
            self.pulse.writing(true);
            if self
                .stream
                .send_bounded_parts(frame.head(), frame.body(), self.limit.frame_bytes())
                .await
                .is_err()
            {
                return;
            }
            self.pulse.writing(false);
        }
    }
}
