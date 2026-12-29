//! A carrier over one stream that is open already.

use std::fmt;
use std::future::{Future, ready};
use std::io;
use std::sync::{Mutex, PoisonError};

use futures_util::io::{AsyncRead, AsyncWrite};
use groupnet_core::NodeId;

use super::{BulkTransport, DialError, DialErrorKind};

/// The transport of a stream that something else opened, such as the standard
/// streams of a child process or a forwarded socket.
///
/// The one who opened the stream knows who is at its other end, and states it as
/// `peer`: the transport has no handshake of its own. The first
/// [`connect`](BulkTransport::connect) to that peer gets the stream. Each later
/// one fails, so a connection that broke is never replaced in silence; open a
/// new stream and make a new transport for it. The transport accepts nothing.
///
/// A server serves its own end of such a stream directly, as one accepted
/// [`DataStream`](super::DataStream).
pub struct OneStream<S> {
    peer: NodeId,
    stream: Mutex<Option<S>>,
}

impl<S> OneStream<S> {
    /// The transport of `stream`, whose other end is `peer`.
    pub const fn new(peer: NodeId, stream: S) -> Self {
        Self {
            peer,
            stream: Mutex::new(Some(stream)),
        }
    }

    /// Hands the stream out, one time.
    fn take(&self, to: &NodeId) -> Result<S, DialError> {
        if *to != self.peer {
            return Err(DialError::new(DialErrorKind::UnknownPeer));
        }
        self.stream
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .ok_or_else(|| DialError::with_source(DialErrorKind::Other, StreamTaken))
    }
}

impl<S> fmt::Debug for OneStream<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OneStream")
            .field("peer", &self.peer)
            .finish_non_exhaustive()
    }
}

impl<S: AsyncRead + AsyncWrite + Send + Unpin + 'static> BulkTransport for OneStream<S> {
    type Error = io::Error;
    type Stream = S;

    fn connect(&self, to: &NodeId) -> impl Future<Output = io::Result<S>> + Send {
        ready(self.take(to).map_err(io::Error::from))
    }

    fn accept(&self) -> impl Future<Output = io::Result<(NodeId, S)>> + Send {
        ready(Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "a transport of one open stream accepts nothing",
        )))
    }
}

/// The one stream of a [`OneStream`] is used up.
#[derive(Debug)]
struct StreamTaken;

impl fmt::Display for StreamTaken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the one stream of this transport was used already")
    }
}

impl std::error::Error for StreamTaken {}

#[cfg(test)]
mod tests {
    use futures::executor::block_on;
    use futures_util::io::Cursor;

    use super::*;

    #[test]
    fn the_stream_goes_once_and_only_to_its_peer() {
        let peer = NodeId::new("peer");
        let transport = OneStream::new(peer.clone(), Cursor::new(vec![7]));
        let refused = |to: &NodeId| {
            let error = block_on(transport.connect(to)).expect_err("no stream");
            DialError::of(error).kind()
        };
        assert_eq!(refused(&NodeId::new("other")), DialErrorKind::UnknownPeer);
        let stream = block_on(transport.connect(&peer)).expect("the first dial");
        assert_eq!(stream.into_inner(), [7]);
        assert_eq!(refused(&peer), DialErrorKind::Other);
        let error = block_on(transport.accept()).expect_err("nothing to accept");
        assert_eq!(error.kind(), io::ErrorKind::Unsupported);
    }
}
