//! The admission exchange that a data plane runs before its first stream byte.
//!
//! The dialer opens with a hello: the carrier's magic and the version byte
//! [`VERSION`], then its node id and its credential, each a field prefixed by
//! the shared big-endian [`LengthHeader`]. Ids are 1 to [`MAX_NODE_ID_BYTES`]
//! bytes, credentials at most [`MAX_CREDENTIAL_BYTES`]; a reader checks each
//! length before it allocates.
//!
//! The acceptor runs its policy on the claim and requires the accepted
//! identity to be the claimed one. It answers one status byte: [`ACCEPTED`]
//! followed by its own id as a length-prefixed field, or [`REFUSED`] alone,
//! after which it closes the connection. The dialer checks the status and that
//! the id is the peer it dialed. Stream bytes follow the answer.

use std::io;
use std::net::SocketAddr;

use groupnet_core::NodeId;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use zerocopy::{FromBytes, FromZeros, Immutable, IntoBytes, KnownLayout, Unaligned};

use super::{DialError, DialErrorKind};
use crate::MAX_NODE_ID_BYTES;
use crate::admission::{Admission, JoinRequest, MAX_CREDENTIAL_BYTES};
use crate::framing::{LengthHeader, write_vectored};

/// The exchange's version. A hello with any other version is refused.
const VERSION: u8 = 1;

/// Status byte of an admitted dialer; the acceptor's id follows.
const ACCEPTED: u8 = 0;

/// Status byte of a refused dialer; the acceptor closes after it.
const REFUSED: u8 = 1;

#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
#[repr(C)]
struct Hello {
    magic: [u8; 4],
    version: u8,
}

/// The exchange by which a [`BulkTransport`](super::BulkTransport) attributes
/// a connection: the dialer claims its id and presents an opaque credential,
/// the acceptor's [`Admission`] policy judges the claim, and the acceptor
/// answers with its own id. A transport runs it on a stream that both ends
/// just opened, under a deadline of its own.
///
/// The claim is as trustworthy as the stream it crosses: within the operating
/// system's boundary, or inside TLS toward a pinned key. The credential is an
/// application claim and no cryptographic proof.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdmissionHandshake {
    magic: [u8; 4],
}

impl AdmissionHandshake {
    /// The exchange of the carrier that `magic` names. Two carriers with
    /// different magics refuse each other.
    #[must_use]
    pub const fn new(magic: [u8; 4]) -> Self {
        Self { magic }
    }

    /// Runs the dialing side as `local` toward `peer`, presenting
    /// `credential`. Returns once the stream may carry data.
    ///
    /// # Errors
    /// A [`DialError`] as an `io::Error`: [`DialErrorKind::CredentialRefused`]
    /// when the acceptor refuses this endpoint, [`DialErrorKind::WrongPeer`]
    /// when it answers for another id. `InvalidData` for an unknown status or
    /// a malformed id; any I/O error, including the acceptor closing the
    /// connection without answering.
    pub async fn dial(
        self,
        stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
        local: &NodeId,
        credential: &[u8],
        peer: &NodeId,
    ) -> io::Result<()> {
        let hello = Hello {
            magic: self.magic,
            version: VERSION,
        };
        let id = local.as_str().as_bytes();
        write_vectored(
            stream,
            &[
                hello.as_bytes(),
                LengthHeader::new(id.len())?.as_bytes(),
                id,
                LengthHeader::new(credential.len())?.as_bytes(),
                credential,
            ],
        )
        .await?;
        stream.flush().await?;
        match stream.read_u8().await? {
            ACCEPTED => {}
            REFUSED => return Err(DialError::new(DialErrorKind::CredentialRefused).into()),
            _ => return Err(invalid("unknown bulk admission status")),
        }
        if read_id(stream).await? != *peer {
            let cause = refused("peer answered for another node id");
            return Err(DialError::with_source(DialErrorKind::WrongPeer, cause).into());
        }
        Ok(())
    }

    /// Runs the accepting side as `local`, returning the dialer's id once its
    /// claim is admitted and the answer is written. Without an `admission`
    /// policy every claim but `local` is admitted. A refused claim is answered
    /// before the error returns.
    ///
    /// # Errors
    /// `InvalidData` for a hello of another magic or version, or a malformed
    /// or oversized field (refused before the body is allocated);
    /// `PermissionDenied` for a dialer claiming this endpoint's id or a policy
    /// that accepts another identity than the claimed one; the policy's
    /// [`AdmissionError`](crate::admission::AdmissionError) as an `io::Error`;
    /// any I/O error.
    pub async fn accept(
        self,
        stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
        local: &NodeId,
        admission: Option<&dyn Admission>,
        remote: Option<SocketAddr>,
    ) -> io::Result<NodeId> {
        let mut hello = Hello::new_zeroed();
        stream.read_exact(hello.as_mut_bytes()).await?;
        if hello.magic != self.magic || hello.version != VERSION {
            return Err(invalid("unsupported bulk admission hello"));
        }
        let claimed = read_id(stream).await?;
        let credential = read_field(stream, MAX_CREDENTIAL_BYTES).await?;
        if let Err(error) = judge(local, &claimed, &credential, admission, remote).await {
            // Best effort: the refusal stands whether or not the dialer reads it.
            let _ = write_vectored(stream, &[&[REFUSED]]).await;
            let _ = stream.flush().await;
            return Err(error);
        }
        let id = local.as_str().as_bytes();
        let length = LengthHeader::new(id.len())?;
        write_vectored(stream, &[&[ACCEPTED], length.as_bytes(), id]).await?;
        stream.flush().await?;
        Ok(claimed)
    }
}

/// Admits `claimed` unless it is this endpoint's own id or `admission`
/// refuses it or renames it.
async fn judge(
    local: &NodeId,
    claimed: &NodeId,
    credential: &[u8],
    admission: Option<&dyn Admission>,
    remote: Option<SocketAddr>,
) -> io::Result<()> {
    if claimed == local {
        return Err(refused("peer claimed this endpoint's own id"));
    }
    let Some(policy) = admission else {
        return Ok(());
    };
    let accepted = policy
        .admit(JoinRequest::new(claimed, credential, remote))
        .await?;
    if accepted.node != *claimed {
        return Err(refused(
            "admission accepted another id than the claimed one",
        ));
    }
    Ok(())
}

/// Reads one field of at most `max` bytes, refusing a longer one before it
/// allocates.
async fn read_field(stream: &mut (impl AsyncRead + Unpin), max: usize) -> io::Result<Vec<u8>> {
    let mut header = LengthHeader::new_zeroed();
    stream.read_exact(header.as_mut_bytes()).await?;
    let mut bytes = vec![0; header.length_within(max)?];
    stream.read_exact(&mut bytes).await?;
    Ok(bytes)
}

/// Reads one id field: nonempty UTF-8 within the identity bound.
async fn read_id(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<NodeId> {
    let bytes = read_field(stream, MAX_NODE_ID_BYTES).await?;
    if bytes.is_empty() {
        return Err(invalid("handshake id is empty"));
    }
    String::from_utf8(bytes)
        .map(NodeId::new)
        .map_err(|_| invalid("handshake id is not UTF-8"))
}

fn refused(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, message)
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests;
