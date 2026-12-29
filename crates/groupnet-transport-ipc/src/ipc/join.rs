//! The wire of an admitted IPC session: a join hello in each direction, the
//! acceptor's echo of the identity it admitted, and the dialer's
//! acknowledgement (see `docs/client-role.md`, section 2.1).
//!
//! Every field is the shared big-endian [`LengthHeader`] followed by its
//! bytes. Readers check the magic before they wait for more bytes and every
//! length before they allocate, so a static introduction or a foreign
//! protocol is refused at once and an oversized claim never allocates.

use std::io;

use groupnet_core::NodeId;
use groupnet_transport::admission::MAX_CREDENTIAL_BYTES;
use groupnet_transport::framing::{LengthHeader, read_field, read_id, write_vectored};
use groupnet_transport::{MAX_NODE_ID_BYTES, validate_node_id};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use zerocopy::IntoBytes;

/// The first bytes of an admitted session's hello. A static endpoint's
/// introduction starts with `GNI1` and is refused here.
const MAGIC: [u8; 4] = *b"GNIJ";

/// One side's claim: its routing identity and opaque credential.
#[derive(Debug)]
pub(super) struct Hello {
    pub(super) node: NodeId,
    pub(super) credential: Vec<u8>,
}

/// Writes the hello of `local` in one vectored write.
pub(super) async fn write_hello(
    stream: &mut (impl AsyncWrite + Unpin),
    local: &NodeId,
    credential: &[u8],
) -> io::Result<()> {
    validate_node_id(local, MAX_NODE_ID_BYTES)?;
    let node = local.as_str().as_bytes();
    write_vectored(
        stream,
        &[
            &MAGIC,
            LengthHeader::new(node.len())?.as_bytes(),
            node,
            LengthHeader::new(credential.len())?.as_bytes(),
            credential,
        ],
    )
    .await
}

/// Reads a hello written by [`write_hello`].
pub(super) async fn read_hello(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<Hello> {
    let mut magic = [0; 4];
    stream.read_exact(&mut magic).await?;
    if magic != MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "not an admitted IPC hello",
        ));
    }
    let node = read_id(stream).await?;
    let credential = read_field(stream, MAX_CREDENTIAL_BYTES).await?;
    Ok(Hello { node, credential })
}

/// Writes one identity as a length-prefixed field: the acceptor's echo of
/// the identity it admitted, and the dialer's acknowledgement.
pub(super) async fn write_id(
    stream: &mut (impl AsyncWrite + Unpin),
    id: &NodeId,
) -> io::Result<()> {
    validate_node_id(id, MAX_NODE_ID_BYTES)?;
    let id = id.as_str().as_bytes();
    write_vectored(stream, &[LengthHeader::new(id.len())?.as_bytes(), id]).await
}

#[cfg(test)]
mod tests;
