//! What crosses the wire between two ends with their default config: a request
//! and its answer, byte for byte, and nothing while the call runs.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use groupnet_core::NodeId;
use groupnet_rpc::{RpcClient, RpcServer, RpcStatus};
use groupnet_transport::bulk::DataPlane;
use groupnet_transport_mem::MemBulkNet;
use tokio::sync::Semaphore;
use tokio::time::timeout;

use crate::link::{Crossed, Scripted};

/// The call's budget: 3,600,000 ms, `0x0036_EE80` on the wire.
const HOUR: Duration = Duration::from_secs(3600);

#[tokio::test(start_paused = true)]
async fn default_ends_exchange_the_frames_of_the_call_and_nothing_else() {
    let net = MemBulkNet::new();
    let gate = Arc::new(Semaphore::new(0));
    let _server = RpcServer::bind(DataPlane::new(net.endpoint(NodeId::new("s"))), {
        let gate = gate.clone();
        move |_from: NodeId, request: Bytes| {
            let gate = gate.clone();
            async move {
                gate.acquire().await.expect("the gate stays open").forget();
                Ok::<_, RpcStatus>(request)
            }
        }
    });
    let crossed = Arc::<Mutex<Crossed>>::default();
    let client = RpcClient::new(DataPlane::new(Scripted {
        inner: net.endpoint(NodeId::new("c")),
        slow: false,
        dead: Arc::default(),
        crossed: crossed.clone(),
    }));

    let to = NodeId::new("s");
    let mut call = Box::pin(client.call(&to, Bytes::from_static(b"hi"), HOUR));
    assert!(timeout(HOUR / 2, &mut call).await.is_err(), "it still runs");
    gate.add_permits(1);
    assert_eq!(call.await, Ok(Bytes::from_static(b"hi")));

    let crossed = crossed.lock().expect("record");
    // The data plane's header (length, kind, three reserved bytes), then
    // version, kind, id, deadline and payload.
    assert_eq!(
        crossed.to_server,
        [
            0, 0, 0, 16, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x00, 0x36, 0xEE, 0x80, b'h',
            b'i'
        ]
    );
    assert_eq!(
        crossed.to_client,
        [
            0, 0, 0, 12, 0, 0, 0, 0, 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, b'h', b'i'
        ]
    );
}
