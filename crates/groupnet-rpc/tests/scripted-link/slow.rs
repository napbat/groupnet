//! A frame that crosses in parts for longer than the server's idle timeout is
//! no idle connection, on its way in or out.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use groupnet_core::NodeId;
use groupnet_rpc::{RpcClient, RpcServer, RpcServerConfig, RpcStatus};
use groupnet_transport::bulk::DataPlane;
use groupnet_transport_mem::MemBulkNet;
use tokio::time::Instant;

use crate::link::{CHUNK, Scripted, TICK};

const IDLE: Duration = Duration::from_secs(30);

#[tokio::test(start_paused = true)]
async fn a_frame_that_crosses_for_longer_than_the_idle_timeout_arrives() {
    const TICKS: u32 = 256;

    let net = MemBulkNet::new();
    let _server = RpcServer::bind_with(
        DataPlane::new(net.endpoint(NodeId::new("s"))),
        |_from: NodeId, request: Bytes| async move { Ok::<_, RpcStatus>(request) },
        RpcServerConfig {
            idle_timeout: IDLE,
            ..RpcServerConfig::default()
        },
    )
    .expect("valid server limits");
    let client = RpcClient::new(DataPlane::new(Scripted {
        inner: net.endpoint(NodeId::new("c")),
        slow: true,
        dead: Arc::default(),
        crossed: Arc::default(),
    }));

    let payload = Bytes::from(vec![7; CHUNK * TICKS as usize]);
    let started = Instant::now();
    let answer = client
        .call(&NodeId::new("s"), payload.clone(), 10 * TICKS * TICK)
        .await;
    assert!(answer == Ok(payload), "{:?}", answer.map(|body| body.len()));
    assert!(started.elapsed() >= 2 * TICKS * TICK, "each way was slow");
}
