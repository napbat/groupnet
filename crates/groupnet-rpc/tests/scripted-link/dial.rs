//! A carrier that groupnet does not know tells a caller the cause of a failed
//! dial through its own error type: a shared kind where one is in its source
//! chain, and else its own error as the source.

use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use bytes::Bytes;
use groupnet_core::NodeId;
use groupnet_rpc::{DialError, DialErrorKind, RpcClient, RpcError};
use groupnet_transport::bulk::DataPlane;
use groupnet_transport_mem::MemBulkNet;

use crate::link::Scripted;

async fn cause(dead: bool) -> DialError {
    let client = RpcClient::new(DataPlane::new(Scripted {
        inner: MemBulkNet::new().endpoint(NodeId::new("c")),
        slow: false,
        dead: Arc::new(AtomicBool::new(dead)),
        crossed: Arc::default(),
    }));
    let answer = client
        .call(&NodeId::new("nobody"), Bytes::new(), Duration::from_secs(5))
        .await;
    match answer {
        Err(RpcError::Unreachable(error)) => error,
        other => panic!("the dial fails: {other:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn a_shared_kind_is_found_below_the_carriers_error() {
    assert_eq!(cause(false).await.kind(), DialErrorKind::UnknownPeer);
}

#[tokio::test(start_paused = true)]
async fn a_cause_of_the_carrier_alone_is_kept_as_the_source() {
    let error = cause(true).await;
    assert_eq!(error.kind(), DialErrorKind::Other);
    let source = error.source().expect("the carrier's error is kept");
    assert_eq!(source.to_string(), "the cable is unplugged");
}
