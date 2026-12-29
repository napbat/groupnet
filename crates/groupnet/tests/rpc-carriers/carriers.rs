//! How each carrier opens a server's and a client's data plane.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use groupnet::core::NodeId;
use groupnet::transport::admission::OpenAdmission;
use groupnet::transport::bulk::{BulkTransport, DataPlane};
use groupnet::transport::ipc::{IpcAddress, IpcBulkDialConfig, IpcBulkTransport};
use groupnet::transport::mem::{MemBulkNet, MemBulkTransport};
use groupnet::transport::tcp::{
    TcpBulkTransport, TcpTls, TcpTlsConfig, TcpTlsDialConfig, TcpTlsKey,
};

/// The server's id.
pub(crate) static SERVER: LazyLock<NodeId> = LazyLock::new(|| NodeId::new("server"));

/// The client's id.
pub(crate) static CLIENT: LazyLock<NodeId> = LazyLock::new(|| NodeId::new("client"));

/// Two ends of one carrier; the client knows where [`SERVER`] is.
pub(crate) struct Ends<B: BulkTransport> {
    pub(crate) server: DataPlane<B>,
    pub(crate) client: DataPlane<B>,
}

fn ends<B: BulkTransport>(server: B, client: B) -> Ends<B> {
    Ends {
        server: DataPlane::new(server),
        client: DataPlane::new(client),
    }
}

pub(crate) async fn memory() -> Ends<MemBulkTransport> {
    let net = MemBulkNet::new();
    ends(net.endpoint(SERVER.clone()), net.endpoint(CLIENT.clone()))
}

pub(crate) async fn ipc() -> Ends<IpcBulkTransport> {
    let address = address();
    let server = IpcBulkTransport::bind(SERVER.clone(), &address).expect("bind");
    let client = IpcBulkTransport::dial_only(CLIENT.clone(), IpcBulkDialConfig::default())
        .expect("valid client");
    client
        .register_peer(SERVER.clone(), address)
        .expect("valid address");
    ends(server, client)
}

pub(crate) async fn tcp() -> Ends<TcpBulkTransport> {
    let server = TcpBulkTransport::bind(SERVER.clone(), "127.0.0.1:0")
        .await
        .expect("bind");
    let client = TcpBulkTransport::dial_only(CLIENT.clone()).expect("valid id");
    client.register_peer(SERVER.clone(), server.local_addr().expect("a listener"));
    ends(server, client)
}

pub(crate) async fn tls() -> Ends<TcpBulkTransport<TcpTls>> {
    let key = TcpTlsKey::generate().expect("key");
    let pin = key.public_key().clone();
    let server = TcpBulkTransport::bind_tls(
        SERVER.clone(),
        "127.0.0.1:0",
        TcpTlsConfig::new(key, Arc::new(OpenAdmission)),
    )
    .await
    .expect("bind");
    let client = TcpBulkTransport::dial_only_tls(CLIENT.clone(), TcpTlsDialConfig::default())
        .expect("valid client");
    let address = server.local_addr().expect("a listener");
    client.register_peer(SERVER.clone(), address, pin);
    ends(server, client)
}

/// A local address that no other test of any process uses.
fn address() -> IpcAddress {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let name = format!(
        "groupnet-rpc-carriers-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    #[cfg(windows)]
    {
        IpcAddress::NamedPipe(format!(r"\\.\pipe\{name}"))
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        let directory = std::env::temp_dir().join(name);
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&directory)
            .expect("private directory");
        IpcAddress::Unix(directory.join("server"))
    }
}
