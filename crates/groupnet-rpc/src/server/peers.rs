//! The connections that one server serves now: whose they are, and the way to
//! end them.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use groupnet_core::NodeId;
use tokio::sync::{Notify, OwnedSemaphorePermit};

use crate::lock;

/// The served connections of one server.
#[derive(Default)]
pub(super) struct Peers(Mutex<Table>);

#[derive(Default)]
struct Table {
    /// Names the next connection; never used twice.
    next: u64,
    served: HashMap<u64, Served>,
}

struct Served {
    peer: NodeId,
    end: Arc<Notify>,
}

/// Lists one served connection and holds its admission slot for as long as it
/// exists — including a task aborted before its first poll, since the guard
/// is moved into the future.
pub(super) struct Live {
    peers: Arc<Peers>,
    key: u64,
    end: Arc<Notify>,
    _slot: OwnedSemaphorePermit,
}

impl Peers {
    /// Lists a connection of `peer`.
    pub(super) fn enter(self: &Arc<Self>, peer: NodeId, slot: OwnedSemaphorePermit) -> Live {
        let end = Arc::new(Notify::new());
        let key = {
            let mut table = lock(&self.0);
            let key = table.next;
            table.next += 1;
            let end = end.clone();
            table.served.insert(key, Served { peer, end });
            key
        };
        Live {
            peers: self.clone(),
            key,
            end,
            _slot: slot,
        }
    }

    pub(super) fn count(&self) -> usize {
        lock(&self.0).served.len()
    }

    /// Asks each connection whose peer `matches` to end; returns their number.
    pub(super) fn disconnect(&self, matches: impl Fn(&NodeId) -> bool) -> usize {
        lock(&self.0)
            .served
            .values()
            .filter(|served| matches(&served.peer))
            .map(|served| served.end.notify_one())
            .count()
    }
}

impl Live {
    /// Completes once the server asked this connection to end.
    pub(super) async fn ended(&self) {
        self.end.notified().await;
    }
}

impl Drop for Live {
    fn drop(&mut self) {
        lock(&self.peers.0).served.remove(&self.key);
    }
}
