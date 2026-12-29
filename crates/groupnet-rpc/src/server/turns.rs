//! The turns of one connection's calls: which run now, which wait for a
//! handler to finish, and which are refused. Admitting a call never waits, so
//! the connection's reader goes on to the next frame.

use std::pin::Pin;
use std::sync::{Arc, Mutex};

use futures_util::FutureExt;
use tokio::sync::{AcquireError, OwnedSemaphorePermit, Semaphore};
use tokio::task::unconstrained;

use crate::config::{CallLine, RpcServerConfig};
use crate::lock;

/// The handler slots of one connection and the bounded line for them.
pub(super) struct Turns {
    slots: Arc<Semaphore>,
    waiting: Arc<Mutex<Waiting>>,
    line: Option<CallLine>,
}

/// What the calls in line hold.
#[derive(Default)]
struct Waiting {
    calls: usize,
    bytes: usize,
}

/// One admitted call's turn, in arrival order. Dropping it leaves the line.
pub(super) enum Turn {
    /// A handler slot was free.
    Now { _slot: OwnedSemaphorePermit },
    /// The call is in line for one.
    Later(Place),
}

/// A place in the line.
pub(super) struct Place {
    slot: Pin<Box<dyn Future<Output = Result<OwnedSemaphorePermit, AcquireError>> + Send>>,
    _held: Held,
}

/// One waiting call's share of the bounds, returned when it drops.
struct Held {
    waiting: Arc<Mutex<Waiting>>,
    bytes: usize,
}

impl Drop for Held {
    fn drop(&mut self) {
        let mut waiting = lock(&self.waiting);
        waiting.calls -= 1;
        waiting.bytes -= self.bytes;
    }
}

impl Turns {
    pub(super) fn new(config: &RpcServerConfig) -> Self {
        Self {
            slots: Arc::new(Semaphore::new(config.max_concurrent_per_connection.get())),
            waiting: Arc::new(Mutex::new(Waiting::default())),
            line: config.waiting,
        }
    }

    /// Admits a call whose frame has `bytes` bytes, or returns `None` when
    /// the line is full or there is none. An empty line takes a call of any size, so a frame
    /// within the frame limit is never refused for its size alone.
    pub(super) fn admit(&self, bytes: usize) -> Option<Turn> {
        // A slot that frees goes to the line first, so this passes nobody.
        if let Ok(slot) = self.slots.clone().try_acquire_owned() {
            return Some(Turn::Now { _slot: slot });
        }
        let line = self.line?;
        let held = {
            let mut waiting = lock(&self.waiting);
            let total = waiting.bytes.saturating_add(bytes);
            if waiting.calls >= line.calls.get() || (waiting.calls > 0 && total > line.bytes.get())
            {
                return None;
            }
            waiting.calls += 1;
            waiting.bytes = total;
            Held {
                waiting: self.waiting.clone(),
                bytes,
            }
        };
        // Its first poll puts the call in the semaphore's line, so that poll
        // happens here, in arrival order, and not when the call's task first
        // runs. Unconstrained, because a spent task budget would skip it.
        let mut slot = Box::pin(unconstrained(self.slots.clone().acquire_owned()));
        match (&mut slot).now_or_never() {
            Some(slot) => slot.ok().map(|slot| Turn::Now { _slot: slot }),
            None => Some(Turn::Later(Place { slot, _held: held })),
        }
    }
}

impl Turn {
    /// Waits until the call has its handler slot, which it holds until the
    /// turn drops. The call leaves the line when it gets the slot; a wait
    /// that is dropped keeps the place until the turn itself drops.
    ///
    /// # Errors
    /// [`AcquireError`] once the slots are closed, which nothing does.
    pub(super) async fn wait(&mut self) -> Result<(), AcquireError> {
        if let Self::Later(place) = self {
            let slot = (&mut place.slot).await?;
            *self = Self::Now { _slot: slot };
        }
        Ok(())
    }
}
