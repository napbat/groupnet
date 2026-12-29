//! The slots of a listener's pending handshakes, shared fairly between the
//! addresses that connect.
//!
//! An address may take every free slot, so many clients behind one address
//! connect at once while there is room. When no slot is free and one address
//! holds more than its share, the oldest pending handshake of the address that
//! holds the most gives its slot up. So connections that say nothing keep out
//! only themselves, and a listener whose slots are spread over many addresses
//! drops nobody.

use std::collections::{BTreeMap, HashMap};
use std::net::IpAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use groupnet_transport::QueueCapacity;
use tokio::sync::{Notify, oneshot};

/// Slots that one address keeps when no slot is free, by default.
pub(crate) const DEFAULT_SHARE: QueueCapacity = QueueCapacity::of(4);

/// Who connects: an IPv4 address, or the /64 network of an IPv6 address,
/// because one host commonly chooses among all addresses of its /64.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Source {
    V4([u8; 4]),
    V6([u16; 4]),
}

impl Source {
    fn of(address: IpAddr) -> Self {
        match address.to_canonical() {
            IpAddr::V4(address) => Self::V4(address.octets()),
            IpAddr::V6(address) => {
                let [a, b, c, d, ..] = address.segments();
                Self::V6([a, b, c, d])
            }
        }
    }
}

/// The slots of one listener.
#[derive(Debug)]
pub(crate) struct Slots {
    max: usize,
    share: usize,
    state: Mutex<State>,
    /// Wakes [`Slots::room`] when a slot is given back.
    freed: Notify,
}

#[derive(Debug, Default)]
struct State {
    closed: bool,
    next: u64,
    /// The pending handshakes, the oldest first.
    held: BTreeMap<u64, Held>,
}

/// One pending handshake. Dropping it tells its [`Slot`] to give up.
#[derive(Debug)]
struct Held {
    source: Source,
    _keep: oneshot::Sender<()>,
}

/// One slot, held while a handshake is pending.
#[derive(Debug)]
pub(crate) struct Slot {
    slots: Arc<Slots>,
    id: u64,
    lost: oneshot::Receiver<()>,
}

impl State {
    /// The oldest handshake of the source that holds the most slots, if that
    /// is more than `share`.
    fn crowding(&self, share: usize) -> Option<u64> {
        // The first entry of a source is its oldest one.
        let mut sources: HashMap<Source, (usize, u64)> = HashMap::new();
        for (&id, held) in &self.held {
            sources.entry(held.source).or_insert((0, id)).0 += 1;
        }
        sources
            .into_values()
            .filter(|(count, _)| *count > share)
            .max_by_key(|&(count, oldest)| (count, std::cmp::Reverse(oldest)))
            .map(|(_, oldest)| oldest)
    }
}

impl Slots {
    pub(crate) fn new(max: QueueCapacity, share: QueueCapacity) -> Arc<Self> {
        Arc::new(Self {
            max: max.get(),
            share: share.get(),
            state: Mutex::default(),
            freed: Notify::new(),
        })
    }

    /// Every critical section leaves a whole table, also when it panics.
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes a slot for a connection from `remote`. When none is free, an
    /// address over its share gives one up; `None` when no address is.
    pub(crate) fn take(self: &Arc<Self>, remote: IpAddr) -> Option<Slot> {
        let mut state = self.lock();
        if state.closed {
            return None;
        }
        if state.held.len() >= self.max {
            let oldest = state.crowding(self.share)?;
            state.held.remove(&oldest);
        }
        let id = state.next;
        state.next += 1;
        let (keep, lost) = oneshot::channel();
        state.held.insert(
            id,
            Held {
                source: Source::of(remote),
                _keep: keep,
            },
        );
        Some(Slot {
            slots: self.clone(),
            id,
            lost,
        })
    }

    /// Waits until [`take`](Self::take) has a slot for a connection. One
    /// caller waits at a time.
    #[cfg(feature = "bulk")]
    pub(crate) async fn room(&self) {
        loop {
            {
                let state = self.lock();
                if state.held.len() < self.max || state.crowding(self.share).is_some() {
                    return;
                }
            }
            // A slot given back since the check left its wake-up behind.
            self.freed.notified().await;
        }
    }

    /// Gives out no further slot. Pending handshakes keep theirs.
    #[cfg(feature = "link")]
    pub(crate) fn close(&self) {
        self.lock().closed = true;
    }

    #[cfg(all(test, feature = "link"))]
    pub(crate) fn is_closed(&self) -> bool {
        self.lock().closed
    }

    #[cfg(all(test, feature = "link"))]
    pub(crate) fn available(&self) -> usize {
        self.max - self.lock().held.len()
    }
}

impl Slot {
    /// Runs `handshake` while the slot is held; `None` once another connection
    /// took the slot, and the handshake is dropped.
    pub(crate) async fn hold<F: Future>(&mut self, handshake: F) -> Option<F::Output> {
        tokio::select! {
            biased;
            done = handshake => Some(done),
            _ = &mut self.lost => None,
        }
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.slots.lock().held.remove(&self.id);
        self.slots.freed.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use super::*;

    const STRANGER: IpAddr = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1));

    fn slots(max: usize, share: usize) -> Arc<Slots> {
        Slots::new(QueueCapacity::of(max), QueueCapacity::of(share))
    }

    fn other(host: u8) -> IpAddr {
        IpAddr::V4(Ipv4Addr::new(198, 51, 100, host))
    }

    fn lost(slot: &mut Slot) -> bool {
        slot.lost.try_recv() == Err(oneshot::error::TryRecvError::Closed)
    }

    #[test]
    fn the_address_that_holds_the_most_gives_up_its_oldest_slots_down_to_its_share() {
        let slots = slots(6, 2);
        let mut honest = slots.take(other(1)).expect("free");
        let mut strange: Vec<Slot> = (0..5)
            .map(|_| slots.take(STRANGER).expect("the free slots are for anyone"))
            .collect();
        let _newcomers: Vec<Slot> = (2..5)
            .map(|host| slots.take(other(host)).expect("the stranger gives one up"))
            .collect();
        let gone: Vec<bool> = strange.iter_mut().map(lost).collect();
        assert_eq!(gone, [true, true, true, false, false]);
        assert!(!lost(&mut honest));
        assert!(slots.take(other(5)).is_none(), "nobody is over the share");
        drop(strange.pop());
        assert!(slots.take(other(5)).is_some(), "a slot came back");
    }

    #[test]
    fn a_flood_from_one_address_replaces_only_itself() {
        let slots = slots(4, 1);
        let mut honest = slots.take(other(1)).expect("free");
        let mut flood = std::collections::VecDeque::new();
        for _ in 0..100 {
            flood.push_back(slots.take(STRANGER).expect("its own oldest goes"));
            if flood.len() > 3 {
                drop(flood.pop_front());
            }
        }
        assert!(!lost(&mut honest));
    }

    #[test]
    fn addresses_of_one_ipv6_network_and_mapped_ipv4_addresses_are_one_source() {
        let of = |text: &str| Source::of(text.parse().expect("an address"));
        assert_eq!(of("2001:db8:1:2::1"), of("2001:db8:1:2:ffff::9"));
        assert_ne!(of("2001:db8:1:2::1"), of("2001:db8:1:3::1"));
        assert_eq!(of("::ffff:192.0.2.1"), of("192.0.2.1"));
        assert_ne!(of("192.0.2.1"), of("192.0.2.2"));
    }
}
