//! The slots of a listener's pending handshakes, shared fairly between the
//! addresses that connect.
//!
//! An address may take every free slot, so many clients behind one address
//! connect at once while there is room. When no slot is free and one address
//! holds more than its share, the oldest pending handshake of the address that
//! holds the most gives its slot up. So connections that say nothing keep out
//! only themselves.
//!
//! When the slots are spread over many addresses and none is over its share,
//! the oldest pending handshake gives its slot up once it is stale
//! ([`STALE_DIVISOR`]). A handshake that is under way takes a few round trips,
//! and a silent one lasts until its deadline.
//!
//! A handshake whose claim the listener judges, or judged, gives nothing up
//! ([`Place::settle`]): a policy may use a credential up, and the peer could
//! not present it again.

use std::collections::{BTreeMap, HashMap};
use std::net::{IpAddr, Ipv6Addr};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use groupnet_transport::QueueCapacity;
use tokio::sync::{Notify, oneshot};
use tokio::time::Instant;

/// The slots of one listener, by default. Each one is a socket and a task that
/// wait for a stranger, for a few round trips when the stranger is a peer.
pub(crate) const DEFAULT_SLOTS: QueueCapacity = QueueCapacity::of(64);

/// Slots that one [`Source`] keeps when no slot is free, by default. A host
/// rarely has more clients that connect in the same moment, and sixteen such
/// hosts fit in [`DEFAULT_SLOTS`].
pub(crate) const DEFAULT_SHARE: QueueCapacity = QueueCapacity::of(4);

/// The part of its deadline after which a pending handshake is stale, as a
/// divisor: a stale one gives its place to a new connection when all places are
/// taken and no address is over its share.
///
/// The deadline allows for the slowest peer. A fifth of it, 1 s of the default
/// 5 s, is several round trips even across the world, and leaves a newcomer the
/// most of its own deadline.
pub const STALE_DIVISOR: u32 = 5;

/// The bits of an IPv6 address that name its network. The rest is the interface
/// identifier (RFC 4291, section 2.5.1), which a host chooses freely.
const NETWORK_BITS: u32 = 64;

/// Who connects from an address, for a limit or a count for each stranger: one
/// IPv4 address, or the /64 network of an IPv6 address, because one host
/// commonly chooses among all addresses of its /64. An IPv4 address that is
/// mapped into IPv6 is that IPv4 address.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Source(IpAddr);

impl Source {
    /// The source of a connection from `address`.
    #[must_use]
    pub const fn of(address: IpAddr) -> Self {
        Self(match address.to_canonical() {
            IpAddr::V6(address) => {
                let network = address.to_bits() >> NETWORK_BITS << NETWORK_BITS;
                IpAddr::V6(Ipv6Addr::from_bits(network))
            }
            address @ IpAddr::V4(_) => address,
        })
    }
}

/// The slots of one listener.
#[derive(Debug)]
pub(crate) struct Slots {
    max: usize,
    share: usize,
    /// The age from which a pending handshake gives its slot to a new connection
    /// when no slot is free and no address is over its share.
    stale: Duration,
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
    since: Instant,
    /// Whether the handshake keeps its slot ([`Place::settle`]).
    settled: bool,
    _keep: oneshot::Sender<()>,
}

/// One slot, held while a handshake is pending.
#[derive(Debug)]
pub(crate) struct Slot {
    slots: Arc<Slots>,
    id: u64,
    lost: oneshot::Receiver<()>,
}

/// Names one [`Slot`] inside the handshake that runs under it.
#[derive(Clone, Debug)]
pub(crate) struct Place {
    slots: Arc<Slots>,
    id: u64,
}

impl Place {
    /// Keeps the slot for this handshake from now on. `false` when another
    /// connection took it already: the handshake then ends without a judgment.
    pub(crate) fn settle(&self) -> bool {
        match self.slots.lock().held.get_mut(&self.id) {
            Some(held) => {
                held.settled = true;
                true
            }
            None => false,
        }
    }
}

impl State {
    /// The handshake that gives its slot up when none is free: the oldest one
    /// of the source that holds the most slots, if that is more than `share`,
    /// else the oldest one of all, if it is `stale` old.
    fn yielding(&self, share: usize, stale: Duration, now: Instant) -> Option<u64> {
        // The first entry of a source is its oldest one.
        let mut sources: HashMap<Source, (usize, Option<u64>)> = HashMap::new();
        for (&id, held) in &self.held {
            let (count, oldest) = sources.entry(held.source).or_default();
            *count += 1;
            if !held.settled {
                oldest.get_or_insert(id);
            }
        }
        sources
            .into_values()
            .filter(|(count, _)| *count > share)
            .filter_map(|(count, oldest)| Some((count, oldest?)))
            .max_by_key(|&(count, oldest)| (count, std::cmp::Reverse(oldest)))
            .map(|(_, oldest)| oldest)
            .or_else(|| {
                self.oldest()
                    .filter(|(_, since)| now.duration_since(*since) >= stale)
                    .map(|(id, _)| id)
            })
    }

    /// The oldest handshake that is not settled, and when it began.
    fn oldest(&self) -> Option<(u64, Instant)> {
        self.held
            .iter()
            .find(|(_, held)| !held.settled)
            .map(|(&id, held)| (id, held.since))
    }
}

impl Slots {
    /// `max` slots, of which one address keeps `share`, for handshakes that
    /// `deadline` ends.
    pub(crate) fn new(max: QueueCapacity, share: QueueCapacity, deadline: Duration) -> Arc<Self> {
        Arc::new(Self {
            max: max.get(),
            share: share.get(),
            stale: deadline / STALE_DIVISOR,
            state: Mutex::default(),
            freed: Notify::new(),
        })
    }

    /// Every critical section leaves a whole table, also when it panics.
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes a slot for a connection from `remote`. When none is free, an
    /// address over its share or a stale handshake gives one up; `None` when
    /// there is neither.
    pub(crate) fn take(self: &Arc<Self>, remote: IpAddr) -> Option<Slot> {
        let mut state = self.lock();
        if state.closed {
            return None;
        }
        let now = Instant::now();
        if state.held.len() >= self.max {
            let yielding = state.yielding(self.share, self.stale, now)?;
            state.held.remove(&yielding);
        }
        let id = state.next;
        state.next += 1;
        let (keep, lost) = oneshot::channel();
        state.held.insert(
            id,
            Held {
                source: Source::of(remote),
                since: now,
                settled: false,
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
            let oldest = {
                let state = self.lock();
                let yielding = || state.yielding(self.share, self.stale, Instant::now());
                if state.held.len() < self.max || yielding().is_some() {
                    return;
                }
                state.oldest()
            };
            // A slot given back since the check left its wake-up behind.
            let freed = self.freed.notified();
            match oldest {
                Some((_, since)) => {
                    let _ = tokio::time::timeout_at(since + self.stale, freed).await;
                }
                None => freed.await,
            }
        }
    }

    /// Takes a slot for a connection from `remote` as [`take`](Self::take)
    /// does, and waits for one when there is none. The room that
    /// [`room`](Self::room) saw can go before the connection comes: the
    /// handshake that would give its slot up can settle meanwhile. Not for
    /// slots that [`close`](Self::close).
    #[cfg(feature = "bulk")]
    pub(crate) async fn wait(self: &Arc<Self>, remote: IpAddr) -> Slot {
        loop {
            if let Some(slot) = self.take(remote) {
                return slot;
            }
            self.room().await;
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
    /// The name of the slot for the handshake that runs under it.
    pub(crate) fn place(&self) -> Place {
        Place {
            slots: self.slots.clone(),
            id: self.id,
        }
    }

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

    const DEADLINE: Duration = Duration::from_secs(5);

    const STRANGER: IpAddr = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1));

    fn slots(max: usize, share: usize) -> Arc<Slots> {
        Slots::new(QueueCapacity::of(max), QueueCapacity::of(share), DEADLINE)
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

    #[tokio::test(start_paused = true)]
    async fn many_addresses_with_silent_connections_keep_nobody_out_for_long() {
        let slots = slots(4, 4);
        let mut held: Vec<Slot> = (1..5)
            .map(|host| slots.take(other(host)).expect("free"))
            .collect();
        assert!(slots.take(other(5)).is_none(), "nobody is stale yet");
        tokio::time::advance(slots.stale).await;
        let _newcomer = slots.take(other(5)).expect("the oldest is stale");
        let gone: Vec<bool> = held.iter_mut().map(lost).collect();
        assert_eq!(gone, [true, false, false, false]);
    }

    #[cfg(feature = "bulk")]
    #[tokio::test(start_paused = true)]
    async fn a_listener_waits_for_a_stale_handshake_and_no_longer() {
        let slots = slots(2, 2);
        let _held: Vec<Slot> = (1..3)
            .map(|host| slots.take(other(host)).expect("free"))
            .collect();
        let start = Instant::now();
        let room = tokio::time::timeout(DEADLINE, slots.room()).await;
        assert!(room.is_ok(), "a silent connection keeps the listener");
        assert!(start.elapsed() < 2 * slots.stale);
    }

    #[tokio::test(start_paused = true)]
    async fn a_handshake_that_is_judged_keeps_its_slot() {
        let slots = slots(2, 1);
        let mut judged = slots.take(STRANGER).expect("free");
        assert!(judged.place().settle());
        let mut silent = slots.take(STRANGER).expect("free");
        let _next = slots.take(other(1)).expect("the silent one goes");
        assert!(lost(&mut silent) && !lost(&mut judged));
        assert!(!silent.place().settle(), "a lost slot is not judged");
        tokio::time::advance(slots.stale).await;
        let _last = slots.take(other(2)).expect("the stale one goes");
        assert!(!lost(&mut judged));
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
