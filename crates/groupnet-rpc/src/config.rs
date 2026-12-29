//! Validated client and server limits: frame bounds, queue capacities,
//! destination/connection/subscription admission, subscription credit and
//! idle eviction timers.

mod error;

use std::num::{NonZeroU32, NonZeroUsize};
use std::time::Duration;

use groupnet_transport::QueueCapacity;
use groupnet_transport::framing::MAX_FRAME_BYTES;

use crate::codec::REQUEST_HEAD;

pub use error::{FrameLimitError, KeepaliveError, RpcConfigError, RpcServerConfigError};

/// The longest timer the RPC layer represents. A request's deadline travels
/// as `u32` milliseconds (~49.7 days): a call's timeout saturates to it (the
/// one permitted correction — the difference is unobservable), and every
/// configured timer must lie within it, so deadlines computed from them never
/// overflow the monotonic clock.
pub const MAX_TIMEOUT: Duration = Duration::from_millis(u32::MAX as u64);

/// A validated bound on one whole RPC frame, head included: at least the
/// longest RPC head, at most the data plane's
/// [`MAX_FRAME_BYTES`](groupnet_transport::framing::MAX_FRAME_BYTES).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FrameLimit(NonZeroUsize);

impl FrameLimit {
    /// The smallest limit: a request head with an empty payload.
    pub const MIN: Self = Self::of(REQUEST_HEAD);

    /// The data plane's frame ceiling.
    pub const MAX: Self = Self::of(MAX_FRAME_BYTES);

    /// The default on both sides: 16 MiB.
    pub const DEFAULT: Self = Self::of(16 << 20);

    /// One of the nonzero constants above.
    const fn of(bytes: usize) -> Self {
        Self(NonZeroUsize::new(bytes).expect("RPC frame limit constants are nonzero"))
    }

    /// Validates a limit of `bytes`.
    ///
    /// # Errors
    /// [`FrameLimitError::BelowMin`] under [`MIN`](Self::MIN),
    /// [`FrameLimitError::AboveMax`] over [`MAX`](Self::MAX).
    pub const fn new(bytes: usize) -> Result<Self, FrameLimitError> {
        match NonZeroUsize::new(bytes) {
            Some(limit) if bytes >= Self::MIN.get() && bytes <= Self::MAX.get() => Ok(Self(limit)),
            _ if bytes > Self::MAX.get() => Err(FrameLimitError::AboveMax(bytes)),
            _ => Err(FrameLimitError::BelowMin(bytes)),
        }
    }

    /// The limit in bytes.
    #[must_use]
    pub const fn get(self) -> usize {
        self.0.get()
    }

    /// The limit as the data plane's bounded send/receive argument.
    pub(crate) const fn frame_bytes(self) -> NonZeroUsize {
        self.0
    }

    /// Body bytes left under this limit after an RPC head of `head` bytes;
    /// every RPC head fits [`MIN`](Self::MIN).
    pub(crate) const fn body(self, head: usize) -> usize {
        self.get() - head
    }
}

impl Default for FrameLimit {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl TryFrom<usize> for FrameLimit {
    type Error = FrameLimitError;

    /// [`FrameLimit::new`] as a conversion.
    ///
    /// # Errors
    /// As [`FrameLimit::new`].
    fn try_from(bytes: usize) -> Result<Self, FrameLimitError> {
        Self::new(bytes)
    }
}

/// Checks the one rule of every timer: nonzero, at most [`MAX_TIMEOUT`].
fn check_timer<E>(value: Duration, zero: E, above_max: fn(Duration) -> E) -> Result<(), E> {
    if value.is_zero() {
        return Err(zero);
    }
    if value > MAX_TIMEOUT {
        return Err(above_max(value));
    }
    Ok(())
}

/// How long an end with the default [`Keepalive`] reads nothing before it asks.
/// A question is a few bytes, so one each 15 s costs a quiet link nothing.
const DEFAULT_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);

/// How long an end with the default [`Keepalive`] waits for an answer: two
/// intervals. A transport repeats a lost packet several times within 30 s, so a
/// link that loses a few packets keeps its connection.
const DEFAULT_KEEPALIVE_TIMEOUT: Duration = DEFAULT_KEEPALIVE_INTERVAL.saturating_mul(2);

/// Calls that a default client has in flight to one peer, and so the calls that
/// a default server lets wait on one connection: a client within its own limit
/// is never refused for its number of calls.
const DEFAULT_IN_FLIGHT: QueueCapacity = QueueCapacity::of(1024);

/// Handlers that a default server runs at once for one connection.
const DEFAULT_HANDLERS: QueueCapacity = QueueCapacity::of(64);

/// When one end of a connection gives up a peer that gives no sign of life.
///
/// Each end chooses for itself, and the choice works the same over every
/// carrier. An end with a keepalive that read nothing for the
/// [`interval`](Self::interval) asks its peer, and ends the connection when
/// nothing arrives for the [`timeout`](Self::timeout) after that. So a peer
/// that is gone ends the connection within the sum of both.
///
/// An end **without** a keepalive notices only what its carrier reports. No
/// carrier reports every loss: a network link can go dead without a word, and
/// a process that hangs or is suspended, or a pipe handle that a child process
/// inherited, keeps a local or an in-memory connection open. Its calls then
/// last until their own deadline, and its subscriptions, or a client's
/// presence at a server, without end. A tunnel of a runtime `Node` ends dead
/// sessions itself (`TunnelLimits::peer_timeout`), so RPC over one needs no
/// keepalive for the link.
///
/// A sign of life is any byte that arrives, or the answer of the peer's
/// *connection*. It shows that the peer's process runs its connections, and
/// not that a handler makes progress: the deadline of a call bounds that. So a
/// call that runs for long keeps its connection, and so does a large frame on
/// a slow link. What a carrier accepted before the question crosses first, so
/// give the ends of a slow link that carries large frames a keepalive each,
/// with the interval of one below the timeout of the other: a receiving end
/// then says unasked that it lives.
///
/// An end whose process or machine slept asks anew when it wakes, and gives up
/// nobody for the time that it slept itself. A peer that stayed awake does not
/// know of the sleep, and gives the sleeping end up.
///
/// This is not the `idle_timeout`, which ends a connection that works and that
/// nobody uses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Keepalive {
    interval: Duration,
    timeout: Duration,
}

impl Keepalive {
    /// Asks after `interval` without a byte, and gives up `timeout` later.
    ///
    /// # Errors
    /// The [`KeepaliveError`] naming the value that is zero or above
    /// [`MAX_TIMEOUT`].
    pub fn new(interval: Duration, timeout: Duration) -> Result<Self, KeepaliveError> {
        check_timer(
            interval,
            KeepaliveError::ZeroInterval,
            KeepaliveError::IntervalAboveMax,
        )?;
        check_timer(
            timeout,
            KeepaliveError::ZeroTimeout,
            KeepaliveError::TimeoutAboveMax,
        )?;
        Ok(Self { interval, timeout })
    }

    /// How long an end reads nothing before it asks.
    #[must_use]
    pub const fn interval(&self) -> Duration {
        self.interval
    }

    /// How long an end waits for a sign after it asked. While the question
    /// waits behind a frame that is still being written, progress of that
    /// frame counts as a sign.
    #[must_use]
    pub const fn timeout(&self) -> Duration {
        self.timeout
    }
}

impl Default for Keepalive {
    /// Asks after 15 s and gives up 30 s later.
    fn default() -> Self {
        Self {
            interval: DEFAULT_KEEPALIVE_INTERVAL,
            timeout: DEFAULT_KEEPALIVE_TIMEOUT,
        }
    }
}

/// Client limits, validated once by
/// [`RpcClient::with_config`](crate::RpcClient::with_config).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RpcConfig {
    /// How long opening a connection to a peer may take before the call
    /// fails [`Unreachable`](crate::RpcError::Unreachable). A call's own
    /// timeout still bounds it (and then fails
    /// [`NotSent`](crate::RpcError::NotSent): no connection opened, so
    /// nothing was sent). Nonzero, at most [`MAX_TIMEOUT`].
    pub connect_timeout: Duration,
    /// How long a connection with no call waiting on it stays open before
    /// the client closes it; the next call reconnects. Nonzero, at most
    /// [`MAX_TIMEOUT`]. Keep it below the servers'
    /// [`RpcServerConfig::idle_timeout`] so the client, which knows no call
    /// is in flight, closes first.
    pub idle_timeout: Duration,
    /// The largest RPC frame (head included) this client sends or accepts.
    /// Match the server's [`RpcServerConfig::max_frame_bytes`].
    pub max_frame_bytes: FrameLimit,
    /// Concurrent calls allowed to one peer; more wait for a slot within
    /// their own timeout. Also the capacity of the connection's outgoing
    /// frame queue (requests, subscribes, credit and cancels).
    pub max_in_flight_per_peer: QueueCapacity,
    /// Destinations the client tracks at once. A call to a new destination
    /// at the limit evicts one no call is using (its connection closes); if
    /// every destination has a call in progress it fails
    /// [`Saturated`](crate::RpcError::Saturated) without being sent. A
    /// destination with an open [`Subscription`](crate::Subscription) is in
    /// use.
    pub max_peers: QueueCapacity,
    /// Items a server may send on one subscription before the client grants
    /// more: the subscribe's wire `window`, and the most items one
    /// [`Subscription`](crate::Subscription) buffers. The client grants
    /// credit as the application consumes items, half a window (rounded
    /// up) at a time.
    pub subscription_window: NonZeroU32,
    /// Subscriptions open at once to one peer; one more fails
    /// [`TooManySubscriptions`](crate::RpcError::TooManySubscriptions)
    /// without being sent.
    pub max_subscriptions_per_peer: QueueCapacity,
    /// When to give up a server that gives no sign of life. Its calls and
    /// subscriptions then end
    /// [`ConnectionLost`](crate::RpcError::ConnectionLost). `None` (the
    /// default) sends nothing and gives nothing up: see [`Keepalive`] for what
    /// stays unnoticed then.
    pub keepalive: Option<Keepalive>,
}

impl Default for RpcConfig {
    /// 3 s to connect, 60 s idle, 16 MiB frames, 1024 calls in flight per
    /// peer, 1024 destinations, a 32-item subscription window, 64
    /// subscriptions per peer, no keepalive.
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(3),
            idle_timeout: Duration::from_secs(60),
            max_frame_bytes: FrameLimit::DEFAULT,
            max_in_flight_per_peer: DEFAULT_IN_FLIGHT,
            max_peers: QueueCapacity::of(1024),
            subscription_window: NonZeroU32::new(32).expect("32 is nonzero"),
            max_subscriptions_per_peer: QueueCapacity::of(64),
            keepalive: None,
        }
    }
}

impl RpcConfig {
    /// Checks the timers; frame, queue, window and subscription bounds are
    /// valid by construction.
    ///
    /// # Errors
    /// The first violated rule, naming its field: a zero timer or one above
    /// [`MAX_TIMEOUT`].
    pub fn validate(&self) -> Result<(), RpcConfigError> {
        check_timer(
            self.connect_timeout,
            RpcConfigError::ZeroConnectTimeout,
            RpcConfigError::ConnectTimeoutAboveMax,
        )?;
        check_timer(
            self.idle_timeout,
            RpcConfigError::ZeroIdleTimeout,
            RpcConfigError::IdleTimeoutAboveMax,
        )
    }
}

/// The line of one connection's calls that wait for a handler
/// ([`RpcServerConfig::waiting`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CallLine {
    /// Calls that wait at once. Keep it at least the clients'
    /// [`RpcConfig::max_in_flight_per_peer`], so that a client within its own
    /// limit is not refused for its number of calls.
    pub calls: QueueCapacity,
    /// Bytes of the request frames that wait at once. A call waits whatever
    /// its size when no other call does, so the line holds at most the larger
    /// of this and one frame.
    ///
    /// This counts for each connection: a server can hold it once for each of
    /// its [`RpcServerConfig::max_connections`]. Lower it where many clients,
    /// or clients that are not trusted, connect.
    pub bytes: NonZeroUsize,
}

impl Default for CallLine {
    /// As many calls as a default client has in flight (1024), and as many
    /// bytes as the handlers of a default connection hold (1 GiB).
    fn default() -> Self {
        const BYTES: NonZeroUsize =
            NonZeroUsize::new(DEFAULT_HANDLERS.get() * FrameLimit::DEFAULT.get())
                .expect("a handler holds at least one byte");
        Self {
            calls: DEFAULT_IN_FLIGHT,
            bytes: BYTES,
        }
    }
}

/// Server limits, validated once by
/// [`RpcServer::with_config`](crate::RpcServer::with_config) (or
/// [`RpcServer::bind_with`](crate::RpcServer::bind_with), which builds on it).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RpcServerConfig {
    /// The largest RPC frame (head included) this server accepts or sends.
    /// Match the clients' [`RpcConfig::max_frame_bytes`].
    pub max_frame_bytes: FrameLimit,
    /// Handlers run concurrently for one connection; at the limit further
    /// calls wait for one to finish, in arrival order and within their own
    /// deadline.
    pub max_concurrent_per_connection: QueueCapacity,
    /// The calls of one connection that may wait for a handler; `None` lets
    /// none wait. A call that may not wait is answered with an
    /// [`RpcStatus::TOO_MANY_CALLS`](crate::RpcStatus::TOO_MANY_CALLS) error
    /// without running, and the connection stays up. The server goes on
    /// reading the connection either way, so a cancel and the end of the
    /// connection take effect at once.
    ///
    /// Two nodes that call each other from their handlers can wait for each
    /// other until a deadline ends; with `None` such a circle is refused at
    /// once.
    pub waiting: Option<CallLine>,
    /// Connections served at once across all peers. At the limit
    /// [`RpcServer::serve`](crate::RpcServer::serve) refuses a connection
    /// ([`RpcServeError::AtCapacity`](crate::RpcServeError::AtCapacity)) and
    /// [`RpcServer::reserve`](crate::RpcServer::reserve) waits until one
    /// ends (idle eviction ends unused ones).
    pub max_connections: QueueCapacity,
    /// How long a connection with no request read, no handler running and no
    /// frame on its way in or out stays open; answers already produced are
    /// written before it closes. It ends connections that nobody uses;
    /// [`keepalive`](Self::keepalive) ends those whose client is gone.
    /// Nonzero, at most [`MAX_TIMEOUT`]. Keep it above the clients'
    /// [`RpcConfig::idle_timeout`]. A live subscription is running work: it
    /// keeps the connection from idling.
    pub idle_timeout: Duration,
    /// Subscriptions live at once on one connection. One more is answered
    /// with an [`RpcStatus::TOO_MANY_SUBSCRIPTIONS`](crate::RpcStatus::TOO_MANY_SUBSCRIPTIONS)
    /// error without running the subscribe handler; the connection stays up.
    /// Subscriptions do not count against `max_concurrent_per_connection`.
    pub max_subscriptions_per_connection: QueueCapacity,
    /// When to give up a client that gives no sign of life. Its handlers and
    /// subscriptions are then dropped, as when it leaves. `None` (the default)
    /// sends nothing and gives nothing up: see [`Keepalive`] for what stays
    /// unnoticed then. A keepalive does not count as use, so an unused
    /// connection still ends after [`idle_timeout`](Self::idle_timeout).
    pub keepalive: Option<Keepalive>,
}

impl Default for RpcServerConfig {
    /// 16 MiB frames, 64 concurrent handlers per connection and the default
    /// [`CallLine`] behind them, 1024 connections, 120 s idle, 64
    /// subscriptions per connection, no keepalive.
    fn default() -> Self {
        Self {
            max_frame_bytes: FrameLimit::DEFAULT,
            max_concurrent_per_connection: DEFAULT_HANDLERS,
            waiting: Some(CallLine::default()),
            max_connections: QueueCapacity::of(1024),
            idle_timeout: Duration::from_secs(120),
            max_subscriptions_per_connection: QueueCapacity::of(64),
            keepalive: None,
        }
    }
}

impl RpcServerConfig {
    /// Checks the idle timer; frame, queue and subscription bounds are valid
    /// by construction.
    ///
    /// # Errors
    /// [`RpcServerConfigError::ZeroIdleTimeout`] or
    /// [`RpcServerConfigError::IdleTimeoutAboveMax`].
    pub fn validate(&self) -> Result<(), RpcServerConfigError> {
        check_timer(
            self.idle_timeout,
            RpcServerConfigError::ZeroIdleTimeout,
            RpcServerConfigError::IdleTimeoutAboveMax,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_limits_span_the_longest_head_to_the_data_plane_ceiling() {
        assert_eq!(
            FrameLimit::new(REQUEST_HEAD - 1),
            Err(FrameLimitError::BelowMin(REQUEST_HEAD - 1))
        );
        assert_eq!(
            FrameLimit::new(MAX_FRAME_BYTES + 1),
            Err(FrameLimitError::AboveMax(MAX_FRAME_BYTES + 1))
        );
        assert_eq!(FrameLimit::new(REQUEST_HEAD), Ok(FrameLimit::MIN));
        assert_eq!(FrameLimit::new(MAX_FRAME_BYTES), Ok(FrameLimit::MAX));
        assert_eq!(FrameLimit::default().get(), 16 << 20);
        assert_eq!(FrameLimit::MIN.body(REQUEST_HEAD), 0);
        assert_eq!(FrameLimit::try_from(0), Err(FrameLimitError::BelowMin(0)));
    }

    #[test]
    fn each_client_timer_rule_is_rejected_by_name() {
        RpcConfig::default().validate().unwrap();
        let over = MAX_TIMEOUT + Duration::from_nanos(1);
        let cases = [
            (
                RpcConfig {
                    connect_timeout: Duration::ZERO,
                    ..RpcConfig::default()
                },
                RpcConfigError::ZeroConnectTimeout,
            ),
            (
                RpcConfig {
                    connect_timeout: over,
                    ..RpcConfig::default()
                },
                RpcConfigError::ConnectTimeoutAboveMax(over),
            ),
            (
                RpcConfig {
                    idle_timeout: Duration::ZERO,
                    ..RpcConfig::default()
                },
                RpcConfigError::ZeroIdleTimeout,
            ),
            (
                RpcConfig {
                    idle_timeout: over,
                    ..RpcConfig::default()
                },
                RpcConfigError::IdleTimeoutAboveMax(over),
            ),
        ];
        for (config, expected) in cases {
            assert_eq!(config.validate(), Err(expected));
        }
        RpcConfig {
            connect_timeout: MAX_TIMEOUT,
            idle_timeout: MAX_TIMEOUT,
            ..RpcConfig::default()
        }
        .validate()
        .unwrap();
    }

    #[test]
    fn each_server_timer_rule_is_rejected_by_name() {
        RpcServerConfig::default().validate().unwrap();
        let over = MAX_TIMEOUT + Duration::from_nanos(1);
        for (idle_timeout, expected) in [
            (Duration::ZERO, RpcServerConfigError::ZeroIdleTimeout),
            (over, RpcServerConfigError::IdleTimeoutAboveMax(over)),
        ] {
            let config = RpcServerConfig {
                idle_timeout,
                ..RpcServerConfig::default()
            };
            assert_eq!(config.validate(), Err(expected));
        }
        RpcServerConfig {
            idle_timeout: MAX_TIMEOUT,
            ..RpcServerConfig::default()
        }
        .validate()
        .unwrap();
    }
}
