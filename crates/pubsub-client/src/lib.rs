//! Client library for the gaming PubSub broker.
//!
//! - [`Client`]: async (tokio) API.
//! - [`SyncClient`]: owns a small runtime; for game loops that call [`SyncClient::poll_events`]
//!   once per frame.
//!
//! `publish` never blocks: it queues, and one background task packs datagrams and batches
//! stream writes. The channel (datagram or stream) comes from the topic's reliability, learned
//! when the topic was created or discovered.

mod client;
#[cfg(feature = "gns")]
mod gns;
mod sync;

use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
pub use client::{Client, ClientEvent, Reply};
pub use pubsub_proto::{
    ClientId, ErrorCode, Message, ObjectField, ObjectType, ObjectTypeError, ObjectTypeId,
    Placement, Position, Reliability, Request, RequestId, Role, SessionError, TopicAlias,
    TopicFilter, TopicInfo, TopicName, WorldPlacement,
};
/// Re-exported for [`Client::connect_on`].
pub use quinn;

/// A client endpoint with enlarged UDP buffers, to share between clients with
/// [`Client::connect_on`].
///
/// # Errors
/// If the socket cannot be bound. Must be called inside a tokio runtime.
pub fn endpoint(bind: SocketAddr, socket_buffer_bytes: usize) -> std::io::Result<quinn::Endpoint> {
    pubsub_net::endpoint(bind, socket_buffer_bytes, None, false)
}
/// Certificate type for [`ClientConfig::with_pinned_cert`].
pub use rustls::pki_types::CertificateDer;
pub use sync::SyncClient;

/// Sets how the GNS polling thread waits for work: `None` (default), GNS's event-driven
/// manual poll mode; `Some(d)`, sleep `d` between checks (zero spins), which trades receive
/// latency against idle CPU.
#[cfg(feature = "gns")]
pub fn set_gns_poll_interval(interval: Option<Duration>) {
    pubsub_net::gns::set_poll_interval(interval);
}

/// How to reach the broker.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Transport {
    /// QUIC (TLS-authenticated). The default.
    #[default]
    Quic,
    /// Valve `GameNetworkingSockets`, on the broker's GNS listener. Needs the `gns` cargo
    /// feature. Encrypted but unauthenticated without Steam: benchmarks and trusted networks.
    Gns,
}

/// Connection settings.
#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// Broker address (its GNS listen address with [`Transport::Gns`]).
    pub server: SocketAddr,
    /// QUIC (default) or GNS. TLS, stream and socket settings below apply to QUIC only.
    pub transport: Transport,
    /// TLS server name (must match the certificate).
    pub server_name: String,
    /// Role to register as.
    pub role: Role,
    /// Credential sent in `Hello`.
    pub token: Bytes,
    /// Trust exactly this certificate instead of the system roots (dev and tests).
    pub pinned_cert: Option<CertificateDer<'static>>,
    /// Reliable bytes queued before `publish` returns [`PublishError::OutboxFull`].
    pub max_outbox_bytes: usize,
    /// Max reliable payload (must not exceed the broker's limit).
    pub max_payload_len: usize,
    /// Events buffered before the library stops reading (streams wait, datagrams drop).
    pub event_capacity: usize,
    /// Reliable topic streams the broker may open toward us at once (one per subscribed
    /// reliable topic). Defaults to 256 for players, 65536 for dedicated servers, which often
    /// subscribe to one topic per player (e.g. `input/#`).
    ///
    /// quinn keeps a slot for every stream the peer may open, used or not (about 64 B each),
    /// so this is also a memory cost per connection. A player subscribed to more reliable
    /// topics than this at once delays further topics until one ends: raise it for such games.
    pub max_uni_streams: u32,
    /// Keepalive interval; must be well below the idle timeout.
    pub keep_alive: Duration,
    /// Idle timeout.
    pub idle_timeout: Duration,
    /// UDP socket buffer size requested from the OS, for endpoints `connect` creates.
    pub socket_buffer_bytes: usize,
    /// How long the send task waits after a wakeup before draining (zero = yield once), so
    /// several `publish` calls share packets.
    pub send_linger: Duration,
    /// Decode the broker's XOR delta on unreliable topics. Must match the broker's
    /// `xor_delta_keyframe` (set there means set here).
    pub xor_delta: bool,
}

impl ClientConfig {
    /// Defaults for connecting to `server` as `role`.
    #[must_use]
    pub fn new(server: SocketAddr, server_name: impl Into<String>, role: Role) -> Self {
        Self {
            server,
            transport: Transport::Quic,
            server_name: server_name.into(),
            role,
            token: Bytes::new(),
            pinned_cert: None,
            max_outbox_bytes: 4 << 20,
            max_payload_len: 1 << 20,
            event_capacity: 64 * 1024,
            max_uni_streams: if role == Role::DedicatedServer {
                1 << 16
            } else {
                256
            },
            keep_alive: Duration::from_secs(2),
            idle_timeout: Duration::from_secs(10),
            socket_buffer_bytes: 2 << 20,
            send_linger: Duration::ZERO,
            xor_delta: false,
        }
    }

    /// Sets the `Hello` token.
    #[must_use]
    pub fn with_token(mut self, token: impl Into<Bytes>) -> Self {
        self.token = token.into();
        self
    }

    /// Trusts exactly `cert` (e.g. the broker's `--dev` certificate).
    #[must_use]
    pub fn with_pinned_cert(mut self, cert: CertificateDer<'static>) -> Self {
        self.pinned_cert = Some(cert);
        self
    }
}

/// Connection and request errors.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Invalid settings (TLS, timeouts).
    #[error("invalid configuration: {0}")]
    Config(String),
    /// Local socket.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// Could not start connecting.
    #[error(transparent)]
    Connect(#[from] quinn::ConnectError),
    /// The connection failed or was closed.
    #[error(transparent)]
    Connection(#[from] quinn::ConnectionError),
    /// The broker refused the handshake.
    #[error("rejected by broker: {code}: {reason}")]
    Rejected {
        /// Error code.
        code: ErrorCode,
        /// Detail from the broker.
        reason: String,
    },
    /// The broker refused a request.
    #[error("request failed: {code}: {reason}")]
    Request {
        /// Error code.
        code: ErrorCode,
        /// Detail from the broker.
        reason: String,
    },
    /// Refused locally (e.g. a player making a server-only request).
    #[error(transparent)]
    Session(#[from] SessionError),
    /// The connection is closed.
    #[error("connection closed")]
    Closed,
    /// `GameNetworkingSockets` setup or connection failure.
    #[error("gns: {0}")]
    Gns(String),
}

/// Why `publish` refused a message. Nothing was queued.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PublishError {
    /// Not created by us and not discovered (or lost since).
    #[error("unknown topic {0:?}")]
    UnknownTopic(TopicAlias),
    /// Too big for a datagram (unreliable) or for `max_payload_len` (reliable).
    #[error("payload of {len} bytes exceeds {max}")]
    PayloadTooLarge {
        /// Payload length.
        len: usize,
        /// Current maximum.
        max: usize,
    },
    /// The reliable backlog is full; retry later or slow down.
    #[error("outbox full")]
    OutboxFull,
    /// The connection does not support datagrams.
    #[error("datagrams unsupported")]
    DatagramsUnsupported,
    /// `publish_object`: this topic is not a field of the object.
    #[error("{0:?} is not a field of this object")]
    NotAField(TopicAlias),
}
