//! Gaming PubSub broker over QUIC, and optionally Valve `GameNetworkingSockets` (feature
//! `gns`).
//!
//! Data path: per-connection tasks parse with `pubsub-proto` and route each message to the
//! topic shard owning it (`alias % shards`). Shards fan out ref-counted payloads to per-client
//! outboxes; one send task per client drains its outbox in a single pass (packed datagrams,
//! one batched write per reliable topic stream). A relevancy task turns positions into
//! subscriptions.

mod config;
mod connection;
#[cfg(feature = "gns")]
mod gns;
mod metrics;
mod peer;
mod registry;
mod relevancy;
mod server;
mod shard;
mod tls;

pub use config::{Config, GnsConfig, Isolation, RelevancyConfig, TlsConfig, WebTransportConfig};
pub use server::Server;

/// Startup errors.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Socket or file I/O.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// TLS configuration.
    #[error(transparent)]
    Tls(#[from] rustls::Error),
    /// Certificate loading or generation, or transport settings.
    #[error("certificate: {0}")]
    Cert(String),
    /// Relevancy settings.
    #[error(transparent)]
    Relevancy(#[from] pubsub_relevancy::InvalidConfig),
    /// `GameNetworkingSockets` listener.
    #[error("gns: {0}")]
    Gns(String),
    /// WebTransport listener.
    #[error("webtransport: {0}")]
    WebTransport(String),
}
