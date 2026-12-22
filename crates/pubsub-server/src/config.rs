//! Broker configuration, loaded from TOML. Every field has a default, so an empty file works.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use serde::Deserialize;

/// Broker configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    /// UDP address to listen on.
    pub listen: SocketAddr,
    /// TLS settings.
    pub tls: TlsConfig,
    /// Tokens accepted from dedicated servers. Players are accepted with any token for now.
    pub server_tokens: Vec<String>,
    /// Number of topic shards. Defaults to the number of available cores.
    pub shards: Option<usize>,
    /// Max reliable message payload, in bytes.
    pub max_payload_len: usize,
    /// Max handshake token, in bytes.
    pub max_token_len: usize,
    /// Reliable bytes queued for one player before it is disconnected as a slow consumer.
    pub max_outbox_bytes: usize,
    /// Same for a dedicated server, which often aggregates every player's traffic (e.g.
    /// `input/#`): its bursts are far larger.
    pub server_max_outbox_bytes: usize,
    /// Max concurrent connections. Extra connection attempts are refused.
    pub max_connections: usize,
    /// Max reliable topic streams a player may have open at once (one per topic it publishes
    /// reliably). quinn keeps a slot for every stream the peer may open, used or not (about
    /// 64 B each), so this is also a memory cost per player connection.
    pub max_uni_streams: u32,
    /// Max reliable topic streams a dedicated server may have open at once. Servers publish to
    /// one stream per reliable topic, often one per player (e.g. per-player state).
    pub server_max_uni_streams: u32,
    /// Idle timeout, in milliseconds. Clients send keepalives well within it.
    pub idle_timeout_ms: u64,
    /// Microseconds a client's send task waits after a wakeup before draining, so messages
    /// fanned out by several shards share packets. 0 = yield once.
    pub send_linger_us: u64,
    /// Worker threads (shards, parsing, relevancy). Defaults to `min(cores, 4)`: on a 16-core
    /// Mac, 4 gave the best tail latency for 1k players and more threads only added wakeup
    /// overhead. Measure on your hardware.
    pub worker_threads: Option<usize>,
    /// Threads running QUIC socket I/O, separate from the worker threads (shards, parsing).
    /// Keep it small: threads sharing one UDP socket contend in the kernel.
    pub io_threads: usize,
    /// UDP sockets sharing the listen port, each with its own QUIC endpoint, so socket I/O
    /// spreads over the I/O threads. Defaults to `io_threads` on Linux; elsewhere always 1.
    pub sockets: Option<usize>,
    /// UDP socket send/receive buffer size requested from the OS (it may cap it).
    pub socket_buffer_bytes: usize,
    /// Queue outgoing QUIC packets and send up to 64 per system call, to any mix of clients
    /// (`sendmmsg`), instead of one call per client. Linux only; elsewhere it has no effect.
    pub batch_send: bool,
    /// Seconds between metrics log lines; 0 disables them.
    pub metrics_interval_secs: u64,
    /// Relevancy settings.
    pub relevancy: RelevancyConfig,
    /// File receiving a JSON line of resource use (CPU per thread, memory) and counters every
    /// `resource_log_ms`, for benchmarks.
    pub resource_log: Option<PathBuf>,
    /// Milliseconds between resource log lines.
    pub resource_log_ms: u64,
    /// Also accept clients over Valve `GameNetworkingSockets` (needs the `gns` cargo feature).
    pub gns: Option<GnsConfig>,
    /// Also accept browsers over WebTransport (needs the `webtransport` cargo feature).
    pub webtransport: Option<WebTransportConfig>,
    /// What a loss on one reliable stream may stall, toward every client (an experiment
    /// factor). `topic`: one QUIC stream per topic (objects: per object) and
    /// `gns.topic_lanes` GNS lanes. `connection`: one shared QUIC stream and one GNS lane.
    pub isolation: Isolation,
    /// Schema-free delta on unreliable topics (experiment condition PΔ): XOR against the
    /// previous payload, run-length coded, with a keyframe every this many messages. Off when
    /// unset. Every client must enable `xor_delta` to match.
    pub xor_delta_keyframe: Option<u32>,
}

/// Head-of-line blocking scope of reliable data. See [`Config::isolation`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Isolation {
    /// One stream per topic (and per object); GNS: `gns.topic_lanes` lanes.
    #[default]
    Topic,
    /// Every reliable topic on one stream; GNS: one lane.
    Connection,
}

/// A `GameNetworkingSockets` listener, served alongside QUIC by the same broker.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GnsConfig {
    /// UDP address to listen on (a different port from QUIC's; GNS refuses port 0).
    pub listen: SocketAddr,
    /// Must be `true`: without Steam, GNS connections are encrypted but unauthenticated, so
    /// anyone on the path can impersonate the broker. For benchmarks and trusted networks.
    #[serde(default)]
    pub insecure: bool,
    /// Unset (default): the polling thread waits in GNS's event-driven manual poll mode. Set:
    /// it sleeps this many microseconds between polls instead (0 = busy polling), which
    /// trades receive latency against idle CPU.
    #[serde(default)]
    pub poll_us: Option<u64>,
    /// Lanes reliable topics spread over (topic `alias % topic_lanes`), 1 to 253. Each lane
    /// is ordered: topics sharing one stall together. Ignored (1) with
    /// `isolation = "connection"`.
    #[serde(default = "default_topic_lanes")]
    pub topic_lanes: u16,
}

fn default_topic_lanes() -> u16 {
    8
}

/// WebTransport listener (browsers): HTTP/3 sessions carrying the same protocol as raw QUIC.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WebTransportConfig {
    /// UDP address to listen on, a different port from raw QUIC's: the two endpoints need
    /// different stream limits (HTTP/3 adds a request stream and control streams).
    pub listen: SocketAddr,
}

/// TLS certificate source.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TlsConfig {
    /// PEM certificate chain.
    pub cert: Option<PathBuf>,
    /// PEM private key.
    pub key: Option<PathBuf>,
    /// Generate a self-signed certificate for `localhost` instead (development only). With
    /// WebTransport it is valid for 13 days, the most browsers accept for a certificate
    /// pinned by hash (`serverCertificateHashes`).
    pub dev: bool,
    /// Where to write the dev certificate (DER) so clients can pin it.
    pub dev_cert_out: Option<PathBuf>,
}

/// Relevancy settings.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RelevancyConfig {
    /// Grid cell edge length.
    pub cell_size: f32,
    /// Hysteresis factor (`>= 1`).
    pub hysteresis: f32,
    /// Relevancy evaluations per second.
    pub tick_hz: u32,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen: SocketAddr::from(([0, 0, 0, 0], 4433)),
            tls: TlsConfig::default(),
            server_tokens: Vec::new(),
            shards: None,
            max_payload_len: 1 << 20,
            max_token_len: 1 << 10,
            max_outbox_bytes: 1 << 20,
            server_max_outbox_bytes: 16 << 20,
            max_connections: 15_000,
            max_uni_streams: 64,
            server_max_uni_streams: 1 << 16,
            idle_timeout_ms: 10_000,
            socket_buffer_bytes: 8 << 20,
            send_linger_us: 1000,
            io_threads: 2,
            sockets: None,
            batch_send: false,
            worker_threads: None,
            metrics_interval_secs: 10,
            relevancy: RelevancyConfig::default(),
            resource_log: None,
            resource_log_ms: 1000,
            gns: None,
            webtransport: None,
            isolation: Isolation::Topic,
            xor_delta_keyframe: None,
        }
    }
}

impl Default for RelevancyConfig {
    fn default() -> Self {
        let d = pubsub_relevancy::Config::default();
        Self {
            cell_size: d.cell_size,
            hysteresis: d.hysteresis,
            tick_hz: 10,
        }
    }
}

impl Config {
    /// Parses a TOML document.
    ///
    /// # Errors
    /// If the document is not valid TOML or has unknown or ill-typed fields.
    pub fn from_toml(s: &str) -> Result<Self, toml::de::Error> {
        toml::from_str(s)
    }

    pub(crate) fn shard_count(&self) -> usize {
        self.shards
            .or_else(|| std::thread::available_parallelism().ok().map(Into::into))
            .unwrap_or(1)
            .max(1)
    }

    pub(crate) fn socket_count(&self) -> usize {
        self.sockets
            .unwrap_or(if cfg!(target_os = "linux") {
                self.io_threads
            } else {
                1
            })
            .max(1)
    }

    /// Worker threads for the main runtime.
    #[must_use]
    pub fn worker_count(&self) -> usize {
        self.worker_threads
            .or_else(|| {
                std::thread::available_parallelism()
                    .ok()
                    .map(|n| n.get().min(4))
            })
            .unwrap_or(1)
            .max(1)
    }

    pub(crate) fn limits(&self) -> pubsub_proto::Limits {
        pubsub_proto::Limits {
            max_payload_len: self.max_payload_len,
            max_token_len: self.max_token_len,
        }
    }

    pub(crate) fn tick(&self) -> Duration {
        Duration::from_secs(1) / self.relevancy.tick_hz.max(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_file_gives_defaults() {
        let c = Config::from_toml("").unwrap();
        assert_eq!(c.max_payload_len, 1 << 20);
        assert_eq!(c.relevancy.tick_hz, 10);
        assert!(c.shard_count() >= 1);
    }

    #[test]
    fn parses_fields_and_rejects_unknown_ones() {
        let c = Config::from_toml(
            r#"
            listen = "127.0.0.1:5000"
            server_tokens = ["secret"]
            shards = 3
            [tls]
            dev = true
            [relevancy]
            cell_size = 32.0
            "#,
        )
        .unwrap();
        assert_eq!(c.listen.port(), 5000);
        assert_eq!(c.shard_count(), 3);
        assert!(c.tls.dev);
        assert!((c.relevancy.cell_size - 32.0).abs() < f32::EPSILON);
        assert!(Config::from_toml("nope = 1").is_err());
    }
}
