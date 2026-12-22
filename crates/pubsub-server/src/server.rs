//! Shared broker state and the accept loop.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, PoisonError, RwLock};

use pubsub_proto::{ClientId, Limits, Role, ServerMessage};
use pubsub_relevancy::Relevancy;
use rustls::pki_types::CertificateDer;
use tokio::sync::{Mutex, mpsc};
use tracing::{Instrument, info, info_span};

use crate::metrics::Metrics;
use crate::peer::Peer;
use crate::registry::Registry;
use crate::relevancy::{PosCmd, RelCmd};
use crate::shard::Shards;
use crate::{Config, Error, connection};

const SHARD_INBOX: usize = 64 * 1024;
const POSITION_INBOX: usize = 64 * 1024;

/// State shared by every connection task.
#[derive(Debug)]
pub(crate) struct State {
    pub(crate) config: Config,
    pub(crate) limits: Limits,
    /// Async mutex: registry changes and the shard commands they cause are sent under it, so
    /// shards see creates, deletes and subscriptions in a consistent order.
    pub(crate) registry: Mutex<Registry>,
    peers: RwLock<HashMap<ClientId, Arc<Peer>>>,
    pub(crate) shards: Shards,
    pub(crate) relevancy: mpsc::UnboundedSender<RelCmd>,
    pub(crate) positions: mpsc::Sender<PosCmd>,
    pub(crate) metrics: Arc<Metrics>,
    last_client: AtomicU32,
}

impl State {
    pub(crate) fn peer(&self, id: ClientId) -> Option<Arc<Peer>> {
        self.peers
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&id)
            .cloned()
    }

    /// Registers a peer and sends presence: the new peer to every dedicated server, and (if the
    /// new peer is a dedicated server) a snapshot of everyone already connected. Done under the
    /// write lock so no join or leave slips between the snapshot and the live events.
    pub(crate) fn add_peer(&self, peer: Arc<Peer>) {
        let mut peers = self.peers.write().unwrap_or_else(PoisonError::into_inner);
        let joined = ServerMessage::ClientConnected {
            client: peer.id,
            role: peer.role,
        };
        for other in peers.values() {
            if other.role == Role::DedicatedServer {
                other.outbox.push_control(joined.clone());
            }
            if peer.role == Role::DedicatedServer {
                peer.outbox.push_control(ServerMessage::ClientConnected {
                    client: other.id,
                    role: other.role,
                });
            }
        }
        peers.insert(peer.id, peer);
    }

    pub(crate) fn remove_peer(&self, id: ClientId) {
        let mut peers = self.peers.write().unwrap_or_else(PoisonError::into_inner);
        if peers.remove(&id).is_none() {
            return;
        }
        let left = ServerMessage::ClientDisconnected { client: id };
        for other in peers.values().filter(|p| p.role == Role::DedicatedServer) {
            other.outbox.push_control(left.clone());
        }
    }

    /// Next client id, never 0.
    // shortcut: ids wrap after 2^32 connections and could collide with a still-connected
    // client after that; track live ids if a broker ever lives that long.
    pub(crate) fn next_client(&self) -> ClientId {
        loop {
            let id = self
                .last_client
                .fetch_add(1, Ordering::Relaxed)
                .wrapping_add(1);
            if id != 0 {
                return ClientId(id);
            }
        }
    }

    /// Token check. Dedicated servers must present a configured token; players are open for now.
    pub(crate) fn authorize(&self, role: Role, token: &[u8]) -> bool {
        match role {
            Role::Player => true,
            Role::DedicatedServer => self
                .config
                .server_tokens
                .iter()
                .fold(false, |ok, t| ok | ct_eq(t.as_bytes(), token)),
        }
    }
}

/// Constant-time comparison (for equal lengths; the length itself is not secret).
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// A bound, running broker.
#[derive(Debug)]
pub struct Server {
    /// One per socket (see [`Config::sockets`]); all share the listen port.
    endpoints: Arc<[quinn::Endpoint]>,
    state: Arc<State>,
    certificate: CertificateDer<'static>,
    /// Runs quinn's socket I/O (endpoint and connection drivers) on a few threads, apart from
    /// the shards and connection tasks. Many threads sending on one UDP socket contend in the
    /// kernel: on macOS, 16 threads cost 10x the CPU of 2 for the same traffic, and latency
    /// rose from ~7 ms to ~70 ms.
    io: Option<tokio::runtime::Runtime>,
    /// Browsers (WebTransport over HTTP/3), on their own port.
    #[cfg(feature = "webtransport")]
    webtransport: Option<quinn::Endpoint>,
    #[cfg(feature = "gns")]
    gns: Option<crate::gns::Listener>,
}

impl Drop for Server {
    fn drop(&mut self) {
        // Dropping a runtime blocks, which panics inside async code; let it wind down instead.
        if let Some(io) = self.io.take() {
            io.shutdown_background();
        }
    }
}

impl Server {
    /// Binds the UDP socket and starts the shard and relevancy tasks. Must be called inside a
    /// tokio runtime.
    ///
    /// # Errors
    /// If the certificate cannot be loaded, the relevancy config is invalid, or the socket
    /// cannot be bound.
    #[allow(clippy::too_many_lines)] // one step after another
    pub fn bind(config: Config) -> Result<Self, Error> {
        let configs = crate::tls::server_config(&config)?;
        let certificate = configs.leaf;
        let engine = Relevancy::new(pubsub_relevancy::Config {
            cell_size: config.relevancy.cell_size,
            hysteresis: config.relevancy.hysteresis,
        })?;
        let io = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(config.io_threads.max(1))
            .thread_name("pubsub-io")
            .enable_all()
            .build()?;
        let endpoints = {
            // quinn spawns its drivers on the runtime current at creation.
            let _io = io.enter();
            pubsub_net::server_endpoints(
                config.listen,
                config.socket_buffer_bytes,
                configs.quic,
                config.socket_count(),
                config.batch_send,
            )?
            .into()
        };
        #[cfg(feature = "webtransport")]
        let webtransport = match (&config.webtransport, configs.webtransport) {
            (Some(wt), Some(server)) => {
                let _io = io.enter();
                Some(pubsub_net::endpoint(
                    wt.listen,
                    config.socket_buffer_bytes,
                    Some(server),
                    config.batch_send,
                )?)
            }
            _ => None,
        };
        #[cfg(not(feature = "webtransport"))]
        if config.webtransport.is_some() {
            io.shutdown_background();
            return Err(Error::WebTransport(
                "built without the webtransport feature".into(),
            ));
        }
        let (rel_tx, rel_rx) = mpsc::unbounded_channel();
        let (pos_tx, pos_rx) = mpsc::channel(POSITION_INBOX);
        let tick = config.tick();
        let metrics = Arc::new(Metrics::default());
        if config.metrics_interval_secs > 0 {
            let every = std::time::Duration::from_secs(config.metrics_interval_secs);
            tokio::spawn(crate::metrics::log(metrics.clone(), every));
        }
        if let Some(path) = config.resource_log.clone() {
            let every = std::time::Duration::from_millis(config.resource_log_ms.max(10));
            tokio::spawn(crate::metrics::resource_log(metrics.clone(), path, every));
        }
        let state = Arc::new(State {
            limits: config.limits(),
            shards: Shards::spawn(
                config.shard_count(),
                SHARD_INBOX,
                config.xor_delta_keyframe,
                &metrics,
            ),
            metrics,
            config,
            registry: Mutex::new(Registry::new()),
            peers: RwLock::default(),
            relevancy: rel_tx,
            positions: pos_tx,
            last_client: AtomicU32::new(0),
        });
        #[cfg(feature = "gns")]
        let gns = match state.config.gns.as_ref() {
            None => None,
            Some(g) => match crate::gns::Listener::start(state.clone(), g) {
                Ok(l) => Some(l),
                Err(e) => {
                    // Dropping a runtime blocks, which panics inside async code.
                    io.shutdown_background();
                    return Err(e);
                }
            },
        };
        #[cfg(not(feature = "gns"))]
        if state.config.gns.is_some() {
            return Err(Error::Gns("built without the gns feature".into()));
        }
        tokio::spawn(crate::relevancy::run(
            state.clone(),
            engine,
            tick,
            rel_rx,
            pos_rx,
        ));
        Ok(Self {
            endpoints,
            state,
            certificate,
            io: Some(io),
            #[cfg(feature = "webtransport")]
            webtransport,
            #[cfg(feature = "gns")]
            gns,
        })
    }

    /// The bound address (useful with port 0).
    ///
    /// # Errors
    /// If the socket address cannot be read.
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.endpoints[0].local_addr()
    }

    /// The leaf certificate, for clients to pin (dev certificates).
    #[must_use]
    pub fn certificate(&self) -> &CertificateDer<'static> {
        &self.certificate
    }

    /// The WebTransport listen address, if configured.
    #[cfg(feature = "webtransport")]
    #[must_use]
    pub fn webtransport_local_addr(&self) -> Option<SocketAddr> {
        self.webtransport.as_ref()?.local_addr().ok()
    }

    /// SHA-256 of the certificate: what a browser passes in `serverCertificateHashes` to
    /// accept a self-signed one (valid 14 days at most, as dev certificates with WebTransport
    /// are).
    #[cfg(feature = "webtransport")]
    #[must_use]
    pub fn certificate_sha256(&self) -> [u8; 32] {
        crate::tls::sha256(&self.certificate)
    }

    /// The `GameNetworkingSockets` listen address, if configured.
    #[cfg(feature = "gns")]
    #[must_use]
    pub fn gns_local_addr(&self) -> Option<SocketAddr> {
        self.gns.as_ref().map(crate::gns::Listener::local_addr)
    }

    /// Closes every connection and stops accepting (see [`quinn::Endpoint::close`]).
    pub fn close(&self, code: quinn::VarInt, reason: &[u8]) {
        for endpoint in self.endpoints.iter() {
            endpoint.close(code, reason);
        }
        #[cfg(feature = "webtransport")]
        if let Some(e) = &self.webtransport {
            e.close(code, reason);
        }
        #[cfg(feature = "gns")]
        if let Some(gns) = &self.gns {
            gns.stop();
        }
    }

    /// Waits until every connection is closed and its peer told (see
    /// [`quinn::Endpoint::wait_idle`]).
    pub async fn wait_idle(&self) {
        for endpoint in self.endpoints.iter() {
            endpoint.wait_idle().await;
        }
        #[cfg(feature = "webtransport")]
        if let Some(e) = &self.webtransport {
            e.wait_idle().await;
        }
    }

    /// Accepts connections until [`Server::close`]. Keep the `Server` alive until
    /// [`Server::wait_idle`]: dropping it stops the I/O runtime.
    pub async fn run(&self) {
        info!(addr = ?self.local_addr().ok(), sockets = self.endpoints.len(), "listening");
        let mut loops = tokio::task::JoinSet::new();
        for i in 0..self.endpoints.len() {
            loops.spawn(accept(self.endpoints.clone(), i, self.state.clone()));
        }
        #[cfg(feature = "webtransport")]
        if let Some(wt) = self.webtransport.clone() {
            // Browsers pin a self-signed certificate by this hash (serverCertificateHashes).
            let sha256 = self
                .certificate_sha256()
                .iter()
                .fold(String::new(), |mut s, b| {
                    use std::fmt::Write as _;
                    let _ = write!(s, "{b:02x}");
                    s
                });
            info!(addr = ?wt.local_addr().ok(), %sha256, "listening for WebTransport");
            loops.spawn(accept_webtransport(
                wt,
                self.endpoints.clone(),
                self.state.clone(),
            ));
        }
        while loops.join_next().await.is_some() {}
    }
}

async fn accept(endpoints: Arc<[quinn::Endpoint]>, index: usize, state: Arc<State>) {
    while let Some(incoming) = endpoints[index].accept().await {
        let open: usize = endpoints
            .iter()
            .map(quinn::Endpoint::open_connections)
            .sum();
        if open >= state.config.max_connections {
            incoming.refuse();
            continue;
        }
        let span = info_span!("conn", remote = %incoming.remote_address());
        tokio::spawn(connection::handle(state.clone(), incoming).instrument(span));
    }
}

/// Browsers: same connection cap, counted over every endpoint.
#[cfg(feature = "webtransport")]
async fn accept_webtransport(wt: quinn::Endpoint, quic: Arc<[quinn::Endpoint]>, state: Arc<State>) {
    while let Some(incoming) = wt.accept().await {
        let open: usize = wt.open_connections()
            + quic
                .iter()
                .map(quinn::Endpoint::open_connections)
                .sum::<usize>();
        if open >= state.config.max_connections {
            incoming.refuse();
            continue;
        }
        let span = info_span!("wt", remote = %incoming.remote_address());
        tokio::spawn(connection::handle_webtransport(state.clone(), incoming).instrument(span));
    }
}

#[cfg(test)]
mod tests {
    use super::ct_eq;

    #[test]
    fn constant_time_eq() {
        assert!(ct_eq(b"secret", b"secret"));
        assert!(!ct_eq(b"secret", b"secreT"));
        assert!(!ct_eq(b"secret", b"secret!"));
        assert!(ct_eq(b"", b""));
    }
}

/// Socket sharding (Linux only): connections spread over every socket and stay on theirs when
/// the client's port changes, as after a NAT rebind.
#[cfg(all(test, target_os = "linux"))]
mod sharding {
    use std::sync::Arc;
    use std::time::Duration;

    use quinn::crypto::rustls::QuicClientConfig;

    use super::{Config, Server};

    fn client_config(server: &Server) -> quinn::ClientConfig {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(server.certificate().clone()).unwrap();
        let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
        tls.alpn_protocols = vec![pubsub_proto::ALPN.to_vec()];
        let mut config =
            quinn::ClientConfig::new(Arc::new(QuicClientConfig::try_from(tls).unwrap()));
        let mut transport = quinn::TransportConfig::default();
        transport.keep_alive_interval(Some(Duration::from_millis(50)));
        config.transport_config(Arc::new(transport));
        config
    }

    fn per_socket(server: &Server) -> Vec<usize> {
        server
            .endpoints
            .iter()
            .map(quinn::Endpoint::open_connections)
            .collect()
    }

    #[tokio::test]
    async fn connections_spread_and_survive_rebind() {
        let mut config = Config {
            listen: "127.0.0.1:0".parse().unwrap(),
            sockets: Some(4),
            ..Config::default()
        };
        config.tls.dev = true;
        let server = Arc::new(Server::bind(config).unwrap());
        let addr = server.local_addr().unwrap();
        tokio::spawn({
            let server = server.clone();
            async move { server.run().await }
        });

        let mut clients = Vec::new();
        for _ in 0..32 {
            let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
            endpoint.set_default_client_config(client_config(&server));
            let conn = endpoint.connect(addr, "localhost").unwrap().await.unwrap();
            clients.push((endpoint, conn));
        }
        let before = per_socket(&server);
        assert_eq!(before.iter().sum::<usize>(), 32);
        assert!(before.iter().all(|&n| n > 0), "uneven spread: {before:?}");

        // With a plain 4-tuple hash, ~3 in 4 rebound clients would land on a socket that does
        // not know them: their packets are dropped (the wrong endpoint's stateless reset has a
        // token the client ignores), so the server stops answering until the idle timeout.
        for (endpoint, _) in &clients {
            endpoint
                .rebind(std::net::UdpSocket::bind("127.0.0.1:0").unwrap())
                .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        let acks: Vec<u64> = clients
            .iter()
            .map(|(_, c)| c.stats().frame_rx.acks)
            .collect();
        tokio::time::sleep(Duration::from_millis(500)).await;
        for ((_, conn), before) in clients.iter().zip(acks) {
            assert!(conn.close_reason().is_none(), "{:?}", conn.close_reason());
            assert!(
                conn.stats().frame_rx.acks > before,
                "server stopped answering"
            );
        }
        assert_eq!(per_socket(&server), before);
        server.close(0u8.into(), b"done");
    }
}
