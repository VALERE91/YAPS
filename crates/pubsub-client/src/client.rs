//! Async client: connection setup, background reader tasks, publish and requests.

use std::collections::HashMap;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use pubsub_net::{Data, Outbox};
use pubsub_proto::{
    ClientId, ClientMessage, ClientSession, Entity, ErrorCode, Event, FrameReader, Message,
    ObjectType, ObjectTypeId, Placement, Position, PositionUpdate, Reliability, Request, RequestId,
    Role, ServerMessage, TopicAlias, TopicInfo, TopicName, TopicStreamReader, WorldPlacement,
    XorDecoder, put_batch_entry, read_batch, read_datagram, varint,
};
use quinn::crypto::rustls::QuicClientConfig;
use rustls_platform_verifier::BuilderVerifierExt;
use tokio::io::AsyncReadExt;
use tokio::sync::{mpsc, oneshot};
use tracing::debug;

use crate::{ClientConfig, Error, PublishError};

const READ_CHUNK: usize = 16 * 1024;

/// Successful answer to a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    /// The request succeeded.
    Ok,
    /// `CreateTopic` succeeded with this alias.
    TopicCreated(TopicAlias),
    /// `RegisterObjectType` succeeded with this id.
    ObjectTypeRegistered(ObjectTypeId),
    /// `CreateObject` succeeded.
    ObjectCreated {
        /// Root topic: publish updates here with [`Client::publish_object`].
        object: TopicAlias,
        /// Field topics, in the type's order.
        fields: Vec<TopicAlias>,
    },
}

/// Something the application must handle.
#[derive(Debug, Clone, PartialEq)]
pub enum ClientEvent {
    /// A topic message.
    Message(Message),
    /// An object update: fields published together, delivered together. Players get the
    /// fields of the levels of detail their distance allows.
    Object {
        /// Root topic.
        object: TopicAlias,
        /// Who published it (dedicated servers only).
        publisher: Option<ClientId>,
        /// `(field topic, payload)`, in the publisher's order.
        fields: Vec<(TopicAlias, Bytes)>,
    },
    /// We are now subscribed to a topic.
    TopicDiscovered {
        /// Alias carried by its messages.
        topic: TopicAlias,
        /// Topic name.
        name: TopicName,
        /// Datagram or stream.
        reliability: Reliability,
        /// An object root (its messages arrive as [`ClientEvent::Object`]).
        object: bool,
    },
    /// We are no longer subscribed to a topic.
    TopicLost {
        /// Alias.
        topic: TopicAlias,
    },
    /// A client connected (dedicated servers only). Right after connecting, a dedicated server
    /// gets one per client already connected.
    ClientConnected {
        /// The client.
        client: ClientId,
        /// Its role.
        role: Role,
    },
    /// A client disconnected (dedicated servers only).
    ClientDisconnected {
        /// The client.
        client: ClientId,
    },
    /// Reply to a request sent with [`Client::send_request`].
    Reply {
        /// The request.
        request: RequestId,
        /// Its outcome.
        result: Result<Reply, (ErrorCode, String)>,
    },
    /// An error not tied to a request.
    Error {
        /// Error code.
        code: ErrorCode,
        /// Detail from the broker.
        reason: String,
    },
    /// The connection ended. No event follows.
    Disconnected {
        /// The broker's close code, if it closed the connection on purpose.
        code: Option<ErrorCode>,
        /// Human-readable cause.
        reason: String,
    },
}

pub(crate) type Pending = HashMap<RequestId, oneshot::Sender<Result<Reply, Error>>>;

/// The connection to the broker.
#[derive(Debug)]
pub(crate) enum Link {
    Quic {
        conn: quinn::Connection,
        // Kept so the endpoint outlives the connection.
        _endpoint: quinn::Endpoint,
    },
    #[cfg(feature = "gns")]
    Gns(crate::gns::GnsLink),
}

impl Link {
    fn max_datagram_size(&self) -> Option<usize> {
        match self {
            Self::Quic { conn, .. } => conn.max_datagram_size(),
            #[cfg(feature = "gns")]
            Self::Gns(_) => Some(pubsub_net::gns::DATAGRAM_SIZE),
        }
    }

    pub(crate) fn close(&self, code: ErrorCode, reason: &str) {
        match self {
            Self::Quic { conn, .. } => conn.close(code.0.into(), reason.as_bytes()),
            #[cfg(feature = "gns")]
            Self::Gns(l) => l.close(code, reason),
        }
    }
}

#[derive(Debug)]
pub(crate) struct Shared {
    pub(crate) link: Link,
    pub(crate) outbox: Outbox<ClientMessage>,
    pub(crate) session: Mutex<ClientSession>,
    pub(crate) pending: Mutex<Pending>,
    pub(crate) max_payload_len: usize,
    /// Messages that arrived before their topic's discovery (control and data travel on
    /// separate streams), released right after it.
    pub(crate) early: Mutex<HashMap<TopicAlias, Vec<(Instant, Message)>>>,
    /// Per-topic decoders of the broker's XOR delta, when [`ClientConfig::xor_delta`] is on.
    pub(crate) xor: Option<Mutex<HashMap<TopicAlias, XorDecoder>>>,
}

/// How long a message for an undiscovered topic is held; older ones are stale (e.g. sent
/// just before the topic was lost).
const EARLY_TTL: Duration = Duration::from_secs(1);
/// Held messages per topic, and topics with held messages.
const EARLY_MAX: usize = 256;

pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    // Critical sections never leave the data half-updated.
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Async client. Dropping it closes the connection.
#[derive(Debug)]
pub struct Client {
    shared: Arc<Shared>,
    events: mpsc::Receiver<ClientEvent>,
    id: ClientId,
}

impl Client {
    /// Connects and completes the handshake.
    ///
    /// # Errors
    /// TLS or socket setup failures, connection failures, or [`Error::Rejected`] if the broker
    /// refuses the handshake (bad token, version mismatch).
    pub async fn connect(config: ClientConfig) -> Result<Self, Error> {
        match config.transport {
            crate::Transport::Quic => {}
            #[cfg(feature = "gns")]
            crate::Transport::Gns => return crate::gns::connect(config).await,
            #[cfg(not(feature = "gns"))]
            crate::Transport::Gns => {
                return Err(Error::Config("built without the gns feature".into()));
            }
        }
        let bind: SocketAddr = if config.server.is_ipv4() {
            (Ipv4Addr::UNSPECIFIED, 0).into()
        } else {
            (Ipv6Addr::UNSPECIFIED, 0).into()
        };
        let endpoint = crate::endpoint(bind, config.socket_buffer_bytes)?;
        Self::connect_on(&endpoint, config).await
    }

    /// Like [`connect`](Self::connect), on an existing endpoint: many clients can share one
    /// UDP socket (load generators, bots, servers holding several connections).
    ///
    /// # Errors
    /// See [`connect`](Self::connect).
    pub async fn connect_on(
        endpoint: &quinn::Endpoint,
        config: ClientConfig,
    ) -> Result<Self, Error> {
        if config.transport != crate::Transport::Quic {
            return Err(Error::Config("connect_on is QUIC only; use connect".into()));
        }
        let endpoint = endpoint.clone();
        let conn = endpoint
            .connect_with(quic_config(&config)?, config.server, &config.server_name)?
            .await?;
        let (mut send, mut recv) = conn.open_bi().await?;

        let mut session = ClientSession::new(config.role);
        let mut buf = BytesMut::new();
        session.hello(config.token.clone()).encode(&mut buf);
        send.write_all(&buf).await.map_err(|_| closed(&conn))?;

        let mut frames = FrameReader::new(4096);
        let id = loop {
            if let Some(body) = frames.next_frame().map_err(|_| protocol_error(&conn))? {
                let msg = ServerMessage::decode(body).map_err(|_| protocol_error(&conn))?;
                match session.handle(msg)? {
                    Event::Connected { client } => break client,
                    Event::Error { code, reason, .. } => {
                        return Err(Error::Rejected { code, reason });
                    }
                    _ => return Err(protocol_error(&conn)),
                }
            }
            frames.buffer_mut().reserve(READ_CHUNK);
            match recv.read_buf(frames.buffer_mut()).await {
                Ok(n) if n > 0 => {}
                _ => return Err(closed(&conn)),
            }
        };

        let link = Link::Quic {
            conn: conn.clone(),
            _endpoint: endpoint,
        };
        let (shared, tx, client) = Self::new(link, session, &config, id);
        let s = shared.clone();
        let linger = config.send_linger;
        let c = conn.clone();
        tokio::spawn(async move {
            pubsub_net::send_loop(c, &s.outbox, send, linger, false).await;
        });
        tokio::spawn(control_reader(
            shared.clone(),
            conn.clone(),
            recv,
            frames,
            tx.clone(),
        ));
        tokio::spawn(datagram_reader(shared.clone(), conn.clone(), tx.clone()));
        tokio::spawn(stream_acceptor(shared.clone(), conn.clone(), tx.clone()));
        tokio::spawn(watch_close(shared, conn, tx));
        Ok(client)
    }

    /// The client state once the handshake is done, and the sender for its events.
    pub(crate) fn new(
        link: Link,
        session: ClientSession,
        config: &ClientConfig,
        id: ClientId,
    ) -> (Arc<Shared>, mpsc::Sender<ClientEvent>, Self) {
        let shared = Arc::new(Shared {
            link,
            outbox: Outbox::new(config.max_outbox_bytes),
            session: Mutex::new(session),
            pending: Mutex::new(HashMap::new()),
            max_payload_len: config.max_payload_len,
            early: Mutex::new(HashMap::new()),
            xor: config.xor_delta.then(|| Mutex::new(HashMap::new())),
        });
        let (tx, events) = mpsc::channel(config.event_capacity.max(1));
        let client = Self {
            shared: shared.clone(),
            events,
            id,
        };
        (shared, tx, client)
    }

    /// Our broker-assigned id.
    #[must_use]
    pub fn id(&self) -> ClientId {
        self.id
    }

    /// What we know about a topic (created by us or discovered).
    #[must_use]
    pub fn topic(&self, topic: TopicAlias) -> Option<TopicInfo> {
        lock(&self.shared.session).topic(topic).cloned()
    }

    /// Queues a message on a known topic; never blocks.
    ///
    /// # Errors
    /// See [`PublishError`]. Nothing is queued on error.
    pub fn publish(
        &self,
        topic: TopicAlias,
        payload: impl Into<Bytes>,
    ) -> Result<(), PublishError> {
        let payload = payload.into();
        let reliability = lock(&self.shared.session)
            .topic(topic)
            .ok_or(PublishError::UnknownTopic(topic))?
            .reliability;
        let len = payload.len();
        let max = match reliability {
            Reliability::Unreliable => {
                let max = self
                    .shared
                    .link
                    .max_datagram_size()
                    .ok_or(PublishError::DatagramsUnsupported)?;
                let overhead = varint::len(topic.0.into()) + varint::len(len as u64);
                max.saturating_sub(overhead)
            }
            Reliability::Reliable => self.shared.max_payload_len,
        };
        if len > max {
            return Err(PublishError::PayloadTooLarge { len, max });
        }
        let data = Data {
            topic,
            publisher: None,
            key: 0,
            payload,
        };
        self.shared
            .outbox
            .push_data(reliability, data)
            .map_err(|_| PublishError::OutboxFull)
    }

    /// Sends a request without waiting; the reply arrives as [`ClientEvent::Reply`].
    ///
    /// # Errors
    /// [`Error::Session`] if our role may not make it.
    pub fn send_request(&self, request: Request) -> Result<RequestId, Error> {
        let (id, msg) = lock(&self.shared.session).request(request)?;
        self.shared.outbox.push_control(msg);
        Ok(id)
    }

    /// Sends a request and waits for its reply.
    ///
    /// # Errors
    /// [`Error::Request`] if the broker refuses it, [`Error::Session`] if refused locally,
    /// [`Error::Closed`] if the connection ends first.
    pub async fn call(&self, request: Request) -> Result<Reply, Error> {
        let (tx, rx) = oneshot::channel();
        // Register before sending so a fast reply cannot be missed.
        let (id, msg) = {
            let mut session = lock(&self.shared.session);
            let (id, msg) = session.request(request)?;
            lock(&self.shared.pending).insert(id, tx);
            (id, msg)
        };
        self.shared.outbox.push_control(msg);
        let reply = rx.await.unwrap_or(Err(Error::Closed));
        lock(&self.shared.pending).remove(&id);
        reply
    }

    /// Creates a topic (or gets the existing one) and returns its alias.
    ///
    /// # Errors
    /// See [`Client::call`].
    pub async fn create_topic(
        &self,
        name: TopicName,
        reliability: Reliability,
        placement: impl Into<Placement>,
    ) -> Result<TopicAlias, Error> {
        let request = Request::CreateTopic {
            name,
            reliability,
            placement: placement.into(),
        };
        match self.call(request).await? {
            Reply::TopicCreated(topic) => Ok(topic),
            _ => Err(Error::Closed),
        }
    }

    /// Registers an object type (or gets the identical one) and returns its id.
    ///
    /// # Errors
    /// See [`Client::call`]; `TOPIC_MISMATCH` if a different type has the same name.
    pub async fn register_object_type(
        &self,
        object_type: ObjectType,
    ) -> Result<ObjectTypeId, Error> {
        match self
            .call(Request::RegisterObjectType { object_type })
            .await?
        {
            Reply::ObjectTypeRegistered(id) => Ok(id),
            _ => Err(Error::Closed),
        }
    }

    /// Creates an object of a type this client registered: returns its root topic and its
    /// field topics (type order). Move it with [`Client::set_topic_placement`] on the root.
    ///
    /// # Errors
    /// See [`Client::call`]; `TOPIC_MISMATCH` if the name or a topic under it exists.
    pub async fn create_object(
        &self,
        object_type: ObjectTypeId,
        name: TopicName,
        position: Position,
    ) -> Result<(TopicAlias, Vec<TopicAlias>), Error> {
        let request = Request::CreateObject {
            object_type,
            name,
            position,
        };
        match self.call(request).await? {
            Reply::ObjectCreated { object, fields } => Ok((object, fields)),
            _ => Err(Error::Closed),
        }
    }

    /// Queues an update of some fields of an object; never blocks. The reliable fields leave
    /// as one stream frame and the unreliable ones as one datagram: each group arrives whole
    /// or not at all (the two groups are independent).
    ///
    /// # Errors
    /// [`PublishError::UnknownTopic`] if `object` is not a known object,
    /// [`PublishError::NotAField`], [`PublishError::PayloadTooLarge`] if the unreliable
    /// fields do not fit one datagram or the reliable ones exceed `max_payload_len`,
    /// [`PublishError::OutboxFull`]. Nothing is queued on error.
    pub fn publish_object(
        &self,
        object: TopicAlias,
        fields: &[(TopicAlias, &[u8])],
    ) -> Result<(), PublishError> {
        let (mut reliable, mut unreliable) = (BytesMut::new(), BytesMut::new());
        {
            let session = lock(&self.shared.session);
            let root = session
                .topic(object)
                .filter(|t| t.object)
                .ok_or(PublishError::UnknownTopic(object))?;
            let prefix = format!("{}/", root.name);
            for &(field, payload) in fields {
                let info = session
                    .topic(field)
                    .filter(|f| {
                        f.name
                            .as_str()
                            .strip_prefix(&prefix)
                            .is_some_and(|rest| !rest.contains('/'))
                    })
                    .ok_or(PublishError::NotAField(field))?;
                let out = match info.reliability {
                    Reliability::Reliable => &mut reliable,
                    Reliability::Unreliable => &mut unreliable,
                };
                put_batch_entry(out, field, payload);
            }
        }
        if !unreliable.is_empty() {
            let len = unreliable.len();
            let max = self
                .shared
                .link
                .max_datagram_size()
                .ok_or(PublishError::DatagramsUnsupported)?
                .saturating_sub(varint::len(object.0.into()) + varint::len(len as u64));
            if len > max {
                return Err(PublishError::PayloadTooLarge { len, max });
            }
        }
        if reliable.len() > self.shared.max_payload_len {
            return Err(PublishError::PayloadTooLarge {
                len: reliable.len(),
                max: self.shared.max_payload_len,
            });
        }
        let data = |payload: BytesMut| Data {
            topic: object,
            publisher: None,
            key: 0,
            payload: payload.freeze(),
        };
        if !reliable.is_empty() {
            self.shared
                .outbox
                .push_data(Reliability::Reliable, data(reliable))
                .map_err(|_| PublishError::OutboxFull)?;
        }
        if !unreliable.is_empty() {
            // Unreliable pushes never overflow.
            let _ = self
                .shared
                .outbox
                .push_data(Reliability::Unreliable, data(unreliable));
        }
        Ok(())
    }

    /// Sends a player position to relevancy (dedicated servers; datagram, latest wins).
    ///
    /// # Errors
    /// [`Error::Session`] unless we are a dedicated server.
    pub fn set_client_position(&self, client: ClientId, position: Position) -> Result<(), Error> {
        let update = lock(&self.shared.session).client_position(client, position)?;
        self.push_position(&update);
        Ok(())
    }

    /// Moves or resizes a world-based topic (dedicated servers; datagram, latest wins).
    ///
    /// # Errors
    /// [`Error::Session`] unless we are a dedicated server.
    pub fn set_topic_placement(
        &self,
        topic: TopicAlias,
        placement: WorldPlacement,
    ) -> Result<(), Error> {
        let update = lock(&self.shared.session).topic_placement(topic, placement)?;
        self.push_position(&update);
        Ok(())
    }

    fn push_position(&self, update: &PositionUpdate) {
        let mut payload = BytesMut::new();
        update.encode(&mut payload);
        // Conflate per entity: only the latest queued update of each one is sent.
        let key = match update.entity() {
            Entity::Client(c) => u64::from(c.0),
            Entity::Topic(t) => 1 << 32 | u64::from(t.0),
        };
        let data = Data {
            topic: TopicAlias::POSITIONS,
            publisher: None,
            key,
            payload: payload.freeze(),
        };
        // Unreliable pushes never overflow.
        let _ = self.shared.outbox.push_data(Reliability::Unreliable, data);
    }

    /// Waits for the next event; `None` after [`ClientEvent::Disconnected`] was delivered.
    pub async fn next_event(&mut self) -> Option<ClientEvent> {
        self.events.recv().await
    }

    /// The next event if one is ready.
    pub fn try_next_event(&mut self) -> Option<ClientEvent> {
        self.events.try_recv().ok()
    }

    /// QUIC statistics (RTT, congestion window, losses), for diagnostics. `None` over GNS.
    #[must_use]
    pub fn stats(&self) -> Option<quinn::ConnectionStats> {
        match &self.shared.link {
            Link::Quic { conn, .. } => Some(conn.stats()),
            #[cfg(feature = "gns")]
            Link::Gns(_) => None,
        }
    }

    /// Closes the connection.
    pub fn close(&self) {
        self.shared.link.close(ErrorCode(0), "bye");
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.close();
    }
}

fn quic_config(config: &ClientConfig) -> Result<quinn::ClientConfig, Error> {
    let cfg = |e: rustls::Error| Error::Config(e.to_string());
    let builder = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .map_err(cfg)?;
    let mut tls = match &config.pinned_cert {
        Some(cert) => {
            let mut roots = rustls::RootCertStore::empty();
            roots.add(cert.clone()).map_err(cfg)?;
            builder.with_root_certificates(roots).with_no_client_auth()
        }
        None => builder
            .with_platform_verifier()
            .map_err(cfg)?
            .with_no_client_auth(),
    };
    tls.alpn_protocols = vec![pubsub_proto::ALPN.to_vec()];
    let crypto = QuicClientConfig::try_from(tls).map_err(|e| Error::Config(e.to_string()))?;

    let mut transport = pubsub_net::game_transport_config();
    transport
        .keep_alive_interval(Some(config.keep_alive))
        .max_idle_timeout(Some(
            config
                .idle_timeout
                .try_into()
                .map_err(|_| Error::Config("idle_timeout out of range".into()))?,
        ))
        .max_concurrent_uni_streams(config.max_uni_streams.into())
        .max_concurrent_bidi_streams(0u8.into());
    let mut client = quinn::ClientConfig::new(Arc::new(crypto));
    client.transport_config(Arc::new(transport));
    Ok(client)
}

/// Close reason as an error, for failures during the handshake.
fn closed(conn: &quinn::Connection) -> Error {
    match conn.close_reason() {
        Some(quinn::ConnectionError::ApplicationClosed(c)) => Error::Rejected {
            code: ErrorCode(u32::try_from(c.error_code.into_inner()).unwrap_or(u32::MAX)),
            reason: String::from_utf8_lossy(&c.reason).into_owned(),
        },
        Some(e) => Error::Connection(e),
        None => Error::Closed,
    }
}

fn protocol_error(conn: &quinn::Connection) -> Error {
    conn.close(ErrorCode::PROTOCOL_VIOLATION.0.into(), b"malformed message");
    Error::Closed
}

fn protocol(shared: &Shared) -> Stop {
    shared
        .link
        .close(ErrorCode::PROTOCOL_VIOLATION, "malformed message");
    Stop
}

async fn control_reader(
    shared: Arc<Shared>,
    conn: quinn::Connection,
    mut recv: quinn::RecvStream,
    mut frames: FrameReader,
    tx: mpsc::Sender<ClientEvent>,
) {
    loop {
        if handle_control(&shared, &mut frames, &tx).await.is_err() {
            return;
        }
        frames.buffer_mut().reserve(READ_CHUNK);
        match recv.read_buf(frames.buffer_mut()).await {
            Ok(n) if n > 0 => {}
            _ => return drop(conn),
        }
    }
}

/// Stop reading: the application is gone, or the broker broke the protocol (closed here).
pub(crate) struct Stop;

/// Turns every complete control frame into events.
pub(crate) async fn handle_control(
    shared: &Shared,
    frames: &mut FrameReader,
    tx: &mpsc::Sender<ClientEvent>,
) -> Result<(), Stop> {
    loop {
        let body = match frames.next_frame() {
            Ok(Some(b)) => b,
            Ok(None) => return Ok(()),
            Err(_) => return Err(protocol(shared)),
        };
        let Ok(msg) = ServerMessage::decode(body) else {
            return Err(protocol(shared));
        };
        let reply = {
            let mut session = lock(&shared.session);
            match session.handle(msg) {
                Ok(Event::TopicDiscovered { topic }) => {
                    session
                        .topic(topic)
                        .map(|info| ClientEvent::TopicDiscovered {
                            topic,
                            name: info.name.clone(),
                            reliability: info.reliability,
                            object: info.object,
                        })
                }
                Ok(Event::ObjectTypeRegistered {
                    request,
                    object_type,
                }) => route(
                    shared,
                    request,
                    Ok(Reply::ObjectTypeRegistered(object_type)),
                ),
                Ok(Event::ObjectCreated {
                    request,
                    object,
                    fields,
                }) => route(shared, request, Ok(Reply::ObjectCreated { object, fields })),
                Ok(Event::TopicLost { topic }) => {
                    if let Some(xor) = &shared.xor {
                        lock(xor).remove(&topic);
                    }
                    Some(ClientEvent::TopicLost { topic })
                }
                Ok(Event::ClientConnected { client, role }) => {
                    Some(ClientEvent::ClientConnected { client, role })
                }
                Ok(Event::ClientDisconnected { client }) => {
                    Some(ClientEvent::ClientDisconnected { client })
                }
                Ok(Event::Ok { request }) => route(shared, request, Ok(Reply::Ok)),
                Ok(Event::TopicCreated { request, topic }) => {
                    route(shared, request, Ok(Reply::TopicCreated(topic)))
                }
                Ok(Event::Error {
                    request: Some(request),
                    code,
                    reason,
                }) => route(shared, request, Err((code, reason))),
                Ok(Event::Error {
                    request: None,
                    code,
                    reason,
                }) => Some(ClientEvent::Error { code, reason }),
                Ok(Event::Connected { .. }) | Err(_) => {
                    drop(session);
                    return Err(protocol(shared));
                }
            }
        };
        let discovered = match &reply {
            Some(ClientEvent::TopicDiscovered { topic, .. }) => Some(*topic),
            _ => None,
        };
        if let Some(e) = reply
            && tx.send(e).await.is_err()
        {
            return Err(Stop);
        }
        // Messages that outran the discovery follow it.
        let held = discovered.and_then(|t| lock(&shared.early).remove(&t));
        for (at, msg) in held.unwrap_or_default() {
            if at.elapsed() < EARLY_TTL
                && let Some(e) = event(shared, msg)
                && tx.send(e).await.is_err()
            {
                return Err(Stop);
            }
        }
    }
}

/// Resolves a waiting `call`, or turns the reply into an event for `send_request` users.
fn route(
    shared: &Shared,
    request: RequestId,
    result: Result<Reply, (ErrorCode, String)>,
) -> Option<ClientEvent> {
    match lock(&shared.pending).remove(&request) {
        Some(waiter) => {
            let _ = waiter.send(result.map_err(|(code, reason)| Error::Request { code, reason }));
            None
        }
        None => Some(ClientEvent::Reply { request, result }),
    }
}

async fn datagram_reader(
    shared: Arc<Shared>,
    conn: quinn::Connection,
    tx: mpsc::Sender<ClientEvent>,
) {
    let with_publisher = lock(&shared.session).receives_publisher();
    while let Ok(d) = conn.read_datagram().await {
        deliver_datagram(&shared, d, with_publisher, &tx);
    }
}

/// Unreliable by nature: if the application is behind, drop rather than wait.
pub(crate) fn deliver_datagram(
    shared: &Shared,
    d: Bytes,
    with_publisher: bool,
    tx: &mpsc::Sender<ClientEvent>,
) {
    for msg in read_datagram(d, with_publisher) {
        let Ok(mut msg) = msg else {
            debug!("malformed datagram dropped");
            break;
        };
        if let Some(xor) = &shared.xor {
            // shortcut: object updates are never delta coded, but one for a topic not yet
            // discovered is decoded anyway (garbage). PΔ runs arena in plain-topics mode.
            if !lock(&shared.session)
                .topic(msg.topic)
                .is_some_and(|t| t.object)
            {
                let Some(p) = lock(xor).entry(msg.topic).or_default().decode(&msg.payload) else {
                    continue; // base lost: wait for the next keyframe
                };
                msg.payload = p;
            }
        }
        if let Some(e) = event(shared, msg) {
            let _ = tx.try_send(e);
        }
    }
}

/// A received topic message as an event: object updates are unpacked. `None` if it is held
/// until a topic it names is discovered (its own, or an object field's), or dropped (a
/// malformed object update).
pub(crate) fn event(shared: &Shared, msg: Message) -> Option<ClientEvent> {
    let (missing, fields) = {
        let session = lock(&shared.session);
        match session.topic(msg.topic) {
            None => (Some(msg.topic), None),
            Some(t) if !t.object => return Some(ClientEvent::Message(msg)),
            Some(_) => {
                let Ok(fields) = read_batch(msg.payload.clone()).collect::<Result<Vec<_>, _>>()
                else {
                    debug!("malformed object update dropped");
                    return None;
                };
                let missing = fields
                    .iter()
                    .map(|(f, _)| *f)
                    .find(|f| session.topic(*f).is_none());
                (missing, Some(fields))
            }
        }
    };
    if let Some(alias) = missing {
        hold(shared, alias, msg);
        return None;
    }
    fields.map(|fields| ClientEvent::Object {
        object: msg.topic,
        publisher: msg.publisher,
        fields,
    })
}

/// Holds `msg` until `alias` is discovered (or [`EARLY_TTL`] passes).
fn hold(shared: &Shared, alias: TopicAlias, msg: Message) {
    let now = Instant::now();
    let mut early = lock(&shared.early);
    if early.len() >= EARLY_MAX {
        early.retain(|_, v| v.last().is_some_and(|(at, _)| at.elapsed() < EARLY_TTL));
    }
    if early.len() < EARLY_MAX {
        let held = early.entry(alias).or_default();
        held.retain(|(at, _)| now.duration_since(*at) < EARLY_TTL);
        if held.len() < EARLY_MAX {
            held.push((now, msg));
        }
    }
}

async fn stream_acceptor(
    shared: Arc<Shared>,
    conn: quinn::Connection,
    tx: mpsc::Sender<ClientEvent>,
) {
    let with_publisher = lock(&shared.session).receives_publisher();
    while let Ok(recv) = conn.accept_uni().await {
        tokio::spawn(topic_stream(
            shared.clone(),
            recv,
            with_publisher,
            tx.clone(),
        ));
    }
}

async fn topic_stream(
    shared: Arc<Shared>,
    mut recv: quinn::RecvStream,
    with_publisher: bool,
    tx: mpsc::Sender<ClientEvent>,
) {
    let mut reader = TopicStreamReader::new(shared.max_payload_len, with_publisher);
    loop {
        loop {
            match reader.next_message() {
                Ok(Some(msg)) => {
                    // Waiting here backpressures the broker through QUIC flow control.
                    if let Some(e) = event(&shared, msg)
                        && tx.send(e).await.is_err()
                    {
                        return;
                    }
                }
                Ok(None) => break,
                Err(_) => {
                    protocol(&shared);
                    return;
                }
            }
        }
        // One reader per subscribed reliable topic, often idle: take quinn's chunks as they
        // come instead of reserving a read buffer per stream (16 KiB x ~100 topics per
        // player added up to megabytes per connection).
        match recv.read_chunk(usize::MAX, true).await {
            Ok(Some(chunk)) => reader.push(&chunk.bytes),
            _ => return,
        }
    }
}

async fn watch_close(shared: Arc<Shared>, conn: quinn::Connection, tx: mpsc::Sender<ClientEvent>) {
    let err = conn.closed().await;
    let code = match &err {
        quinn::ConnectionError::ApplicationClosed(c) => {
            u32::try_from(c.error_code.into_inner()).ok().map(ErrorCode)
        }
        _ => None,
    };
    disconnected(&shared, &tx, code, err.to_string()).await;
}

/// Fails every waiting call and delivers the final event.
pub(crate) async fn disconnected(
    shared: &Shared,
    tx: &mpsc::Sender<ClientEvent>,
    code: Option<ErrorCode>,
    reason: String,
) {
    lock(&shared.pending).clear();
    let _ = tx.send(ClientEvent::Disconnected { code, reason }).await;
}
