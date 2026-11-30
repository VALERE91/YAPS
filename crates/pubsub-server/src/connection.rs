//! One task per connection: handshake on the control stream, then a read loop over control
//! frames, datagrams and incoming topic streams. Parsing happens here, in parallel across
//! connections (tokio work-stealing); decoded messages go straight to the owning shard.
//!
//! The QUIC read path lives here; the transport-neutral steps (`check_hello`, `register`,
//! `control`, `datagram`, `publish_reliable`, `cleanup`) are shared with other transports.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use pubsub_net::{SendStream as _, Session};
use pubsub_proto::{
    ClientId, ClientMessage, DecodeError, ErrorCode, FrameReader, Input, Message, ObjectTypeId,
    Placement, Position, PositionUpdate, Reliability, Request, RequestId, Role, ServerMessage,
    ServerSession, TopicAlias, TopicName, TopicStreamReader, WorldPlacement, read_datagram,
};
use tracing::{Instrument, debug, info};

use crate::metrics::Metrics;
use crate::peer::{Link, Peer};
use crate::registry::{Created, ObjectError, Registry};
use crate::relevancy::{PosCmd, RelCmd};
use crate::server::State;
use crate::shard::{FieldSpec, ShardCmd};

pub(crate) const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

/// Why a connection ends early.
#[derive(Debug)]
pub(crate) enum End {
    /// Close with this code.
    Close(ErrorCode, &'static str),
    /// Bad credentials: send the session's reject message, then close with `AUTH_FAILED`.
    Rejected,
    /// The peer or the network closed it.
    Gone,
}

impl End {
    /// The code and reason to close with, if any.
    pub(crate) fn close(&self) -> Option<(ErrorCode, &'static str)> {
        match self {
            Self::Close(code, reason) => Some((*code, reason)),
            Self::Rejected => Some((ErrorCode::AUTH_FAILED, "authentication failed")),
            Self::Gone => None,
        }
    }
}

impl From<DecodeError> for End {
    fn from(_: DecodeError) -> Self {
        Self::Close(ErrorCode::PROTOCOL_VIOLATION, "malformed message")
    }
}

pub(crate) async fn handle(state: Arc<State>, incoming: quinn::Incoming) {
    let conn = match incoming.await {
        Ok(c) => c,
        Err(e) => {
            debug!("handshake failed: {e}");
            return;
        }
    };
    run(state, conn.clone(), Link::Quic(conn)).await;
}

/// A browser: completes the HTTP/3 and WebTransport handshakes, then speaks the same protocol
/// over the session as raw QUIC clients do over their connection.
#[cfg(feature = "webtransport")]
pub(crate) async fn handle_webtransport(state: Arc<State>, incoming: quinn::Incoming) {
    let session = async {
        let conn = incoming.await.map_err(|e| e.to_string())?;
        let request = web_transport_quinn::Request::accept(conn)
            .await
            .map_err(|e| e.to_string())?;
        request.ok().await.map_err(|e| e.to_string())
    };
    match tokio::time::timeout(HANDSHAKE_TIMEOUT, session).await {
        Ok(Ok(s)) => run(state, s.clone(), Link::WebTransport(Box::new(s))).await,
        Ok(Err(e)) => debug!("webtransport handshake failed: {e}"),
        Err(_) => debug!("webtransport handshake timed out"),
    }
}

async fn run<S: Session>(state: Arc<State>, conn: S, link: Link) {
    let peer = match tokio::time::timeout(HANDSHAKE_TIMEOUT, handshake(&state, &conn, &link)).await
    {
        Ok(Ok(p)) => p,
        Ok(Err(end)) => {
            if let Some((code, reason)) = end.close() {
                link.close(code, reason);
            }
            return;
        }
        Err(_) => return link.close(ErrorCode::PROTOCOL_VIOLATION, "handshake timeout"),
    };
    let (peer, recv, frames, session) = peer;
    if let Some((code, reason)) = serve(&state, &conn, &peer, recv, frames, session)
        .await
        .close()
    {
        peer.close(code, reason);
    }
    cleanup(&state, peer.id).await;
}

/// Every structure holding this client forgets it.
pub(crate) async fn cleanup(state: &State, id: ClientId) {
    state.remove_peer(id);
    state.registry.lock().await.remove_client(id);
    let _ = state.relevancy.send(RelCmd::RemoveClient(id));
    state.shards.remove_client(id).await;
    state
        .metrics
        .connected
        .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    info!(client = id.0, "disconnected");
}

type Established<S> = (Arc<Peer>, <S as Session>::Recv, FrameReader, ServerSession);

async fn handshake<S: Session>(
    state: &Arc<State>,
    conn: &S,
    link: &Link,
) -> Result<Established<S>, End> {
    let (mut send, mut recv) = conn.accept_bi().await.map_err(|_| End::Gone)?;
    let mut frames = FrameReader::new(state.limits.max_control_frame_len());
    let mut session = ServerSession::new();
    let body = loop {
        if let Some(body) = frames.next_frame()? {
            break body;
        }
        read(&mut recv, frames.buffer_mut()).await?;
    };
    let role = match check_hello(state, &mut session, body) {
        Err(End::Rejected) => {
            let mut buf = bytes::BytesMut::new();
            session.reject().encode(&mut buf);
            let _ = send.write_all(&buf).await;
            return Err(End::Rejected);
        }
        r => r?,
    };
    if role == Role::DedicatedServer {
        link.set_max_uni_streams(state.config.server_max_uni_streams);
    }
    let peer = register(state, &mut session, role, link.clone());
    let p = peer.clone();
    let linger = Duration::from_micros(state.config.send_linger_us);
    let shared = state.config.isolation == crate::config::Isolation::Connection;
    let conn = conn.clone();
    tokio::spawn(
        async move { pubsub_net::send_loop(conn, &p.outbox, send, linger, shared).await }
            .in_current_span(),
    );
    Ok((peer, recv, frames, session))
}

/// Decodes the first control frame: a hello with credentials this broker accepts.
pub(crate) fn check_hello(
    state: &State,
    session: &mut ServerSession,
    body: Bytes,
) -> Result<Role, End> {
    let msg = ClientMessage::decode(body, &state.limits)?;
    let input = session
        .handle(msg)
        .map_err(|e| End::Close(e.code, e.reason))?;
    let Input::Hello { role, token } = input else {
        return Err(End::Close(ErrorCode::PROTOCOL_VIOLATION, "expected hello"));
    };
    if state.authorize(role, &token) {
        Ok(role)
    } else {
        Err(End::Rejected)
    }
}

/// Admits an authenticated client: assigns its id, queues the accept, and makes it reachable
/// by shards and relevancy. The caller starts the send task draining `peer.outbox`.
pub(crate) fn register(
    state: &State,
    session: &mut ServerSession,
    role: Role,
    link: Link,
) -> Arc<Peer> {
    let id = state.next_client();
    let peer = Arc::new(Peer::new(
        id,
        role,
        link,
        if role == Role::DedicatedServer {
            state.config.server_max_outbox_bytes
        } else {
            state.config.max_outbox_bytes
        },
    ));
    peer.outbox.push_control(session.accept(id));
    state.add_peer(peer.clone());
    if role == Role::Player {
        let _ = state.relevancy.send(RelCmd::AddPlayer(id));
    }
    info!(client = id.0, ?role, "connected");
    Metrics::add(&state.metrics.connected, 1);
    peer
}

/// Reads the next chunk into `buf`. End of stream or a reset means the peer is gone.
/// quinn hands out received chunks: no read buffer is reserved per connection.
async fn read(
    recv: &mut impl pubsub_net::RecvStream,
    buf: &mut bytes::BytesMut,
) -> Result<(), End> {
    match recv.read_chunk().await {
        Ok(Some(chunk)) => {
            buf.extend_from_slice(&chunk);
            Ok(())
        }
        Ok(None) | Err(_) => Err(End::Gone),
    }
}

async fn serve<S: Session>(
    state: &Arc<State>,
    conn: &S,
    peer: &Arc<Peer>,
    mut recv: S::Recv,
    mut frames: FrameReader,
    mut session: ServerSession,
) -> End {
    loop {
        // Every branch is cancel-safe: losing the race never loses data.
        let step = tokio::select! {
            r = read(&mut recv, frames.buffer_mut()) => match r {
                Ok(()) => control(state, peer, &mut frames, &mut session).await,
                Err(e) => Err(e),
            },
            d = conn.read_datagram() => match d {
                Ok(d) => datagram(state, peer, d),
                Err(_) => Err(End::Gone),
            },
            s = conn.accept_uni() => match s {
                Ok(s) => {
                    tokio::spawn(topic_stream(state.clone(), peer.clone(), s).in_current_span());
                    Ok(())
                }
                Err(_) => Err(End::Gone),
            },
        };
        if let Err(end) = step {
            return end;
        }
    }
}

pub(crate) async fn control(
    state: &State,
    peer: &Arc<Peer>,
    frames: &mut FrameReader,
    session: &mut ServerSession,
) -> Result<(), End> {
    while let Some(body) = frames.next_frame()? {
        let msg = ClientMessage::decode(body, &state.limits)?;
        match session.handle(msg) {
            Ok(Input::Request { id, request }) => {
                let reply = request_reply(state, peer, id, request).await;
                peer.outbox.push_control(reply);
            }
            Ok(Input::Hello { .. }) => unreachable!("session only yields hello once"),
            Err(e) if e.fatal() => return Err(End::Close(e.code, e.reason)),
            Err(e) => peer.outbox.push_control(e.to_message()),
        }
    }
    Ok(())
}

pub(crate) fn datagram(state: &State, peer: &Peer, d: Bytes) -> Result<(), End> {
    let m = &state.metrics;
    for msg in read_datagram(d, false) {
        let msg = msg?;
        Metrics::add(&m.bytes_in, msg.payload.len() as u64);
        if msg.topic == TopicAlias::POSITIONS {
            if peer.role != Role::DedicatedServer {
                debug!(client = peer.id.0, "position update from a player dropped");
                continue;
            }
            let update = PositionUpdate::decode(msg.payload)?;
            Metrics::add(&m.positions, 1);
            // Positions are state: if the relevancy task is behind, dropping is fine.
            let cmd = PosCmd {
                sender: peer.id,
                update,
            };
            if state.positions.try_send(cmd).is_err() {
                Metrics::add(&m.dropped, 1);
            }
            continue;
        }
        Metrics::add(&m.msgs_in, 1);
        // Unreliable: never wait for a busy shard, drop instead.
        let cmd = ShardCmd::Publish {
            topic: msg.topic,
            channel: Reliability::Unreliable,
            from: peer.id,
            role: peer.role,
            payload: msg.payload,
        };
        if state.shards.of(msg.topic).try_send(cmd).is_err() {
            Metrics::add(&m.dropped, 1);
        }
    }
    Ok(())
}

async fn topic_stream(state: Arc<State>, peer: Arc<Peer>, mut recv: impl pubsub_net::RecvStream) {
    let mut reader = TopicStreamReader::new(state.limits.max_payload_len, false);
    loop {
        if read(&mut recv, reader.buffer_mut()).await.is_err() {
            return;
        }
        loop {
            match reader.next_message() {
                // Waiting for the shard backpressures only this stream, and QUIC flow control
                // pushes back on the publisher.
                Ok(Some(msg)) => publish_reliable(&state, &peer, msg).await,
                Ok(None) => break,
                Err(_) => {
                    return peer.close(ErrorCode::PROTOCOL_VIOLATION, "malformed topic stream");
                }
            }
        }
    }
}

/// Hands a reliable message to its shard, waiting if the shard is busy.
pub(crate) async fn publish_reliable(state: &State, peer: &Peer, msg: Message) {
    Metrics::add(&state.metrics.msgs_in, 1);
    Metrics::add(&state.metrics.bytes_in, msg.payload.len() as u64);
    let cmd = ShardCmd::Publish {
        topic: msg.topic,
        channel: Reliability::Reliable,
        from: peer.id,
        role: peer.role,
        payload: msg.payload,
    };
    state.shards.send(msg.topic, cmd).await;
}

fn error(id: RequestId, code: ErrorCode, reason: &str) -> ServerMessage {
    ServerMessage::error(Some(id), code, reason)
}

/// Executes one permitted request and returns the reply to send.
async fn request_reply(
    state: &State,
    peer: &Arc<Peer>,
    id: RequestId,
    request: Request,
) -> ServerMessage {
    let ok = ServerMessage::Ok { request: id };
    match request {
        Request::CreateTopic {
            name,
            reliability,
            placement,
        } => create_topic(state, id, name, reliability, placement).await,
        Request::RegisterObjectType { object_type } => {
            match state.registry.lock().await.register_type(object_type) {
                Some(object_type) => ServerMessage::ObjectTypeRegistered {
                    request: id,
                    object_type,
                },
                None => error(
                    id,
                    ErrorCode::TOPIC_MISMATCH,
                    "existing object type differs",
                ),
            }
        }
        Request::CreateObject {
            object_type,
            name,
            position,
        } => create_object(state, id, object_type, name, position).await,
        Request::DeleteTopic { topic } => delete_topic(state, id, topic).await,
        Request::SubscribeClient { client, topic }
        | Request::UnsubscribeClient { client, topic } => {
            let subscribe = matches!(request, Request::SubscribeClient { .. });
            if let Err(reply) = check_player(state, id, client) {
                return reply;
            }
            if state.registry.lock().await.get(topic).is_none() {
                return error(id, ErrorCode::UNKNOWN_TOPIC, "unknown topic");
            }
            let cmd = if subscribe {
                RelCmd::Subscribe(client, topic)
            } else {
                RelCmd::Unsubscribe(client, topic)
            };
            let _ = state.relevancy.send(cmd);
            ok
        }
        Request::ClearClientPosition { client } => {
            if let Err(reply) = check_player(state, id, client) {
                return reply;
            }
            let _ = state.relevancy.send(RelCmd::Clear(client));
            ok
        }
        Request::Subscribe { filter } => {
            let mut reg = state.registry.lock().await;
            for topic in reg.add_filter(peer.id, filter) {
                let cmd = ShardCmd::Subscribe {
                    topic,
                    peer: peer.clone(),
                };
                state.shards.send(topic, cmd).await;
            }
            ok
        }
        Request::Unsubscribe { filter } => {
            let mut reg = state.registry.lock().await;
            for topic in reg.remove_filter(peer.id, &filter) {
                let cmd = ShardCmd::Unsubscribe {
                    topic,
                    client: peer.id,
                };
                state.shards.send(topic, cmd).await;
            }
            ok
        }
    }
}

/// Creates a topic (or finds the identical one).
async fn create_topic(
    state: &State,
    id: RequestId,
    name: TopicName,
    reliability: Reliability,
    placement: Placement,
) -> ServerMessage {
    let mut reg = state.registry.lock().await;
    let topic = match reg.create(&name, reliability, placement) {
        Created::Existing(topic) => topic,
        Created::Mismatch => {
            return error(id, ErrorCode::TOPIC_MISMATCH, "existing topic differs");
        }
        Created::New(topic) => {
            let cmd = ShardCmd::Create {
                topic,
                name: name.clone(),
                reliability,
            };
            state.shards.send(topic, cmd).await;
            if let Placement::World(p) = placement {
                let _ = state.relevancy.send(RelCmd::WorldTopic(topic, p));
                // It may now be the nearest placed ancestor of existing topics.
                attach(state, &reg, &inheriting(&reg, topic));
            } else {
                attach(state, &reg, &[topic]);
            }
            for c in reg.filter_subscribers(&name) {
                if let Some(peer) = state.peer(c) {
                    state
                        .shards
                        .send(topic, ShardCmd::Subscribe { topic, peer })
                        .await;
                }
            }
            topic
        }
    };
    ServerMessage::TopicCreated { request: id, topic }
}

/// Deletes a topic; deleting an object root deletes its fields.
async fn delete_topic(state: &State, id: RequestId, topic: TopicAlias) -> ServerMessage {
    let mut reg = state.registry.lock().await;
    // Descendants that inherited from it move to the next placed ancestor up, if any.
    let Some(meta) = reg.get(topic) else {
        return error(id, ErrorCode::UNKNOWN_TOPIC, "unknown topic");
    };
    if meta.field_of.is_some() {
        return error(
            id,
            ErrorCode::NOT_PERMITTED,
            "delete the object, not its field",
        );
    }
    let fields = meta
        .object
        .as_ref()
        .map(|(_, f)| f.clone())
        .unwrap_or_default();
    let orphans: Vec<_> = inheriting(&reg, topic)
        .into_iter()
        .filter(|t| !fields.contains(t))
        .collect();
    for &t in fields.iter().chain([&topic]) {
        reg.delete(t);
        state.shards.send(t, ShardCmd::Delete { topic: t }).await;
        let _ = state.relevancy.send(RelCmd::RemoveTopic(t));
    }
    attach(state, &reg, &orphans);
    ServerMessage::Ok { request: id }
}

/// Creates an object: registry, its shard, relevancy and matching filters.
async fn create_object(
    state: &State,
    id: RequestId,
    object_type: ObjectTypeId,
    name: TopicName,
    position: Position,
) -> ServerMessage {
    let mut reg = state.registry.lock().await;
    let (root, fields) = match reg.create_object(object_type, &name, state.config.shard_count()) {
        Ok(created) => created,
        Err(ObjectError::UnknownType) => {
            return error(id, ErrorCode::UNKNOWN_OBJECT_TYPE, "unknown object type");
        }
        Err(ObjectError::NameTaken) => {
            return error(
                id,
                ErrorCode::TOPIC_MISMATCH,
                "name or a topic under it exists",
            );
        }
    };
    let Some(t) = reg.object_type(object_type) else {
        return error(id, ErrorCode::UNKNOWN_OBJECT_TYPE, "unknown object type");
    };
    let levels = t.levels().len();
    let radius = t.levels()[0];
    let specs = fields
        .iter()
        .zip(t.fields())
        .filter_map(|(&alias, f)| {
            Some(FieldSpec {
                alias,
                name: reg.get(alias)?.name.clone(),
                reliability: f.reliability,
                level: f.level,
            })
        })
        .collect();
    let cmd = ShardCmd::CreateObject {
        root,
        name: name.clone(),
        levels,
        fields: specs,
    };
    state.shards.send(root, cmd).await;
    let placement = WorldPlacement { position, radius };
    let _ = state.relevancy.send(RelCmd::WorldTopic(root, placement));
    attach(state, &reg, &fields);
    for &topic in std::iter::once(&root).chain(&fields) {
        let Some(meta) = reg.get(topic) else { continue };
        for c in reg.filter_subscribers(&meta.name) {
            if let Some(peer) = state.peer(c) {
                state
                    .shards
                    .send(topic, ShardCmd::Subscribe { topic, peer })
                    .await;
            }
        }
    }
    ServerMessage::ObjectCreated {
        request: id,
        object: root,
        fields,
    }
}

/// The topics whose nearest placed ancestor is `root` (none unless `root` is placed).
fn inheriting(reg: &Registry, root: TopicAlias) -> Vec<TopicAlias> {
    let Some(meta) = reg.get(root).filter(|m| m.world) else {
        return Vec::new();
    };
    reg.descendants(meta.name.as_str())
        .into_iter()
        .filter(|&d| {
            reg.get(d)
                .is_some_and(|m| reg.placed_ancestor(m.name.as_str()) == Some(root))
        })
        .collect()
}

/// Attaches each (unplaced) topic to its nearest placed ancestor, or detaches it if none.
fn attach(state: &State, reg: &Registry, topics: &[TopicAlias]) {
    for &topic in topics {
        let Some(meta) = reg.get(topic) else { continue };
        if meta.world {
            continue;
        }
        let cmd = match reg.placed_ancestor(meta.name.as_str()) {
            Some(root) => RelCmd::Attach {
                topic,
                root,
                radius: meta.radius,
            },
            None => RelCmd::Detach(topic),
        };
        let _ = state.relevancy.send(cmd);
    }
}

/// Player-targeted requests: the target must be a connected player. Dedicated servers manage
/// their own subscriptions with filters, so relevancy and filters never fight over one.
fn check_player(state: &State, id: RequestId, client: ClientId) -> Result<(), ServerMessage> {
    match state.peer(client) {
        None => Err(error(id, ErrorCode::UNKNOWN_CLIENT, "unknown client")),
        Some(p) if p.role != Role::Player => Err(error(
            id,
            ErrorCode::NOT_PERMITTED,
            "target is not a player",
        )),
        Some(_) => Ok(()),
    }
}
