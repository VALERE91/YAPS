//! Sans-IO session state machines for the control stream: handshake, role permissions and
//! request ids. The transport decodes frames, feeds messages in, and sends what comes out.
//!
//! The broker's topic registry (aliases, subscribers, wildcard trie) is not here: it is shared
//! by all connections and lives in the server.

use std::collections::HashMap;
use std::num::NonZeroU32;

use bytes::Bytes;

use crate::{
    ClientId, ClientMessage, Entity, ErrorCode, ObjectType, ObjectTypeId, PROTOCOL_VERSION,
    Position, PositionSeq, PositionUpdate, Reliability, Request, RequestId, Role, ServerMessage,
    TopicAlias, TopicName, WorldPlacement,
};

/// A control-stream error. If [`fatal`](Self::fatal), close the connection with `code`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{code}: {reason}")]
pub struct SessionError {
    /// The request that caused it, if any.
    pub request: Option<RequestId>,
    /// Error code.
    pub code: ErrorCode,
    /// Short detail for logs.
    pub reason: &'static str,
}

impl SessionError {
    fn new(request: Option<RequestId>, code: ErrorCode, reason: &'static str) -> Self {
        Self {
            request,
            code,
            reason,
        }
    }

    fn violation(reason: &'static str) -> Self {
        Self::new(None, ErrorCode::PROTOCOL_VIOLATION, reason)
    }

    /// True if the connection must be closed.
    #[must_use]
    pub fn fatal(&self) -> bool {
        self.code.is_fatal()
    }

    /// The error message to send to the peer (broker side).
    #[must_use]
    pub fn to_message(&self) -> ServerMessage {
        ServerMessage::error(self.request, self.code, self.reason)
    }
}

// ---------------------------------------------------------------- broker side

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServerState {
    AwaitingHello,
    Authenticating(Role),
    Established(ClientId, Role),
    Closed,
}

/// What the broker must act on after [`ServerSession::handle`].
#[derive(Debug, Clone, PartialEq)]
pub enum Input {
    /// Validate `token` for `role`, then call [`ServerSession::accept`] or
    /// [`ServerSession::reject`] before feeding the next message.
    Hello {
        /// Claimed role.
        role: Role,
        /// Credential.
        token: Bytes,
    },
    /// A request the sender's role is allowed to make. Execute it and answer with
    /// `TopicCreated`, `Ok` (see [`Request::expects_ok`]) or an error carrying `id`.
    Request {
        /// Request id to echo.
        id: RequestId,
        /// The request.
        request: Request,
    },
}

/// Broker side of one connection's control stream.
#[derive(Debug)]
pub struct ServerSession {
    state: ServerState,
}

impl Default for ServerSession {
    fn default() -> Self {
        Self::new()
    }
}

impl ServerSession {
    /// A session waiting for `Hello`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            state: ServerState::AwaitingHello,
        }
    }

    /// Feeds one decoded message.
    ///
    /// # Errors
    /// A [`SessionError`] to send back with [`SessionError::to_message`]. Fatal errors close the
    /// session: every later message is a protocol violation.
    pub fn handle(&mut self, msg: ClientMessage) -> Result<Input, SessionError> {
        let result = match (self.state, msg) {
            (
                ServerState::AwaitingHello,
                ClientMessage::Hello {
                    version,
                    role,
                    token,
                },
            ) => {
                if version == PROTOCOL_VERSION {
                    self.state = ServerState::Authenticating(role);
                    Ok(Input::Hello { role, token })
                } else {
                    Err(SessionError::new(
                        None,
                        ErrorCode::VERSION_MISMATCH,
                        "unsupported protocol version",
                    ))
                }
            }
            (ServerState::AwaitingHello, ClientMessage::Request { .. }) => {
                Err(SessionError::violation("request before hello"))
            }
            (ServerState::Authenticating(_), _) => {
                Err(SessionError::violation("message during authentication"))
            }
            (ServerState::Established(..), ClientMessage::Hello { .. }) => {
                Err(SessionError::violation("duplicate hello"))
            }
            (ServerState::Established(_, role), ClientMessage::Request { id, request }) => {
                if request.permitted(role) {
                    Ok(Input::Request { id, request })
                } else {
                    Err(SessionError::new(
                        Some(id),
                        ErrorCode::NOT_PERMITTED,
                        "role may not make this request",
                    ))
                }
            }
            (ServerState::Closed, _) => Err(SessionError::violation("session closed")),
        };
        if let Err(e) = &result
            && e.fatal()
        {
            self.state = ServerState::Closed;
        }
        result
    }

    /// Accepts the handshake. Returns the `Welcome` to send.
    ///
    /// # Panics
    /// If no `Hello` is awaiting a decision (a broker bug, not a peer error).
    pub fn accept(&mut self, client: ClientId) -> ServerMessage {
        let ServerState::Authenticating(role) = self.state else {
            panic!("accept() without a pending hello");
        };
        self.state = ServerState::Established(client, role);
        ServerMessage::Welcome { client }
    }

    /// Rejects the handshake. Returns the fatal error to send before closing.
    pub fn reject(&mut self) -> ServerMessage {
        self.state = ServerState::Closed;
        ServerMessage::error(None, ErrorCode::AUTH_FAILED, "authentication failed")
    }

    /// The peer's id and role, once accepted.
    #[must_use]
    pub fn peer(&self) -> Option<(ClientId, Role)> {
        match self.state {
            ServerState::Established(c, r) => Some((c, r)),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------- client side

/// What the client knows about a topic, needed to publish to it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicInfo {
    /// Topic name.
    pub name: TopicName,
    /// Datagram or stream.
    pub reliability: Reliability,
    /// Currently subscribed (discovered and not lost).
    pub subscribed: bool,
    /// Created by this client: kept after `TopicLost`, since servers publish without subscribing.
    pub created: bool,
    /// An object root: messages on it are batches of field updates.
    pub object: bool,
}

/// What the application must act on after [`ClientSession::handle`].
#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    /// Handshake accepted.
    Connected {
        /// Our id.
        client: ClientId,
    },
    /// A `CreateTopic` request succeeded.
    TopicCreated {
        /// The request.
        request: RequestId,
        /// The alias to publish to.
        topic: TopicAlias,
    },
    /// A request succeeded.
    Ok {
        /// The request.
        request: RequestId,
    },
    /// A `RegisterObjectType` request succeeded.
    ObjectTypeRegistered {
        /// The request.
        request: RequestId,
        /// Type id.
        object_type: ObjectTypeId,
    },
    /// A `CreateObject` request succeeded; its topics are now known (see
    /// [`ClientSession::topic`]).
    ObjectCreated {
        /// The request.
        request: RequestId,
        /// Root topic.
        object: TopicAlias,
        /// Field topics, in the type's order.
        fields: Vec<TopicAlias>,
    },
    /// Now subscribed to a topic.
    TopicDiscovered {
        /// Alias.
        topic: TopicAlias,
    },
    /// No longer subscribed to a topic, or it was deleted.
    TopicLost {
        /// Alias.
        topic: TopicAlias,
    },
    /// The broker reported an error. If `code.is_fatal()`, the connection is closing.
    Error {
        /// The failed request, if any.
        request: Option<RequestId>,
        /// Error code.
        code: ErrorCode,
        /// Detail from the broker.
        reason: String,
    },
    /// A client connected (dedicated servers only).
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
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClientState {
    AwaitingWelcome,
    Established(ClientId),
    Closed,
}

/// Client side of the control stream: builds requests, tracks known topics.
#[derive(Debug)]
pub struct ClientSession {
    role: Role,
    state: ClientState,
    last_id: u32,
    pending_creates: HashMap<RequestId, (TopicName, Reliability)>,
    pending_types: HashMap<RequestId, ObjectType>,
    pending_objects: HashMap<RequestId, (ObjectTypeId, TopicName)>,
    types: HashMap<ObjectTypeId, ObjectType>,
    topics: HashMap<TopicAlias, TopicInfo>,
    positions: PositionSeq,
}

impl ClientSession {
    /// A new session for `role`.
    #[must_use]
    pub fn new(role: Role) -> Self {
        Self {
            role,
            state: ClientState::AwaitingWelcome,
            last_id: 0,
            pending_creates: HashMap::new(),
            pending_types: HashMap::new(),
            pending_objects: HashMap::new(),
            types: HashMap::new(),
            topics: HashMap::new(),
            positions: PositionSeq::default(),
        }
    }

    /// The `Hello` to send first.
    #[must_use]
    pub fn hello(&self, token: Bytes) -> ClientMessage {
        ClientMessage::Hello {
            version: PROTOCOL_VERSION,
            role: self.role,
            token,
        }
    }

    /// Builds a request with a fresh id. Requests may be sent before `Welcome` arrives.
    ///
    /// # Errors
    /// `NOT_PERMITTED` if our role may not make it (checked locally, nothing is sent), or
    /// `PROTOCOL_VIOLATION` if the session is closed.
    pub fn request(
        &mut self,
        request: Request,
    ) -> Result<(RequestId, ClientMessage), SessionError> {
        if self.state == ClientState::Closed {
            return Err(SessionError::violation("session closed"));
        }
        if !request.permitted(self.role) {
            return Err(SessionError::new(
                None,
                ErrorCode::NOT_PERMITTED,
                "role may not make this request",
            ));
        }
        self.last_id = self.last_id.checked_add(1).unwrap_or(1);
        let id = RequestId(NonZeroU32::new(self.last_id).unwrap_or(NonZeroU32::MIN));
        match &request {
            Request::CreateTopic {
                name, reliability, ..
            } => {
                self.pending_creates
                    .insert(id, (name.clone(), *reliability));
            }
            Request::RegisterObjectType { object_type } => {
                self.pending_types.insert(id, object_type.clone());
            }
            Request::CreateObject {
                object_type, name, ..
            } => {
                if !self.types.contains_key(object_type) {
                    return Err(SessionError::new(
                        None,
                        ErrorCode::UNKNOWN_OBJECT_TYPE,
                        "object type not registered by this client",
                    ));
                }
                self.pending_objects
                    .insert(id, (*object_type, name.clone()));
            }
            Request::DeleteTopic { topic } => {
                self.topics.remove(topic);
                self.positions.forget(Entity::Topic(*topic));
            }
            _ => {}
        }
        Ok((id, ClientMessage::Request { id, request }))
    }

    /// Feeds one decoded message from the broker.
    ///
    /// # Errors
    /// `PROTOCOL_VIOLATION` if the broker sent something it should not have; close the
    /// connection.
    pub fn handle(&mut self, msg: ServerMessage) -> Result<Event, SessionError> {
        match (self.state, msg) {
            (ClientState::Closed, _) => Err(SessionError::violation("session closed")),
            (ClientState::AwaitingWelcome, ServerMessage::Welcome { client }) => {
                self.state = ClientState::Established(client);
                Ok(Event::Connected { client })
            }
            (_, ServerMessage::Welcome { .. }) => Err(SessionError::violation("duplicate welcome")),
            (
                _,
                ServerMessage::Error {
                    request,
                    code,
                    reason,
                },
            ) => {
                if let Some(r) = request {
                    self.pending_creates.remove(&r);
                    self.pending_types.remove(&r);
                    self.pending_objects.remove(&r);
                }
                if code.is_fatal() {
                    self.state = ClientState::Closed;
                }
                Ok(Event::Error {
                    request,
                    code,
                    reason,
                })
            }
            (ClientState::AwaitingWelcome, _) => {
                Err(SessionError::violation("message before welcome"))
            }
            (ClientState::Established(_), msg) => self.handle_established(msg),
        }
    }

    fn handle_established(&mut self, msg: ServerMessage) -> Result<Event, SessionError> {
        if let ServerMessage::TopicCreated { topic, .. }
        | ServerMessage::TopicDiscovered { topic, .. }
        | ServerMessage::TopicLost { topic }
        | ServerMessage::ObjectCreated { object: topic, .. } = &msg
            && *topic == TopicAlias::POSITIONS
        {
            return Err(SessionError::violation("reserved topic alias"));
        }
        if matches!(
            msg,
            ServerMessage::ClientConnected { .. } | ServerMessage::ClientDisconnected { .. }
        ) && self.role != Role::DedicatedServer
        {
            return Err(SessionError::violation("presence sent to a player"));
        }
        Ok(match msg {
            ServerMessage::ClientConnected { client, role } => {
                Event::ClientConnected { client, role }
            }
            ServerMessage::ClientDisconnected { client } => Event::ClientDisconnected { client },
            ServerMessage::TopicCreated { request, topic } => {
                let (name, reliability) = self
                    .pending_creates
                    .remove(&request)
                    .ok_or(SessionError::violation("unexpected topic created"))?;
                self.topics
                    .entry(topic)
                    .and_modify(|t| t.created = true)
                    .or_insert(TopicInfo {
                        name,
                        reliability,
                        subscribed: false,
                        created: true,
                        object: false,
                    });
                Event::TopicCreated { request, topic }
            }
            ServerMessage::Ok { request } => Event::Ok { request },
            ServerMessage::ObjectTypeRegistered {
                request,
                object_type,
            } => {
                let t = self
                    .pending_types
                    .remove(&request)
                    .ok_or(SessionError::violation("unexpected object type registered"))?;
                self.types.insert(object_type, t);
                Event::ObjectTypeRegistered {
                    request,
                    object_type,
                }
            }
            ServerMessage::ObjectCreated {
                request,
                object,
                fields,
            } => self.object_created(request, object, fields)?,
            ServerMessage::TopicDiscovered {
                topic,
                name,
                reliability,
                object,
            } => {
                self.topics
                    .entry(topic)
                    .and_modify(|t| t.subscribed = true)
                    .or_insert(TopicInfo {
                        name,
                        reliability,
                        subscribed: true,
                        created: false,
                        object,
                    });
                Event::TopicDiscovered { topic }
            }
            ServerMessage::TopicLost { topic } => {
                if let Some(t) = self.topics.get_mut(&topic) {
                    t.subscribed = false;
                    if !t.created {
                        self.topics.remove(&topic);
                    }
                }
                Event::TopicLost { topic }
            }
            // Handled in `handle`.
            ServerMessage::Welcome { .. } | ServerMessage::Error { .. } => {
                unreachable!("handled by the caller")
            }
        })
    }

    fn object_created(
        &mut self,
        request: RequestId,
        object: TopicAlias,
        fields: Vec<TopicAlias>,
    ) -> Result<Event, SessionError> {
        let (ty, name) = self
            .pending_objects
            .remove(&request)
            .ok_or(SessionError::violation("unexpected object created"))?;
        let t = &self.types[&ty];
        if t.fields().len() != fields.len()
            || fields
                .iter()
                .any(|&f| f == TopicAlias::POSITIONS || f == object)
        {
            return Err(SessionError::violation(
                "object fields do not match its type",
            ));
        }
        let created = |name, reliability, object| TopicInfo {
            name,
            reliability,
            subscribed: false,
            created: true,
            object,
        };
        for (&alias, f) in fields.iter().zip(t.fields()) {
            let field = TopicName::new(format!("{name}/{}", f.name))
                .map_err(|_| SessionError::violation("object field name too long"))?;
            self.topics
                .insert(alias, created(field, f.reliability, false));
        }
        self.topics
            .insert(object, created(name, Reliability::Reliable, true));
        Ok(Event::ObjectCreated {
            request,
            object,
            fields,
        })
    }

    /// Builds a player position update with the next sequence number. Send it with
    /// [`crate::DatagramWriter::push_position`].
    ///
    /// # Errors
    /// `NOT_PERMITTED` unless we are a dedicated server.
    pub fn client_position(
        &mut self,
        client: ClientId,
        position: Position,
    ) -> Result<PositionUpdate, SessionError> {
        self.check_positions()?;
        Ok(PositionUpdate::Client {
            client,
            seq: self.positions.next(Entity::Client(client)),
            position,
        })
    }

    /// Builds a topic move/resize update with the next sequence number. Send it with
    /// [`crate::DatagramWriter::push_position`].
    ///
    /// # Errors
    /// `NOT_PERMITTED` unless we are a dedicated server.
    pub fn topic_placement(
        &mut self,
        topic: TopicAlias,
        placement: WorldPlacement,
    ) -> Result<PositionUpdate, SessionError> {
        self.check_positions()?;
        Ok(PositionUpdate::Topic {
            topic,
            seq: self.positions.next(Entity::Topic(topic)),
            placement,
        })
    }

    fn check_positions(&self) -> Result<(), SessionError> {
        if self.role == Role::DedicatedServer {
            Ok(())
        } else {
            Err(SessionError::new(
                None,
                ErrorCode::NOT_PERMITTED,
                "only dedicated servers send positions",
            ))
        }
    }

    /// A topic we can publish to: discovered, or created by us.
    #[must_use]
    pub fn topic(&self, topic: TopicAlias) -> Option<&TopicInfo> {
        self.topics.get(&topic)
    }

    /// Our id, once the broker accepted us.
    #[must_use]
    pub fn client(&self) -> Option<ClientId> {
        match self.state {
            ClientState::Established(c) => Some(c),
            _ => None,
        }
    }

    /// Our role.
    #[must_use]
    pub fn role(&self) -> Role {
        self.role
    }

    /// True if data we *receive* carries publisher ids (only dedicated servers get them).
    #[must_use]
    pub fn receives_publisher(&self) -> bool {
        self.role == Role::DedicatedServer
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name(s: &str) -> TopicName {
        TopicName::new(s).unwrap()
    }

    fn create(n: &str, reliability: Reliability) -> Request {
        Request::CreateTopic {
            name: name(n),
            reliability,
            placement: crate::Placement::None,
        }
    }

    /// Drives a client and a server session against each other.
    fn connect(role: Role) -> (ClientSession, ServerSession) {
        let mut c = ClientSession::new(role);
        let mut s = ServerSession::new();
        let Input::Hello { role: r, token } = s.handle(c.hello(Bytes::from_static(b"t"))).unwrap()
        else {
            panic!("expected hello");
        };
        assert_eq!((r, &token[..]), (role, &b"t"[..]));
        let welcome = s.accept(ClientId(9));
        assert_eq!(
            c.handle(welcome),
            Ok(Event::Connected {
                client: ClientId(9)
            })
        );
        assert_eq!(s.peer(), Some((ClientId(9), role)));
        (c, s)
    }

    #[test]
    fn version_mismatch_is_fatal_and_closes() {
        let mut s = ServerSession::new();
        let e = s
            .handle(ClientMessage::Hello {
                version: PROTOCOL_VERSION + 1,
                role: Role::Player,
                token: Bytes::new(),
            })
            .unwrap_err();
        assert_eq!(e.code, ErrorCode::VERSION_MISMATCH);
        assert!(e.fatal());
        let again = ClientSession::new(Role::Player).hello(Bytes::new());
        assert_eq!(
            s.handle(again).unwrap_err().code,
            ErrorCode::PROTOCOL_VIOLATION
        );
    }

    #[test]
    fn request_before_hello_and_duplicate_hello_are_violations() {
        let mut c = ClientSession::new(Role::DedicatedServer);
        let (_, req) = c.request(create("a", Reliability::Reliable)).unwrap();
        assert_eq!(
            ServerSession::new().handle(req).unwrap_err().code,
            ErrorCode::PROTOCOL_VIOLATION
        );

        let (c, mut s) = connect(Role::DedicatedServer);
        let e = s.handle(c.hello(Bytes::new())).unwrap_err();
        assert!(e.fatal());
    }

    #[test]
    fn reject_sends_fatal_auth_error() {
        let c = ClientSession::new(Role::DedicatedServer);
        let mut s = ServerSession::new();
        s.handle(c.hello(Bytes::new())).unwrap();
        let ServerMessage::Error { code, .. } = s.reject() else {
            panic!("expected error");
        };
        assert_eq!(code, ErrorCode::AUTH_FAILED);
        assert_eq!(s.peer(), None);
    }

    #[test]
    fn players_cannot_make_requests_on_either_side() {
        let (mut c, mut s) = connect(Role::Player);
        let e = c.request(create("a", Reliability::Reliable)).unwrap_err();
        assert_eq!(e.code, ErrorCode::NOT_PERMITTED);

        // A modified client bypassing the local check is refused by the broker, without closing.
        let id = RequestId(NonZeroU32::new(5).unwrap());
        let e = s
            .handle(ClientMessage::Request {
                id,
                request: create("a", Reliability::Reliable),
            })
            .unwrap_err();
        assert_eq!((e.request, e.code), (Some(id), ErrorCode::NOT_PERMITTED));
        assert!(!e.fatal());
        assert!(s.peer().is_some());
    }

    #[test]
    fn create_topic_flow_and_topic_table() {
        let (mut c, mut s) = connect(Role::DedicatedServer);
        let (id, msg) = c
            .request(create("game/state", Reliability::Reliable))
            .unwrap();
        let Input::Request { id: sid, request } = s.handle(msg).unwrap() else {
            panic!("expected request");
        };
        assert_eq!(sid, id);
        assert!(!request.expects_ok());

        let topic = TopicAlias(3);
        assert_eq!(
            c.handle(ServerMessage::TopicCreated { request: id, topic }),
            Ok(Event::TopicCreated { request: id, topic })
        );
        assert_eq!(c.topic(topic).unwrap().reliability, Reliability::Reliable);

        // Created topics survive TopicLost (servers publish without subscribing)...
        c.handle(ServerMessage::TopicDiscovered {
            topic,
            name: name("game/state"),
            reliability: Reliability::Reliable,
            object: false,
        })
        .unwrap();
        c.handle(ServerMessage::TopicLost { topic }).unwrap();
        assert!(!c.topic(topic).unwrap().subscribed);
        // ...discovered-only topics do not.
        let other = TopicAlias(4);
        c.handle(ServerMessage::TopicDiscovered {
            topic: other,
            name: name("x"),
            reliability: Reliability::Unreliable,
            object: false,
        })
        .unwrap();
        c.handle(ServerMessage::TopicLost { topic: other }).unwrap();
        assert!(c.topic(other).is_none());

        // Unsolicited TopicCreated is a broker bug.
        assert_eq!(
            c.handle(ServerMessage::TopicCreated { request: id, topic })
                .unwrap_err()
                .code,
            ErrorCode::PROTOCOL_VIOLATION
        );
    }

    #[test]
    fn request_ids_are_unique_and_never_zero() {
        let mut c = ClientSession::new(Role::DedicatedServer);
        c.last_id = u32::MAX - 1;
        let ids: Vec<u32> = (0..3)
            .map(|_| {
                c.request(create("a", Reliability::Reliable))
                    .unwrap()
                    .0
                    .0
                    .get()
            })
            .collect();
        assert_eq!(ids, [u32::MAX, 1, 2]);
    }

    #[test]
    fn fatal_error_closes_client_session() {
        let mut c = ClientSession::new(Role::Player);
        let ev = c
            .handle(ServerMessage::error(None, ErrorCode::AUTH_FAILED, "no"))
            .unwrap();
        assert!(matches!(
            ev,
            Event::Error {
                code: ErrorCode::AUTH_FAILED,
                ..
            }
        ));
        assert_eq!(
            c.handle(ServerMessage::Welcome {
                client: ClientId(1)
            })
            .unwrap_err()
            .code,
            ErrorCode::PROTOCOL_VIOLATION
        );
    }

    #[test]
    fn position_updates_are_sequenced_and_server_only() {
        let mut c = ClientSession::new(Role::DedicatedServer);
        let p = Position {
            world: 0,
            x: 1.0,
            y: 2.0,
            z: 3.0,
        };
        let seqs: Vec<u16> = (0..2)
            .map(|_| c.client_position(ClientId(4), p).unwrap().seq())
            .collect();
        assert_eq!(seqs, [0, 1]);
        let e = ClientSession::new(Role::Player)
            .client_position(ClientId(4), p)
            .unwrap_err();
        assert_eq!(e.code, ErrorCode::NOT_PERMITTED);
    }

    #[test]
    fn reserved_alias_from_broker_is_violation() {
        let (mut c, _) = connect(Role::Player);
        let e = c
            .handle(ServerMessage::TopicLost {
                topic: TopicAlias::POSITIONS,
            })
            .unwrap_err();
        assert_eq!(e.code, ErrorCode::PROTOCOL_VIOLATION);
    }

    #[test]
    fn message_before_welcome_is_violation() {
        let mut c = ClientSession::new(Role::Player);
        assert!(
            c.handle(ServerMessage::TopicLost {
                topic: TopicAlias(1)
            })
            .is_err()
        );
    }

    #[test]
    fn presence_reaches_servers_only() {
        let msg = ServerMessage::ClientConnected {
            client: ClientId(9),
            role: Role::Player,
        };
        let (mut c, _) = connect(Role::DedicatedServer);
        assert_eq!(
            c.handle(msg.clone()).unwrap(),
            Event::ClientConnected {
                client: ClientId(9),
                role: Role::Player
            }
        );
        let (mut p, _) = connect(Role::Player);
        assert_eq!(
            p.handle(msg).unwrap_err().code,
            ErrorCode::PROTOCOL_VIOLATION
        );
    }

    #[test]
    fn created_object_registers_its_topics() {
        use crate::{ObjectField, ObjectType, ObjectTypeId};
        let (mut c, _s) = connect(Role::DedicatedServer);
        let ty = ObjectType::new(
            name("Player"),
            vec![30.0, 12.0],
            vec![
                ObjectField {
                    name: "T".into(),
                    reliability: Reliability::Unreliable,
                    level: 0,
                },
                ObjectField {
                    name: "Life".into(),
                    reliability: Reliability::Reliable,
                    level: 1,
                },
            ],
        )
        .unwrap();
        let p = Position {
            world: 0,
            x: 0.0,
            y: 0.0,
            z: 0.0,
        };
        let create = |t| Request::CreateObject {
            object_type: t,
            name: name("P42"),
            position: p,
        };
        // Creating needs a type this session registered.
        assert!(c.request(create(ObjectTypeId(1))).is_err());
        let (rid, _) = c
            .request(Request::RegisterObjectType {
                object_type: ty.clone(),
            })
            .unwrap();
        c.handle(ServerMessage::ObjectTypeRegistered {
            request: rid,
            object_type: ObjectTypeId(1),
        })
        .unwrap();
        let (oid, _) = c.request(create(ObjectTypeId(1))).unwrap();
        // A field count that disagrees with the type is a broker bug.
        let bad = ServerMessage::ObjectCreated {
            request: oid,
            object: TopicAlias(5),
            fields: vec![TopicAlias(6)],
        };
        assert!(c.handle(bad).is_err());
        let (mut c, _s) = connect(Role::DedicatedServer);
        let (rid, _) = c
            .request(Request::RegisterObjectType {
                object_type: ty.clone(),
            })
            .unwrap();
        c.handle(ServerMessage::ObjectTypeRegistered {
            request: rid,
            object_type: ObjectTypeId(1),
        })
        .unwrap();
        let (oid, _) = c.request(create(ObjectTypeId(1))).unwrap();
        c.handle(ServerMessage::ObjectCreated {
            request: oid,
            object: TopicAlias(5),
            fields: vec![TopicAlias(6), TopicAlias(7)],
        })
        .unwrap();
        assert!(c.topic(TopicAlias(5)).unwrap().object);
        let life = c.topic(TopicAlias(7)).unwrap();
        assert_eq!(life.name.as_str(), "P42/Life");
        assert_eq!(life.reliability, Reliability::Reliable);
        assert!(!life.object && life.created);
    }
}
