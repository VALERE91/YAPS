//! Control messages, carried on the per-connection bidirectional stream.
//!
//! Frame layout: `[body len: varint][type: varint][fields...]`. Messages are split by direction
//! ([`ClientMessage`] goes to the broker, [`ServerMessage`] comes from it), so a peer can never
//! decode a message it is not supposed to receive. Every request after `Hello` carries a
//! non-zero [`RequestId`] (right after the type), echoed by the matching response or error.

use std::fmt;
use std::num::NonZeroU32;

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::types::{get_str, put_str};
use crate::{
    ClientId, DecodeError, Limits, ObjectType, ObjectTypeId, Placement, Position, Reliability,
    Role, TopicAlias, TopicFilter, TopicName, varint,
};

/// Client-chosen request identifier, echoed in the response. Never zero: `0` on the wire
/// means "no request" in [`ServerMessage::Error`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RequestId(pub NonZeroU32);

/// Broker error code. Also used as the QUIC application close code for fatal errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ErrorCode(pub u32);

impl ErrorCode {
    /// Malformed or unexpected message. Fatal.
    pub const PROTOCOL_VIOLATION: Self = Self(1);
    /// `Hello` carried a different protocol version. Fatal.
    pub const VERSION_MISMATCH: Self = Self(2);
    /// The token does not grant the claimed role. Fatal.
    pub const AUTH_FAILED: Self = Self(3);
    /// The sender's role may not make this request.
    pub const NOT_PERMITTED: Self = Self(4);
    /// No topic with this alias.
    pub const UNKNOWN_TOPIC: Self = Self(5);
    /// No client with this id.
    pub const UNKNOWN_CLIENT: Self = Self(6);
    /// `CreateTopic` for an existing name with a different reliability or world-basedness.
    pub const TOPIC_MISMATCH: Self = Self(7);
    /// The client could not keep up with its reliable traffic and is disconnected. Fatal.
    pub const SLOW_CONSUMER: Self = Self(8);
    /// No object type with this id.
    pub const UNKNOWN_OBJECT_TYPE: Self = Self(9);

    /// True if the broker closes the connection after sending this error.
    #[must_use]
    pub const fn is_fatal(self) -> bool {
        matches!(self.0, 1..=3 | 8)
    }

    fn name(self) -> Option<&'static str> {
        Some(match self {
            Self::PROTOCOL_VIOLATION => "protocol violation",
            Self::VERSION_MISMATCH => "version mismatch",
            Self::AUTH_FAILED => "authentication failed",
            Self::NOT_PERMITTED => "not permitted",
            Self::UNKNOWN_TOPIC => "unknown topic",
            Self::UNKNOWN_CLIENT => "unknown client",
            Self::TOPIC_MISMATCH => "topic mismatch",
            Self::SLOW_CONSUMER => "slow consumer",
            Self::UNKNOWN_OBJECT_TYPE => "unknown object type",
            _ => return None,
        })
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.name() {
            Some(n) => f.write_str(n),
            None => write!(f, "error {}", self.0),
        }
    }
}

/// Messages a client (player or dedicated server) sends to the broker.
#[derive(Debug, Clone, PartialEq)]
pub enum ClientMessage {
    /// First message on a connection. Answered by [`ServerMessage::Welcome`] or a fatal error.
    Hello {
        /// Must equal [`crate::PROTOCOL_VERSION`].
        version: u16,
        /// Claimed role, checked against `token`.
        role: Role,
        /// Credential. At most [`Limits::max_token_len`] bytes.
        token: Bytes,
    },
    /// Any later request.
    Request {
        /// Echoed in the response.
        id: RequestId,
        /// The request.
        request: Request,
    },
}

/// Requests a client makes after the handshake. All are reserved to dedicated servers.
#[derive(Debug, Clone, PartialEq)]
pub enum Request {
    /// Create a topic, or get the alias of an existing one with the same name and attributes.
    /// Answered by [`ServerMessage::TopicCreated`].
    CreateTopic {
        /// Topic name.
        name: TopicName,
        /// Immutable delivery mode.
        reliability: Reliability,
        /// Relevancy placement (see [`Placement`]).
        placement: Placement,
    },
    /// Delete a topic. Subscribers get [`ServerMessage::TopicLost`].
    DeleteTopic {
        /// Topic to delete.
        topic: TopicAlias,
    },
    /// Subscribe a player to a topic.
    SubscribeClient {
        /// Player to subscribe.
        client: ClientId,
        /// Topic.
        topic: TopicAlias,
    },
    /// Unsubscribe a player from a topic.
    UnsubscribeClient {
        /// Player to unsubscribe.
        client: ClientId,
        /// Topic.
        topic: TopicAlias,
    },
    /// Subscribe the sender to every current and future topic matching `filter`.
    Subscribe {
        /// Topic filter, may contain wildcards.
        filter: TopicFilter,
    },
    /// Remove a subscription previously made with the same `filter`.
    Unsubscribe {
        /// The exact filter used to subscribe.
        filter: TopicFilter,
    },
    /// Remove a player from relevancy (loading screen, spectator...): it loses every topic
    /// relevancy gave it. Explicit subscriptions stay.
    ClearClientPosition {
        /// Player to remove.
        client: ClientId,
    },
    /// Register an object type, or get the id of the existing one with the same name and
    /// layout. Answered by [`ServerMessage::ObjectTypeRegistered`].
    RegisterObjectType {
        /// The type.
        object_type: ObjectType,
    },
    /// Create an object: a root topic `name`, placed at `position` with the type's first
    /// level radius, and one topic `name/<field>` per field. Answered by
    /// [`ServerMessage::ObjectCreated`]. Move it with a placement update on the root.
    CreateObject {
        /// Its type.
        object_type: ObjectTypeId,
        /// Root topic name. Must not exist yet, nor any topic under it.
        name: TopicName,
        /// Initial position.
        position: Position,
    },
}

impl Request {
    /// True if `role` may make this request.
    #[must_use]
    pub fn permitted(&self, role: Role) -> bool {
        // Players only publish; every control request belongs to dedicated servers.
        role == Role::DedicatedServer
    }

    /// True if success is answered with [`ServerMessage::Ok`]. `CreateTopic` gets
    /// `TopicCreated` instead.
    #[must_use]
    pub fn expects_ok(&self) -> bool {
        !matches!(
            self,
            Self::CreateTopic { .. } | Self::RegisterObjectType { .. } | Self::CreateObject { .. }
        )
    }
}

/// Messages the broker sends to a client.
#[derive(Debug, Clone, PartialEq)]
pub enum ServerMessage {
    /// Handshake accepted.
    Welcome {
        /// Identifier assigned to this connection.
        client: ClientId,
    },
    /// Answer to [`Request::RegisterObjectType`].
    ObjectTypeRegistered {
        /// The request.
        request: RequestId,
        /// Type id (existing one if the same type was registered before).
        object_type: ObjectTypeId,
    },
    /// Answer to [`Request::CreateObject`].
    ObjectCreated {
        /// The request.
        request: RequestId,
        /// Root topic: publish updates here.
        object: TopicAlias,
        /// Field topics, in the type's field order.
        fields: Vec<TopicAlias>,
    },
    /// Answer to [`Request::CreateTopic`].
    TopicCreated {
        /// The request.
        request: RequestId,
        /// Topic alias (existing one if the topic already existed).
        topic: TopicAlias,
    },
    /// A request succeeded. See [`Request::expects_ok`].
    Ok {
        /// The request.
        request: RequestId,
    },
    /// The client is now subscribed to a topic (by relevancy, a dedicated server or a filter).
    TopicDiscovered {
        /// Alias used on datagrams and streams.
        topic: TopicAlias,
        /// Topic name.
        name: TopicName,
        /// Delivery mode.
        reliability: Reliability,
        /// An object root: every message on it is a batch of field updates
        /// (see [`crate::read_batch`]).
        object: bool,
    },
    /// The client is no longer subscribed to a topic, or the topic was deleted.
    TopicLost {
        /// Topic alias.
        topic: TopicAlias,
    },
    /// A request failed, or (if the code is fatal) the connection is about to be closed.
    Error {
        /// The failed request, if the error is tied to one.
        request: Option<RequestId>,
        /// Error code.
        code: ErrorCode,
        /// Human-readable detail, for logs. At most [`MAX_REASON_LEN`] bytes.
        reason: String,
    },
    /// A client connected (sent to dedicated servers only). A dedicated server also gets one per
    /// already-connected client right after its `Welcome`.
    ClientConnected {
        /// The client.
        client: ClientId,
        /// Its role.
        role: Role,
    },
    /// A client disconnected (sent to dedicated servers only).
    ClientDisconnected {
        /// The client.
        client: ClientId,
    },
}

// Type ids. Each direction has its own number space.
mod id {
    pub(super) const HELLO: u64 = 0;
    pub(super) const CREATE_TOPIC: u64 = 1;
    pub(super) const DELETE_TOPIC: u64 = 2;
    pub(super) const SUBSCRIBE_CLIENT: u64 = 3;
    pub(super) const UNSUBSCRIBE_CLIENT: u64 = 4;
    pub(super) const SUBSCRIBE: u64 = 5;
    pub(super) const UNSUBSCRIBE: u64 = 6;
    pub(super) const CLEAR_CLIENT_POSITION: u64 = 7;
    pub(super) const REGISTER_OBJECT_TYPE: u64 = 8;
    pub(super) const CREATE_OBJECT: u64 = 9;

    pub(super) const WELCOME: u64 = 0;
    pub(super) const TOPIC_CREATED: u64 = 1;
    pub(super) const OK: u64 = 2;
    pub(super) const TOPIC_DISCOVERED: u64 = 3;
    pub(super) const TOPIC_LOST: u64 = 4;
    pub(super) const ERROR: u64 = 5;
    pub(super) const CLIENT_CONNECTED: u64 = 6;
    pub(super) const CLIENT_DISCONNECTED: u64 = 7;
    pub(super) const OBJECT_TYPE_REGISTERED: u64 = 8;
    pub(super) const OBJECT_CREATED: u64 = 9;
}

/// Max length of [`ServerMessage::Error`] reasons. Longer reasons are truncated on encode.
pub const MAX_REASON_LEN: usize = 255;

/// Writes one frame: reserves a 4-byte length, lets `body` write, then back-patches the length.
fn frame(buf: &mut BytesMut, ty: u64, body: impl FnOnce(&mut BytesMut)) {
    let start = buf.len();
    buf.put_u32(0);
    varint::put(buf, ty);
    body(buf);
    let len = buf.len() - start - 4;
    varint::put_4(&mut buf[start..start + 4], len);
}

fn put_alias(buf: &mut BytesMut, a: TopicAlias) {
    varint::put(buf, a.0.into());
}

fn put_client(buf: &mut BytesMut, c: ClientId) {
    varint::put(buf, c.0.into());
}

fn put_request(buf: &mut BytesMut, r: Option<RequestId>) {
    varint::put(buf, r.map_or(0, |r| r.0.get()).into());
}

fn get_request(buf: &mut impl Buf) -> Result<Option<RequestId>, DecodeError> {
    Ok(NonZeroU32::new(varint::get_u32(buf, "request id")?).map(RequestId))
}

fn get_required_request(buf: &mut impl Buf) -> Result<RequestId, DecodeError> {
    get_request(buf)?.ok_or(DecodeError::InvalidValue {
        what: "request id",
        value: 0,
    })
}

fn get_bool(buf: &mut impl Buf) -> Result<bool, DecodeError> {
    match crate::types::get_u8(buf)? {
        0 => Ok(false),
        1 => Ok(true),
        v => Err(DecodeError::InvalidValue {
            what: "object flag",
            value: v.into(),
        }),
    }
}

fn finish<T>(body: &Bytes, msg: T) -> Result<T, DecodeError> {
    match body.remaining() {
        0 => Ok(msg),
        n => Err(DecodeError::TrailingBytes(n)),
    }
}

impl ClientMessage {
    /// Appends this message as a complete frame.
    pub fn encode(&self, buf: &mut BytesMut) {
        let (id, request) = match self {
            Self::Hello {
                version,
                role,
                token,
            } => {
                return frame(buf, id::HELLO, |b| {
                    varint::put(b, (*version).into());
                    role.encode(b);
                    varint::put(b, token.len() as u64);
                    b.put_slice(token);
                });
            }
            Self::Request { id, request } => (Some(*id), request),
        };
        let ty = match request {
            Request::CreateTopic { .. } => id::CREATE_TOPIC,
            Request::DeleteTopic { .. } => id::DELETE_TOPIC,
            Request::SubscribeClient { .. } => id::SUBSCRIBE_CLIENT,
            Request::UnsubscribeClient { .. } => id::UNSUBSCRIBE_CLIENT,
            Request::Subscribe { .. } => id::SUBSCRIBE,
            Request::Unsubscribe { .. } => id::UNSUBSCRIBE,
            Request::ClearClientPosition { .. } => id::CLEAR_CLIENT_POSITION,
            Request::RegisterObjectType { .. } => id::REGISTER_OBJECT_TYPE,
            Request::CreateObject { .. } => id::CREATE_OBJECT,
        };
        frame(buf, ty, |b| {
            put_request(b, id);
            match request {
                Request::CreateTopic {
                    name,
                    reliability,
                    placement,
                } => {
                    put_str(b, name.as_str());
                    reliability.encode(b);
                    placement.encode(b);
                }
                Request::DeleteTopic { topic } => put_alias(b, *topic),
                Request::SubscribeClient { client, topic }
                | Request::UnsubscribeClient { client, topic } => {
                    put_client(b, *client);
                    put_alias(b, *topic);
                }
                Request::Subscribe { filter } | Request::Unsubscribe { filter } => {
                    put_str(b, filter.as_str());
                }
                Request::ClearClientPosition { client } => put_client(b, *client),
                Request::RegisterObjectType { object_type } => object_type.encode(b),
                Request::CreateObject {
                    object_type,
                    name,
                    position,
                } => {
                    varint::put(b, object_type.0.into());
                    put_str(b, name.as_str());
                    position.encode(b);
                }
            }
        });
    }

    /// Decodes a frame body (as returned by [`crate::FrameReader`]).
    ///
    /// # Errors
    /// If the body is malformed, exceeds `limits`, or has trailing bytes.
    pub fn decode(mut body: Bytes, limits: &Limits) -> Result<Self, DecodeError> {
        let b = &mut body;
        let ty = varint::get(b)?;
        if ty == id::HELLO {
            let version = varint::get(b)?;
            let version = u16::try_from(version).map_err(|_| DecodeError::InvalidValue {
                what: "version",
                value: version,
            })?;
            let role = Role::decode(b)?;
            let len = varint::get_len(b, limits.max_token_len)?;
            let msg = Self::Hello {
                version,
                role,
                token: b.split_to(len),
            };
            return finish(&body, msg);
        }
        if !(id::CREATE_TOPIC..=id::CREATE_OBJECT).contains(&ty) {
            return Err(DecodeError::UnknownMessageType(ty));
        }
        let id = get_required_request(b)?;
        let request = match ty {
            id::CREATE_TOPIC => Request::CreateTopic {
                name: TopicName::decode(b)?,
                reliability: Reliability::decode(b)?,
                placement: Placement::decode(b)?,
            },
            id::DELETE_TOPIC => Request::DeleteTopic {
                topic: TopicAlias::decode(b)?,
            },
            id::SUBSCRIBE_CLIENT => Request::SubscribeClient {
                client: ClientId::decode(b)?,
                topic: TopicAlias::decode(b)?,
            },
            id::UNSUBSCRIBE_CLIENT => Request::UnsubscribeClient {
                client: ClientId::decode(b)?,
                topic: TopicAlias::decode(b)?,
            },
            id::SUBSCRIBE => Request::Subscribe {
                filter: TopicFilter::decode(b)?,
            },
            id::UNSUBSCRIBE => Request::Unsubscribe {
                filter: TopicFilter::decode(b)?,
            },
            id::CLEAR_CLIENT_POSITION => Request::ClearClientPosition {
                client: ClientId::decode(b)?,
            },
            id::REGISTER_OBJECT_TYPE => Request::RegisterObjectType {
                object_type: ObjectType::decode(b)?,
            },
            _ => Request::CreateObject {
                object_type: ObjectTypeId(varint::get_u32(b, "object type")?),
                name: TopicName::decode(b)?,
                position: Position::decode(b)?,
            },
        };
        finish(&body, Self::Request { id, request })
    }
}

impl ServerMessage {
    /// Appends this message as a complete frame.
    pub fn encode(&self, buf: &mut BytesMut) {
        match self {
            Self::Welcome { client } => frame(buf, id::WELCOME, |b| put_client(b, *client)),
            Self::TopicCreated { request, topic } => frame(buf, id::TOPIC_CREATED, |b| {
                put_request(b, Some(*request));
                put_alias(b, *topic);
            }),
            Self::Ok { request } => frame(buf, id::OK, |b| put_request(b, Some(*request))),
            Self::ObjectTypeRegistered {
                request,
                object_type,
            } => frame(buf, id::OBJECT_TYPE_REGISTERED, |b| {
                put_request(b, Some(*request));
                varint::put(b, object_type.0.into());
            }),
            Self::ObjectCreated {
                request,
                object,
                fields,
            } => frame(buf, id::OBJECT_CREATED, |b| {
                put_request(b, Some(*request));
                put_alias(b, *object);
                varint::put(b, fields.len() as u64);
                for f in fields {
                    put_alias(b, *f);
                }
            }),
            Self::TopicDiscovered {
                topic,
                name,
                reliability,
                object,
            } => frame(buf, id::TOPIC_DISCOVERED, |b| {
                put_alias(b, *topic);
                put_str(b, name.as_str());
                reliability.encode(b);
                b.put_u8(u8::from(*object));
            }),
            Self::TopicLost { topic } => frame(buf, id::TOPIC_LOST, |b| put_alias(b, *topic)),
            Self::Error {
                request,
                code,
                reason,
            } => frame(buf, id::ERROR, |b| {
                put_request(b, *request);
                varint::put(b, code.0.into());
                put_str(b, truncate(reason, MAX_REASON_LEN));
            }),
            Self::ClientConnected { client, role } => frame(buf, id::CLIENT_CONNECTED, |b| {
                put_client(b, *client);
                role.encode(b);
            }),
            Self::ClientDisconnected { client } => {
                frame(buf, id::CLIENT_DISCONNECTED, |b| put_client(b, *client));
            }
        }
    }

    /// Decodes a frame body (as returned by [`crate::FrameReader`]).
    ///
    /// # Errors
    /// If the body is malformed or has trailing bytes.
    pub fn decode(mut body: Bytes) -> Result<Self, DecodeError> {
        let b = &mut body;
        let msg = match varint::get(b)? {
            id::WELCOME => Self::Welcome {
                client: ClientId::decode(b)?,
            },
            id::TOPIC_CREATED => Self::TopicCreated {
                request: get_required_request(b)?,
                topic: TopicAlias::decode(b)?,
            },
            id::OK => Self::Ok {
                request: get_required_request(b)?,
            },
            id::TOPIC_DISCOVERED => Self::TopicDiscovered {
                topic: TopicAlias::decode(b)?,
                name: TopicName::decode(b)?,
                reliability: Reliability::decode(b)?,
                object: get_bool(b)?,
            },
            id::OBJECT_TYPE_REGISTERED => Self::ObjectTypeRegistered {
                request: get_required_request(b)?,
                object_type: ObjectTypeId(varint::get_u32(b, "object type")?),
            },
            id::OBJECT_CREATED => Self::ObjectCreated {
                request: get_required_request(b)?,
                object: TopicAlias::decode(b)?,
                fields: {
                    let n = varint::get_len(b, crate::MAX_FIELDS)?;
                    (0..n)
                        .map(|_| TopicAlias::decode(b))
                        .collect::<Result<_, _>>()?
                },
            },
            id::TOPIC_LOST => Self::TopicLost {
                topic: TopicAlias::decode(b)?,
            },
            id::ERROR => Self::Error {
                request: get_request(b)?,
                code: ErrorCode(varint::get_u32(b, "error code")?),
                reason: get_str(b, MAX_REASON_LEN)?,
            },
            id::CLIENT_CONNECTED => Self::ClientConnected {
                client: ClientId::decode(b)?,
                role: Role::decode(b)?,
            },
            id::CLIENT_DISCONNECTED => Self::ClientDisconnected {
                client: ClientId::decode(b)?,
            },
            ty => return Err(DecodeError::UnknownMessageType(ty)),
        };
        finish(&body, msg)
    }

    /// Builds an error message, truncating `reason` if needed.
    #[must_use]
    pub fn error(request: Option<RequestId>, code: ErrorCode, reason: impl Into<String>) -> Self {
        Self::Error {
            request,
            code,
            reason: reason.into(),
        }
    }
}

/// Truncates to at most `max` bytes on a char boundary.
fn truncate(s: &str, max: usize) -> &str {
    if s.len() <= max {
        return s;
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::FrameReader;

    fn body(buf: &BytesMut, limits: &Limits) -> Bytes {
        let mut r = FrameReader::new(limits.max_control_frame_len());
        r.push(buf);
        let frame = r.next_frame().unwrap().unwrap();
        assert!(r.next_frame().unwrap().is_none(), "exactly one frame");
        frame
    }

    #[test]
    fn rejects_unknown_type_trailing_bytes_and_zero_request_id() {
        let l = Limits::default();
        assert_eq!(
            ClientMessage::decode(Bytes::from_static(&[42]), &l),
            Err(DecodeError::UnknownMessageType(42))
        );
        // DeleteTopic, request 1, topic 5, then a stray byte.
        assert_eq!(
            ClientMessage::decode(Bytes::from_static(&[2, 1, 5, 0]), &l),
            Err(DecodeError::TrailingBytes(1))
        );
        // DeleteTopic with request id 0.
        assert_eq!(
            ClientMessage::decode(Bytes::from_static(&[2, 0, 5]), &l),
            Err(DecodeError::InvalidValue {
                what: "request id",
                value: 0
            })
        );
    }

    #[test]
    fn token_over_limit_is_rejected() {
        let l = Limits {
            max_token_len: 4,
            ..Limits::default()
        };
        let mut buf = BytesMut::new();
        ClientMessage::Hello {
            version: 1,
            role: Role::Player,
            token: Bytes::from_static(b"12345"),
        }
        .encode(&mut buf);
        assert!(matches!(
            ClientMessage::decode(body(&buf, &Limits::default()), &l),
            Err(DecodeError::TooLarge { len: 5, max: 4 })
        ));
    }

    #[test]
    fn error_reason_truncated_on_char_boundary() {
        let mut buf = BytesMut::new();
        ServerMessage::error(None, ErrorCode(7), "é".repeat(200)).encode(&mut buf);
        let ServerMessage::Error { reason, .. } =
            ServerMessage::decode(body(&buf, &Limits::default())).unwrap()
        else {
            panic!("wrong message");
        };
        assert_eq!(reason.len(), 254);
    }

    #[test]
    fn error_code_table() {
        for c in [
            ErrorCode::PROTOCOL_VIOLATION,
            ErrorCode::VERSION_MISMATCH,
            ErrorCode::AUTH_FAILED,
            ErrorCode::SLOW_CONSUMER,
        ] {
            assert!(c.is_fatal(), "{c}");
        }
        assert!(!ErrorCode::NOT_PERMITTED.is_fatal());
        assert_eq!(ErrorCode::TOPIC_MISMATCH.to_string(), "topic mismatch");
        assert_eq!(ErrorCode(1000).to_string(), "error 1000");
    }

    pub(crate) mod strategies {
        use super::*;
        use crate::Position;
        use proptest::prelude::*;

        fn name() -> impl Strategy<Value = TopicName> {
            "[a-z0-9_]{1,8}(/[a-z0-9_]{1,8}){0,4}".prop_map(|s| TopicName::new(s).unwrap())
        }

        fn filter() -> impl Strategy<Value = TopicFilter> {
            ("([a-z]{1,4}|\\+)(/([a-z]{1,4}|\\+)){0,3}", any::<bool>()).prop_map(|(s, hash)| {
                TopicFilter::new(if hash { format!("{s}/#") } else { s }).unwrap()
            })
        }

        pub(crate) fn alias() -> impl Strategy<Value = TopicAlias> {
            any::<u32>().prop_map(TopicAlias)
        }

        pub(crate) fn client() -> impl Strategy<Value = ClientId> {
            any::<u32>().prop_map(ClientId)
        }

        fn request_id() -> impl Strategy<Value = RequestId> {
            (1..=u32::MAX).prop_map(|v| RequestId(NonZeroU32::new(v).unwrap()))
        }

        fn coord() -> impl Strategy<Value = f32> {
            -1.0e6f32..1.0e6
        }

        pub(crate) fn position() -> impl Strategy<Value = Position> {
            (any::<u32>(), coord(), coord(), coord()).prop_map(|(world, x, y, z)| Position {
                world,
                x,
                y,
                z,
            })
        }

        pub(crate) fn placement() -> impl Strategy<Value = crate::WorldPlacement> {
            (position(), 0.001f32..1.0e5)
                .prop_map(|(position, radius)| crate::WorldPlacement { position, radius })
        }

        fn any_placement() -> impl Strategy<Value = Placement> {
            prop_oneof![
                Just(Placement::None),
                placement().prop_map(Placement::World),
                (0.001f32..1.0e5).prop_map(Placement::Radius),
            ]
        }

        fn reliability() -> impl Strategy<Value = Reliability> {
            prop_oneof![Just(Reliability::Unreliable), Just(Reliability::Reliable)]
        }

        fn request() -> impl Strategy<Value = Request> {
            prop_oneof![
                (name(), reliability(), any_placement()).prop_map(
                    |(name, reliability, placement)| {
                        Request::CreateTopic {
                            name,
                            reliability,
                            placement,
                        }
                    }
                ),
                (
                    name(),
                    proptest::collection::vec(("[a-z]{1,8}", reliability()), 1..5)
                )
                    .prop_map(|(name, fs)| {
                        let fields = fs
                            .into_iter()
                            .enumerate()
                            .map(|(i, (n, reliability))| crate::ObjectField {
                                name: format!("{n}{i}"),
                                reliability,
                                level: u8::try_from(i % 2).unwrap_or(0),
                            })
                            .collect();
                        Request::RegisterObjectType {
                            object_type: ObjectType::new(name, vec![30.0, 12.0], fields).unwrap(),
                        }
                    }),
                (any::<u32>(), name()).prop_map(|(t, name)| Request::CreateObject {
                    object_type: ObjectTypeId(t),
                    name,
                    position: crate::Position {
                        world: 1,
                        x: 1.0,
                        y: 2.0,
                        z: 3.0
                    },
                }),
                alias().prop_map(|topic| Request::DeleteTopic { topic }),
                (client(), alias())
                    .prop_map(|(client, topic)| Request::SubscribeClient { client, topic }),
                (client(), alias())
                    .prop_map(|(client, topic)| Request::UnsubscribeClient { client, topic }),
                filter().prop_map(|filter| Request::Subscribe { filter }),
                filter().prop_map(|filter| Request::Unsubscribe { filter }),
                client().prop_map(|client| Request::ClearClientPosition { client }),
            ]
        }

        pub(crate) fn client_message() -> impl Strategy<Value = ClientMessage> {
            prop_oneof![
                (
                    any::<u16>(),
                    prop_oneof![Just(Role::Player), Just(Role::DedicatedServer)],
                    proptest::collection::vec(any::<u8>(), 0..64),
                )
                    .prop_map(|(version, role, token)| ClientMessage::Hello {
                        version,
                        role,
                        token: token.into()
                    }),
                (request_id(), request())
                    .prop_map(|(id, request)| ClientMessage::Request { id, request }),
            ]
        }

        pub(crate) fn server_message() -> impl Strategy<Value = ServerMessage> {
            prop_oneof![
                client().prop_map(|client| ServerMessage::Welcome { client }),
                (request_id(), alias())
                    .prop_map(|(request, topic)| ServerMessage::TopicCreated { request, topic }),
                request_id().prop_map(|request| ServerMessage::Ok { request }),
                (alias(), name(), reliability(), any::<bool>()).prop_map(
                    |(topic, name, reliability, object)| {
                        ServerMessage::TopicDiscovered {
                            topic,
                            name,
                            reliability,
                            object,
                        }
                    }
                ),
                (request_id(), any::<u32>()).prop_map(|(request, t)| {
                    ServerMessage::ObjectTypeRegistered {
                        request,
                        object_type: ObjectTypeId(t),
                    }
                }),
                (
                    request_id(),
                    alias(),
                    proptest::collection::vec(alias(), 0..8)
                )
                    .prop_map(|(request, object, fields)| {
                        ServerMessage::ObjectCreated {
                            request,
                            object,
                            fields,
                        }
                    }),
                alias().prop_map(|topic| ServerMessage::TopicLost { topic }),
                (
                    proptest::option::of(request_id()),
                    any::<u32>(),
                    "[ -~]{0,64}"
                )
                    .prop_map(|(request, code, reason)| ServerMessage::error(
                        request,
                        ErrorCode(code),
                        reason
                    )),
            ]
        }
    }

    mod props {
        use super::strategies::{client_message, server_message};
        use super::*;
        use proptest::prelude::*;

        proptest! {
            #[test]
            fn client_roundtrip(msg in client_message()) {
                let l = Limits::default();
                let mut buf = BytesMut::new();
                msg.encode(&mut buf);
                prop_assert_eq!(ClientMessage::decode(body(&buf, &l), &l)?, msg);
            }

            #[test]
            fn server_roundtrip(msg in server_message()) {
                let mut buf = BytesMut::new();
                msg.encode(&mut buf);
                prop_assert_eq!(ServerMessage::decode(body(&buf, &Limits::default()))?, msg);
            }

            #[test]
            fn truncated_body_never_panics(msg in client_message(), cut in 0usize..64) {
                let l = Limits::default();
                let mut buf = BytesMut::new();
                msg.encode(&mut buf);
                let full = body(&buf, &l);
                let cut = cut.min(full.len().saturating_sub(1));
                prop_assert!(ClientMessage::decode(full.slice(..cut), &l).is_err());
            }
        }
    }
}
