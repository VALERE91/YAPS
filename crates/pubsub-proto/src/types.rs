//! Protocol value types and their wire encoding.

use std::fmt;

use bytes::{Buf, BufMut};

use crate::{DecodeError, TopicError, varint};

/// Maximum length of a topic name or filter, in bytes.
pub const MAX_TOPIC_LEN: usize = 255;

/// Broker-assigned client identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ClientId(pub u32);

/// Broker-assigned topic alias, used on the wire instead of the topic name.
/// Unique per broker and never reused while the topic exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TopicAlias(pub u32);

impl TopicAlias {
    /// Reserved: datagram entries carrying [`crate::PositionUpdate`]s. Never assigned to a topic.
    pub const POSITIONS: Self = Self(0);
}

/// What kind of peer registered with the broker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Role {
    /// Game client. Cannot subscribe itself; the relevancy service or a dedicated server does.
    Player,
    /// Authoritative game server. Fully trusted.
    DedicatedServer,
}

/// Delivery mode of a topic, fixed at creation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Reliability {
    /// QUIC datagrams: may be lost, may arrive out of order.
    Unreliable,
    /// One QUIC uni stream per (peer, topic): reliable and ordered within the topic.
    Reliable,
}

/// A point in a world. Topics in different worlds are never relevant to each other.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Position {
    /// World or map identifier.
    pub world: u32,
    /// X coordinate.
    pub x: f32,
    /// Y coordinate.
    pub y: f32,
    /// Z coordinate.
    pub z: f32,
}

/// Where a world-based topic lives and how far it is relevant.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WorldPlacement {
    /// Topic position.
    pub position: Position,
    /// Relevancy radius. Finite and strictly positive.
    pub radius: f32,
}

/// A validated, wildcard-free topic name: `/`-separated, non-empty segments, at most
/// [`MAX_TOPIC_LEN`] bytes, no `+` or `#`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TopicName(String);

/// A validated subscription filter: like a [`TopicName`], but a whole segment may be `+`
/// (exactly one level) and the last segment may be `#` (any number of remaining levels).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TopicFilter(String);

fn validate(s: &str, allow_wildcards: bool) -> Result<(), TopicError> {
    if s.is_empty() {
        return Err(TopicError::Empty);
    }
    if s.len() > MAX_TOPIC_LEN {
        return Err(TopicError::TooLong);
    }
    let mut segments = s.split('/').peekable();
    while let Some(seg) = segments.next() {
        match seg {
            "" => return Err(TopicError::EmptySegment),
            "+" if allow_wildcards => {}
            "#" if allow_wildcards => {
                if segments.peek().is_some() {
                    return Err(TopicError::HashNotLast);
                }
            }
            _ if seg.contains(['+', '#']) => return Err(TopicError::MisplacedWildcard),
            _ => {}
        }
    }
    Ok(())
}

impl TopicName {
    /// Validates `name`.
    ///
    /// # Errors
    /// If `name` breaks a naming rule.
    pub fn new(name: impl Into<String>) -> Result<Self, TopicError> {
        let name = name.into();
        validate(&name, false)?;
        Ok(Self(name))
    }

    /// The name as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TopicFilter {
    /// Validates `filter`.
    ///
    /// # Errors
    /// If `filter` breaks a naming or wildcard rule.
    pub fn new(filter: impl Into<String>) -> Result<Self, TopicError> {
        let filter = filter.into();
        validate(&filter, true)?;
        Ok(Self(filter))
    }

    /// The filter as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TopicName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Display for TopicFilter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A topic message received on a datagram or a reliable stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    /// Topic alias.
    pub topic: TopicAlias,
    /// Who published it. Only present on data the broker delivers to dedicated servers.
    pub publisher: Option<ClientId>,
    /// Application payload, a zero-copy slice of the received buffer.
    pub payload: bytes::Bytes,
}

// ---- wire helpers (crate-internal) ----

/// Length of a message body: optional publisher varint, then the payload.
pub(crate) fn body_len(publisher: Option<ClientId>, payload_len: usize) -> usize {
    publisher.map_or(0, |p| varint::len(p.0.into())) + payload_len
}

pub(crate) fn put_publisher(buf: &mut impl BufMut, publisher: Option<ClientId>) {
    if let Some(p) = publisher {
        varint::put(buf, p.0.into());
    }
}

/// Splits a message body into its optional publisher and its payload.
pub(crate) fn split_body(
    topic: TopicAlias,
    mut body: bytes::Bytes,
    with_publisher: bool,
) -> Result<Message, DecodeError> {
    let publisher = if with_publisher {
        Some(ClientId::decode(&mut body)?)
    } else {
        None
    };
    Ok(Message {
        topic,
        publisher,
        payload: body,
    })
}

pub(crate) fn put_str(buf: &mut impl BufMut, s: &str) {
    varint::put(buf, s.len() as u64);
    buf.put_slice(s.as_bytes());
}

pub(crate) fn get_str(buf: &mut impl Buf, max: usize) -> Result<String, DecodeError> {
    let len = varint::get_len(buf, max)?;
    let mut bytes = vec![0; len];
    buf.copy_to_slice(&mut bytes);
    String::from_utf8(bytes).map_err(|_| DecodeError::InvalidUtf8)
}

impl TopicName {
    pub(crate) fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        Ok(Self::new(get_str(buf, MAX_TOPIC_LEN)?)?)
    }
}

impl TopicFilter {
    pub(crate) fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        Ok(Self::new(get_str(buf, MAX_TOPIC_LEN)?)?)
    }
}

impl ClientId {
    pub(crate) fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        varint::get_u32(buf, "client id").map(Self)
    }
}

impl TopicAlias {
    pub(crate) fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        varint::get_u32(buf, "topic alias").map(Self)
    }
}

impl Role {
    pub(crate) fn encode(self, buf: &mut impl BufMut) {
        buf.put_u8(match self {
            Self::Player => 0,
            Self::DedicatedServer => 1,
        });
    }

    pub(crate) fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        match get_u8(buf)? {
            0 => Ok(Self::Player),
            1 => Ok(Self::DedicatedServer),
            v => Err(DecodeError::InvalidValue {
                what: "role",
                value: v.into(),
            }),
        }
    }
}

impl Reliability {
    pub(crate) fn encode(self, buf: &mut impl BufMut) {
        buf.put_u8(match self {
            Self::Unreliable => 0,
            Self::Reliable => 1,
        });
    }

    pub(crate) fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        match get_u8(buf)? {
            0 => Ok(Self::Unreliable),
            1 => Ok(Self::Reliable),
            v => Err(DecodeError::InvalidValue {
                what: "reliability",
                value: v.into(),
            }),
        }
    }
}

impl Position {
    pub(crate) fn encode(&self, buf: &mut impl BufMut) {
        varint::put(buf, self.world.into());
        buf.put_f32_le(self.x);
        buf.put_f32_le(self.y);
        buf.put_f32_le(self.z);
    }

    pub(crate) fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        let world = varint::get_u32(buf, "world id")?;
        if buf.remaining() < 12 {
            return Err(DecodeError::UnexpectedEnd);
        }
        let (x, y, z) = (buf.get_f32_le(), buf.get_f32_le(), buf.get_f32_le());
        // Trust boundary: NaN or infinity would poison every distance computation in relevancy.
        if !(x.is_finite() && y.is_finite() && z.is_finite()) {
            return Err(DecodeError::InvalidFloat("position"));
        }
        Ok(Self { world, x, y, z })
    }
}

impl WorldPlacement {
    pub(crate) fn encode(&self, buf: &mut impl BufMut) {
        self.position.encode(buf);
        buf.put_f32_le(self.radius);
    }

    pub(crate) fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        let position = Position::decode(buf)?;
        if buf.remaining() < 4 {
            return Err(DecodeError::UnexpectedEnd);
        }
        let radius = buf.get_f32_le();
        if !(radius.is_finite() && radius > 0.0) {
            return Err(DecodeError::InvalidFloat("radius"));
        }
        Ok(Self { position, radius })
    }
}

/// How relevancy treats a topic.
///
/// A placed topic ([`Placement::World`]) roots its subtree: every topic named under it
/// (`Player7/Life`, `Player7/Transform/Position`) inherits its position, and players in range
/// are subscribed to the root and its descendants. The nearest placed ancestor wins.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Placement {
    /// No placement of its own: inherits its nearest placed ancestor's, if any, with the
    /// ancestor's radius; otherwise not managed by relevancy.
    None,
    /// Placed in the world: roots its subtree.
    World(WorldPlacement),
    /// Inherits its nearest placed ancestor's position with its own relevancy radius (level of
    /// detail by distance, e.g. a 30 m `Life` under a 100 m entity). Fixed at creation.
    Radius(f32),
}

impl From<Option<WorldPlacement>> for Placement {
    fn from(p: Option<WorldPlacement>) -> Self {
        p.map_or(Self::None, Self::World)
    }
}

impl From<WorldPlacement> for Placement {
    fn from(p: WorldPlacement) -> Self {
        Self::World(p)
    }
}

impl Placement {
    pub(crate) fn encode(&self, buf: &mut impl BufMut) {
        match self {
            Self::None => buf.put_u8(0),
            Self::World(w) => {
                buf.put_u8(1);
                w.encode(buf);
            }
            Self::Radius(r) => {
                buf.put_u8(2);
                buf.put_f32_le(*r);
            }
        }
    }

    pub(crate) fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        match get_u8(buf)? {
            0 => Ok(Self::None),
            1 => Ok(Self::World(WorldPlacement::decode(buf)?)),
            2 => {
                if buf.remaining() < 4 {
                    return Err(DecodeError::UnexpectedEnd);
                }
                let r = buf.get_f32_le();
                if !(r.is_finite() && r > 0.0) {
                    return Err(DecodeError::InvalidFloat("radius"));
                }
                Ok(Self::Radius(r))
            }
            v => Err(DecodeError::InvalidValue {
                what: "placement",
                value: v.into(),
            }),
        }
    }
}

pub(crate) fn get_u8(buf: &mut impl Buf) -> Result<u8, DecodeError> {
    if buf.has_remaining() {
        Ok(buf.get_u8())
    } else {
        Err(DecodeError::UnexpectedEnd)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_name_rules() {
        assert!(TopicName::new("world/zone3/npc42").is_ok());
        assert!(TopicName::new("chat").is_ok());
        assert_eq!(TopicName::new(""), Err(TopicError::Empty));
        assert_eq!(TopicName::new("a//b"), Err(TopicError::EmptySegment));
        assert_eq!(TopicName::new("/a"), Err(TopicError::EmptySegment));
        assert_eq!(TopicName::new("a/"), Err(TopicError::EmptySegment));
        assert_eq!(TopicName::new("a/+"), Err(TopicError::MisplacedWildcard));
        assert_eq!(TopicName::new("a/#"), Err(TopicError::MisplacedWildcard));
        assert_eq!(TopicName::new("a".repeat(256)), Err(TopicError::TooLong));
        assert!(TopicName::new("a".repeat(255)).is_ok());
    }

    #[test]
    fn topic_filter_rules() {
        for ok in ["a/b", "a/+/c", "+", "#", "a/#", "+/+/#"] {
            assert!(TopicFilter::new(ok).is_ok(), "{ok}");
        }
        assert_eq!(TopicFilter::new("a/#/b"), Err(TopicError::HashNotLast));
        assert_eq!(TopicFilter::new("a+/b"), Err(TopicError::MisplacedWildcard));
        assert_eq!(TopicFilter::new("a/b#"), Err(TopicError::MisplacedWildcard));
        assert_eq!(TopicFilter::new("a//#"), Err(TopicError::EmptySegment));
    }

    #[test]
    fn rejects_non_finite_position_and_bad_radius() {
        let p = Position {
            world: 1,
            x: f32::NAN,
            y: 0.0,
            z: 0.0,
        };
        let mut b = Vec::new();
        p.encode(&mut b);
        assert_eq!(
            Position::decode(&mut &b[..]),
            Err(DecodeError::InvalidFloat("position"))
        );

        for radius in [0.0, -1.0, f32::INFINITY] {
            let w = WorldPlacement {
                position: Position { x: 0.0, ..p },
                radius,
            };
            let mut b = Vec::new();
            w.encode(&mut b);
            assert_eq!(
                WorldPlacement::decode(&mut &b[..]),
                Err(DecodeError::InvalidFloat("radius"))
            );
        }
    }
}
