//! Position updates for relevancy, sent by dedicated servers as datagram entries on the
//! reserved alias [`TopicAlias::POSITIONS`]. Positions are state: a lost update is replaced by
//! the next one, and an update older than one already applied is dropped ("latest wins").
//!
//! Entry body: `[kind: u8][id: varint][seq: u16 BE][position][radius: f32 LE, topics only]`.
//!
//! `seq` counts per entity and wraps. Two updates are compared with serial-number arithmetic
//! (RFC 1982), which is correct as long as fewer than 32 768 updates of the same entity are
//! lost or reordered in a row.

use std::collections::HashMap;

use bytes::{Buf, BufMut, Bytes};

use crate::types::get_u8;
use crate::{ClientId, DecodeError, Position, TopicAlias, WorldPlacement, varint};

/// Upper bound of an encoded [`PositionUpdate`] body.
pub const MAX_POSITION_UPDATE_LEN: usize = 1 + 8 + 2 + 8 + 12 + 4;

/// What a position update moves.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Entity {
    /// A player (relevancy observer).
    Client(ClientId),
    /// A world-based topic.
    Topic(TopicAlias),
}

/// One position update.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum PositionUpdate {
    /// Move a player.
    Client {
        /// Player.
        client: ClientId,
        /// Per-entity sequence number.
        seq: u16,
        /// New position.
        position: Position,
    },
    /// Move or resize a world-based topic.
    Topic {
        /// Topic.
        topic: TopicAlias,
        /// Per-entity sequence number.
        seq: u16,
        /// New placement.
        placement: WorldPlacement,
    },
}

impl PositionUpdate {
    /// The entity it moves.
    #[must_use]
    pub fn entity(&self) -> Entity {
        match *self {
            Self::Client { client, .. } => Entity::Client(client),
            Self::Topic { topic, .. } => Entity::Topic(topic),
        }
    }

    /// Its sequence number.
    #[must_use]
    pub fn seq(&self) -> u16 {
        match *self {
            Self::Client { seq, .. } | Self::Topic { seq, .. } => seq,
        }
    }

    /// Writes the entry body (see [`crate::DatagramWriter::push_position`]).
    pub fn encode(&self, buf: &mut impl BufMut) {
        match self {
            Self::Client {
                client,
                seq,
                position,
            } => {
                buf.put_u8(0);
                varint::put(buf, client.0.into());
                buf.put_u16(*seq);
                position.encode(buf);
            }
            Self::Topic {
                topic,
                seq,
                placement,
            } => {
                buf.put_u8(1);
                varint::put(buf, topic.0.into());
                buf.put_u16(*seq);
                placement.encode(buf);
            }
        }
    }

    /// Decodes the payload of a [`crate::Message`] received on [`TopicAlias::POSITIONS`].
    ///
    /// # Errors
    /// If the body is malformed, has non-finite coordinates, or has trailing bytes.
    pub fn decode(mut body: Bytes) -> Result<Self, DecodeError> {
        let b = &mut body;
        let kind = get_u8(b)?;
        let id = varint::get_u32(b, "entity id")?;
        if b.remaining() < 2 {
            return Err(DecodeError::UnexpectedEnd);
        }
        let seq = b.get_u16();
        let update = match kind {
            0 => Self::Client {
                client: ClientId(id),
                seq,
                position: Position::decode(b)?,
            },
            1 => Self::Topic {
                topic: TopicAlias(id),
                seq,
                placement: WorldPlacement::decode(b)?,
            },
            v => {
                return Err(DecodeError::InvalidValue {
                    what: "position kind",
                    value: v.into(),
                });
            }
        };
        match body.remaining() {
            0 => Ok(update),
            n => Err(DecodeError::TrailingBytes(n)),
        }
    }
}

/// True if `a` comes after `b` in wrapping sequence space.
#[must_use]
pub fn seq_newer(a: u16, b: u16) -> bool {
    // Reinterpreting the wrapped difference as signed is the RFC 1982 comparison.
    #[allow(clippy::cast_possible_wrap)]
    let diff = a.wrapping_sub(b) as i16;
    diff > 0
}

/// Sender side: allocates per-entity sequence numbers.
#[derive(Debug, Default)]
pub struct PositionSeq {
    next: HashMap<Entity, u16>,
}

impl PositionSeq {
    /// Next sequence number for `entity`.
    pub fn next(&mut self, entity: Entity) -> u16 {
        let n = self.next.entry(entity).or_insert(0);
        let seq = *n;
        *n = n.wrapping_add(1);
        seq
    }

    /// Forgets an entity (deleted topic, gone player).
    pub fn forget(&mut self, entity: Entity) {
        self.next.remove(&entity);
    }
}

/// Receiver side: drops updates older than the last one applied for the same entity.
/// Each sender has its own sequence space; an update from a different sender always wins
/// (every dedicated server is trusted, last writer wins).
#[derive(Debug, Default)]
pub struct LatestWins {
    last: HashMap<Entity, (ClientId, u16)>,
}

impl LatestWins {
    /// Returns true (and records it) if `update` from `sender` should be applied.
    pub fn accept(&mut self, sender: ClientId, update: &PositionUpdate) -> bool {
        let (entity, seq) = (update.entity(), update.seq());
        match self.last.get(&entity) {
            Some(&(s, last)) if s == sender && !seq_newer(seq, last) => false,
            _ => {
                self.last.insert(entity, (sender, seq));
                true
            }
        }
    }

    /// Forgets an entity (deleted topic, gone player).
    pub fn forget(&mut self, entity: Entity) {
        self.last.remove(&entity);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::tests::strategies::{alias, client, placement, position};
    use proptest::prelude::*;

    fn update(seq: u16) -> PositionUpdate {
        PositionUpdate::Client {
            client: ClientId(1),
            seq,
            position: Position {
                world: 0,
                x: 0.0,
                y: 0.0,
                z: 0.0,
            },
        }
    }

    #[test]
    fn serial_comparison_wraps() {
        assert!(seq_newer(1, 0));
        assert!(seq_newer(0, u16::MAX));
        assert!(!seq_newer(0, 0));
        assert!(!seq_newer(u16::MAX, 0));
        assert!(seq_newer(32_767, 0));
        assert!(!seq_newer(32_768, 0));
    }

    #[test]
    fn latest_wins_drops_stale_and_duplicates() {
        let mut lw = LatestWins::default();
        let (a, b) = (ClientId(7), ClientId(8));
        assert!(lw.accept(a, &update(5)));
        assert!(!lw.accept(a, &update(4)), "reordered older update");
        assert!(!lw.accept(a, &update(5)), "duplicate");
        assert!(lw.accept(a, &update(6)));
        assert!(lw.accept(b, &update(0)), "another server takes over");
        assert!(!lw.accept(b, &update(0)));
        lw.forget(update(0).entity());
        assert!(lw.accept(b, &update(0)));
    }

    #[test]
    fn sender_sequence_is_per_entity_and_wraps() {
        let mut s = PositionSeq::default();
        let e = Entity::Topic(TopicAlias(1));
        assert_eq!((s.next(e), s.next(e)), (0, 1));
        assert_eq!(s.next(Entity::Client(ClientId(1))), 0);
        s.next.insert(e, u16::MAX);
        assert_eq!((s.next(e), s.next(e)), (u16::MAX, 0));
    }

    #[test]
    fn rejects_bad_kind_and_trailing_bytes() {
        assert!(matches!(
            PositionUpdate::decode(Bytes::from_static(&[2, 0, 0, 0])),
            Err(DecodeError::InvalidValue { .. })
        ));
        let mut b = Vec::new();
        update(1).encode(&mut b);
        b.push(0);
        assert_eq!(
            PositionUpdate::decode(b.into()),
            Err(DecodeError::TrailingBytes(1))
        );
    }

    fn any_update() -> impl Strategy<Value = PositionUpdate> {
        prop_oneof![
            (client(), any::<u16>(), position()).prop_map(|(client, seq, position)| {
                PositionUpdate::Client {
                    client,
                    seq,
                    position,
                }
            }),
            (alias(), any::<u16>(), placement()).prop_map(|(topic, seq, placement)| {
                PositionUpdate::Topic {
                    topic,
                    seq,
                    placement,
                }
            }),
        ]
    }

    proptest! {
        #[test]
        fn roundtrip(u in any_update()) {
            let mut b = Vec::new();
            u.encode(&mut b);
            prop_assert!(b.len() <= MAX_POSITION_UPDATE_LEN);
            prop_assert_eq!(PositionUpdate::decode(b.into())?, u);
        }
    }
}
