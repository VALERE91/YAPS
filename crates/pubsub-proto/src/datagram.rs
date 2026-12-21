//! Unreliable topic messages packed into QUIC datagrams, until the end of the datagram:
//! `([topic alias: varint][len: varint][publisher: varint, only toward dedicated servers][payload])*`
//! where `len` covers the publisher and the payload (same body layout as reliable streams).

use bytes::{BufMut, Bytes, BytesMut};

use crate::types::{body_len, put_publisher, split_body};
use crate::{
    ClientId, DecodeError, EncodeError, MAX_POSITION_UPDATE_LEN, Message, PositionUpdate,
    TopicAlias, varint,
};

/// Packs as many messages as fit into one datagram.
#[derive(Debug)]
pub struct DatagramWriter {
    buf: BytesMut,
    max: usize,
    /// Bytes written at the start of every datagram (counted in `max`).
    prefix: &'static [u8],
}

impl DatagramWriter {
    /// Creates a writer for datagrams of at most `max` bytes (quinn's `max_datagram_size`).
    #[must_use]
    pub fn new(max: usize) -> Self {
        Self::with_prefix(max, &[])
    }

    /// Like [`new`](Self::new), but every datagram starts with `prefix` (counted in `max`),
    /// e.g. another transport's message kind.
    #[must_use]
    pub fn with_prefix(max: usize, prefix: &'static [u8]) -> Self {
        let mut buf = BytesMut::with_capacity(max);
        buf.put_slice(prefix);
        Self {
            buf,
            max: max.max(prefix.len()),
            prefix,
        }
    }

    /// Appends one message. Pass `publisher` only when the datagram goes to a dedicated server;
    /// every message of a datagram must agree on that.
    ///
    /// Returns `Ok(false)` if it does not fit in what is left of the current datagram: send
    /// [`take`](Self::take) and push again.
    ///
    /// # Errors
    /// [`EncodeError::PayloadTooLarge`] if the message would not fit even in an empty datagram.
    pub fn push(
        &mut self,
        topic: TopicAlias,
        publisher: Option<ClientId>,
        payload: &[u8],
    ) -> Result<bool, EncodeError> {
        let body = body_len(publisher, payload.len());
        let overhead =
            varint::len(topic.0.into()) + varint::len(body as u64) + body - payload.len();
        let entry = overhead + payload.len();
        if entry + self.prefix.len() > self.max {
            return Err(EncodeError::PayloadTooLarge {
                len: payload.len(),
                max: self.max.saturating_sub(overhead + self.prefix.len()),
            });
        }
        if self.buf.len() + entry > self.max {
            return Ok(false);
        }
        varint::put(&mut self.buf, topic.0.into());
        varint::put(&mut self.buf, body as u64);
        put_publisher(&mut self.buf, publisher);
        self.buf.put_slice(payload);
        Ok(true)
    }

    /// Appends a position update on [`TopicAlias::POSITIONS`]. Same return value as
    /// [`push`](Self::push).
    ///
    /// # Errors
    /// [`EncodeError::PayloadTooLarge`] only if the datagram size is absurdly small.
    pub fn push_position(&mut self, update: &PositionUpdate) -> Result<bool, EncodeError> {
        let mut body = [0u8; MAX_POSITION_UPDATE_LEN];
        let mut rest = &mut body[..];
        update.encode(&mut rest);
        let len = MAX_POSITION_UPDATE_LEN - rest.len();
        self.push(TopicAlias::POSITIONS, None, &body[..len])
    }

    /// Takes the packed datagram, or `None` if nothing was pushed since the last take.
    pub fn take(&mut self) -> Option<Bytes> {
        if self.is_empty() {
            return None;
        }
        let out = self.buf.split().freeze();
        self.buf.reserve(self.max);
        self.buf.put_slice(self.prefix);
        Some(out)
    }

    /// Like [`take`](Self::take), as an owned buffer handed over without copying (for APIs
    /// that take a `Vec`). Allocates a fresh buffer for the next datagram.
    pub fn take_vec(&mut self) -> Option<Vec<u8>> {
        if self.is_empty() {
            return None;
        }
        let mut next = BytesMut::with_capacity(self.max);
        next.put_slice(self.prefix);
        Some(Vec::from(std::mem::replace(&mut self.buf, next)))
    }

    /// True if no message is pending.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.buf.len() == self.prefix.len()
    }
}

/// Iterates over the messages of a received datagram. Payloads are zero-copy slices of it.
/// Set `with_publisher` when reading broker-to-dedicated-server datagrams.
/// After the first error, the iterator ends.
#[must_use]
pub fn read_datagram(datagram: Bytes, with_publisher: bool) -> DatagramReader {
    DatagramReader {
        buf: datagram,
        with_publisher,
    }
}

/// Iterator returned by [`read_datagram`].
#[derive(Debug)]
pub struct DatagramReader {
    buf: Bytes,
    with_publisher: bool,
}

impl DatagramReader {
    fn next_entry(&mut self) -> Result<Message, DecodeError> {
        let topic = TopicAlias::decode(&mut self.buf)?;
        // No cap needed: a datagram is bounded by the QUIC max size, and get_len checks availability.
        let len = varint::get_len(&mut self.buf, usize::MAX)?;
        split_body(topic, self.buf.split_to(len), self.with_publisher)
    }
}

impl Iterator for DatagramReader {
    type Item = Result<Message, DecodeError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.buf.is_empty() {
            return None;
        }
        let item = self.next_entry();
        if item.is_err() {
            self.buf.clear();
        }
        Some(item)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_starts_every_datagram_and_counts_in_max() {
        let mut w = DatagramWriter::with_prefix(16, &[9]);
        assert!(w.is_empty());
        assert_eq!(w.take(), None);
        assert!(w.push(TopicAlias(1), None, b"0123456789").unwrap());
        assert!(!w.push(TopicAlias(1), None, b"xyz").unwrap());
        let d = w.take_vec().unwrap();
        assert_eq!((d[0], d.len()), (9, 13));
        assert!(w.push(TopicAlias(2), None, b"ab").unwrap());
        let d = w.take().unwrap();
        assert_eq!(d[0], 9);
        let msgs: Vec<_> = read_datagram(d.slice(1..), false)
            .map(Result::unwrap)
            .collect();
        assert_eq!(
            (msgs[0].topic, &msgs[0].payload[..]),
            (TopicAlias(2), &b"ab"[..])
        );
        assert!(w.push(TopicAlias(1), None, &[0; 14]).is_err());
    }
    use proptest::prelude::*;

    #[test]
    fn packs_until_full_then_asks_for_flush() {
        let mut w = DatagramWriter::new(10);
        assert_eq!(w.push(TopicAlias(1), None, &[0; 4]), Ok(true)); // 6 bytes
        assert_eq!(w.push(TopicAlias(2), None, &[0; 4]), Ok(false)); // would be 12
        let d = w.take().unwrap();
        assert_eq!(d.len(), 6);
        assert!(w.take().is_none());
        assert_eq!(w.push(TopicAlias(2), None, &[0; 4]), Ok(true));
    }

    #[test]
    fn rejects_payload_that_never_fits() {
        let mut w = DatagramWriter::new(10);
        assert_eq!(
            w.push(TopicAlias(1), None, &[0; 9]),
            Err(EncodeError::PayloadTooLarge { len: 9, max: 8 })
        );
        // The publisher id takes room too.
        assert_eq!(
            w.push(TopicAlias(1), Some(ClientId(1)), &[0; 8]),
            Err(EncodeError::PayloadTooLarge { len: 8, max: 7 })
        );
        assert!(w.is_empty());
    }

    #[test]
    fn truncated_datagram_yields_one_error_then_ends() {
        // topic 1, len 5, only 2 bytes of payload
        let mut it = read_datagram(Bytes::from_static(&[1, 5, 0, 0]), false);
        assert_eq!(it.next(), Some(Err(DecodeError::UnexpectedEnd)));
        assert_eq!(it.next(), None);
    }

    #[test]
    fn position_updates_share_datagrams_with_messages() {
        let update = PositionUpdate::Topic {
            topic: TopicAlias(4),
            seq: 9,
            placement: crate::WorldPlacement {
                position: crate::Position {
                    world: 1,
                    x: 1.0,
                    y: 2.0,
                    z: 3.0,
                },
                radius: 5.0,
            },
        };
        let mut w = DatagramWriter::new(1200);
        assert_eq!(w.push(TopicAlias(4), None, b"hi"), Ok(true));
        assert_eq!(w.push_position(&update), Ok(true));
        let msgs: Vec<_> = read_datagram(w.take().unwrap(), false)
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(msgs[1].topic, TopicAlias::POSITIONS);
        assert_eq!(PositionUpdate::decode(msgs[1].payload.clone()), Ok(update));
    }

    proptest! {
        #[test]
        fn roundtrip_across_datagrams(
            with_publisher in any::<bool>(),
            msgs in proptest::collection::vec(
                (any::<u32>(), any::<u32>(), proptest::collection::vec(any::<u8>(), 0..400)), 0..40),
        ) {
            let mut w = DatagramWriter::new(1200);
            let mut datagrams = Vec::new();
            let mut sent = Vec::new();
            for (t, p, payload) in &msgs {
                let publisher = with_publisher.then_some(ClientId(*p));
                if !w.push(TopicAlias(*t), publisher, payload)? {
                    datagrams.push(w.take().unwrap());
                    prop_assert!(w.push(TopicAlias(*t), publisher, payload)?);
                }
                sent.push(Message {
                    topic: TopicAlias(*t),
                    publisher,
                    payload: Bytes::copy_from_slice(payload),
                });
            }
            datagrams.extend(w.take());
            let mut got = Vec::new();
            for d in datagrams {
                prop_assert!(d.len() <= 1200);
                for m in read_datagram(d, with_publisher) {
                    got.push(m?);
                }
            }
            prop_assert_eq!(got, sent);
        }
    }
}
