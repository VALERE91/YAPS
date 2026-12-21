//! Incremental readers for length-prefixed frames on QUIC streams. Bytes arrive in arbitrary
//! chunks; these readers buffer them and hand out complete frames as zero-copy [`Bytes`].

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::types::{body_len, put_publisher, split_body};
use crate::{ClientId, DecodeError, Message, TopicAlias, varint};

/// Reads `[len: varint][len bytes]` frames from a byte stream.
#[derive(Debug)]
pub struct FrameReader {
    buf: BytesMut,
    max_len: usize,
}

/// Decodes a varint from the front of `buf` without consuming it.
/// `Ok(None)` means more bytes are needed. Returns `(value, encoded length)`.
fn peek_varint(buf: &[u8]) -> Option<(u64, usize)> {
    let n = 1usize << (buf.first()? >> 6);
    let mut b = buf.get(..n)?;
    // Cannot fail: `b` holds exactly the `n` bytes the prefix announced.
    varint::get(&mut b).ok().map(|v| (v, n))
}

impl FrameReader {
    /// Creates a reader that rejects frames longer than `max_len`.
    #[must_use]
    pub fn new(max_len: usize) -> Self {
        Self {
            buf: BytesMut::new(),
            max_len,
        }
    }

    /// Appends received bytes.
    pub fn push(&mut self, data: &[u8]) {
        self.buf.extend_from_slice(data);
    }

    /// Direct access to the receive buffer, so a transport can read into it without an extra
    /// copy (e.g. quinn's `RecvStream::read_buf`). Only append to it.
    pub fn buffer_mut(&mut self) -> &mut BytesMut {
        &mut self.buf
    }

    /// Returns the next complete frame body, or `Ok(None)` if more bytes are needed.
    ///
    /// # Errors
    /// [`DecodeError::TooLarge`] as soon as a length prefix exceeds the limit, without waiting
    /// for (or buffering) the body.
    pub fn next_frame(&mut self) -> Result<Option<Bytes>, DecodeError> {
        let Some((len, hdr)) = peek_varint(&self.buf) else {
            return Ok(None);
        };
        let len = usize::try_from(len)
            .ok()
            .filter(|&l| l <= self.max_len)
            .ok_or(DecodeError::TooLarge {
                len,
                max: self.max_len,
            })?;
        if self.buf.len() < hdr + len {
            self.buf.reserve(hdr + len - self.buf.len());
            return Ok(None);
        }
        self.buf.advance(hdr);
        Ok(Some(self.buf.split_to(len).freeze()))
    }

    /// Bytes buffered but not yet returned as a frame. Non-zero at end of stream means the
    /// peer closed mid-frame.
    #[must_use]
    pub fn buffered(&self) -> usize {
        self.buf.len()
    }
}

/// Reads a reliable topic stream: `[topic alias: varint]`, then frames
/// `[len: varint][publisher: varint, only toward dedicated servers][payload]`.
/// A shared stream starts with alias 0 instead and names the topic in every frame:
/// `[len: varint][topic alias: varint][publisher][payload]`.
#[derive(Debug)]
pub struct TopicStreamReader {
    frames: FrameReader,
    /// The stream's topic once the header is read; [`TopicAlias::POSITIONS`] for a shared one.
    topic: Option<TopicAlias>,
    with_publisher: bool,
}

impl TopicStreamReader {
    /// Creates a reader that rejects payloads longer than `max_payload_len`. Set
    /// `with_publisher` when reading broker-to-dedicated-server streams.
    #[must_use]
    pub fn new(max_payload_len: usize, with_publisher: bool) -> Self {
        // The frame also holds the publisher varint (8 bytes for u32 values >= 2^30), and the
        // topic on shared streams.
        let id = varint::len(u32::MAX.into());
        let extra = id + if with_publisher { id } else { 0 };
        Self {
            frames: FrameReader::new(max_payload_len + extra),
            topic: None,
            with_publisher,
        }
    }

    /// Appends received bytes.
    pub fn push(&mut self, data: &[u8]) {
        self.frames.push(data);
    }

    /// See [`FrameReader::buffer_mut`].
    pub fn buffer_mut(&mut self) -> &mut BytesMut {
        self.frames.buffer_mut()
    }

    /// The stream's topic, once its header has been read (`None` on a shared stream).
    #[must_use]
    pub fn topic(&self) -> Option<TopicAlias> {
        self.topic.filter(|&t| t != TopicAlias::POSITIONS)
    }

    /// Returns the next complete message, or `Ok(None)` if more bytes are needed.
    ///
    /// # Errors
    /// If the header is not a valid alias, a payload exceeds the limit, or a publisher id is
    /// malformed.
    pub fn next_message(&mut self) -> Result<Option<Message>, DecodeError> {
        let topic = if let Some(t) = self.topic {
            t
        } else {
            let Some((v, n)) = peek_varint(&self.frames.buf) else {
                return Ok(None);
            };
            // Alias 0 (the datagram-only position channel) marks a shared stream.
            let t = u32::try_from(v)
                .ok()
                .map(TopicAlias)
                .ok_or(DecodeError::InvalidValue {
                    what: "topic alias",
                    value: v,
                })?;
            self.frames.buf.advance(n);
            *self.topic.insert(t)
        };
        let Some(mut body) = self.frames.next_frame()? else {
            return Ok(None);
        };
        let topic = if topic == TopicAlias::POSITIONS {
            match varint::get_u32(&mut body, "topic alias")? {
                0 => {
                    return Err(DecodeError::InvalidValue {
                        what: "topic alias",
                        value: 0,
                    });
                }
                t => TopicAlias(t),
            }
        } else {
            topic
        };
        split_body(topic, body, self.with_publisher).map(Some)
    }

    /// See [`FrameReader::buffered`].
    #[must_use]
    pub fn buffered(&self) -> usize {
        self.frames.buffered()
    }
}

/// Writes the header that opens a reliable topic stream.
pub fn put_stream_header(buf: &mut impl BufMut, topic: TopicAlias) {
    varint::put(buf, topic.0.into());
}

/// Writes the header that opens a shared stream (every topic on one stream: per-connection
/// isolation, like a single GNS lane).
pub fn put_shared_stream_header(buf: &mut impl BufMut) {
    varint::put(buf, TopicAlias::POSITIONS.0.into());
}

/// Writes the header of one frame on a shared stream; send the payload after it.
pub fn put_shared_frame_header(
    buf: &mut impl BufMut,
    topic: TopicAlias,
    publisher: Option<ClientId>,
    payload_len: usize,
) {
    let len = varint::len(topic.0.into()) + body_len(publisher, payload_len);
    varint::put(buf, len as u64);
    varint::put(buf, topic.0.into());
    put_publisher(buf, publisher);
}

/// Writes the header of one stream frame (length, then the publisher when sending to a
/// dedicated server). Send it followed by the payload itself (e.g. with quinn's
/// `write_chunks`), so the payload is never copied.
pub fn put_frame_header(buf: &mut impl BufMut, publisher: Option<ClientId>, payload_len: usize) {
    varint::put(buf, body_len(publisher, payload_len) as u64);
    put_publisher(buf, publisher);
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn stream_bytes(topic: u32, publisher: Option<ClientId>, payloads: &[Vec<u8>]) -> Vec<u8> {
        let mut out = Vec::new();
        put_stream_header(&mut out, TopicAlias(topic));
        for p in payloads {
            put_frame_header(&mut out, publisher, p.len());
            out.extend_from_slice(p);
        }
        out
    }

    fn msg(topic: u32, publisher: Option<ClientId>, payload: &'static [u8]) -> Message {
        Message {
            topic: TopicAlias(topic),
            publisher,
            payload: Bytes::from_static(payload),
        }
    }

    #[test]
    fn rejects_oversized_frame_before_body_arrives() {
        let mut r = FrameReader::new(10);
        let mut hdr = Vec::new();
        varint::put(&mut hdr, 1_000_000);
        r.push(&hdr);
        assert_eq!(
            r.next_frame(),
            Err(DecodeError::TooLarge {
                len: 1_000_000,
                max: 10
            })
        );
    }

    #[test]
    fn empty_frames_are_allowed() {
        let mut r = TopicStreamReader::new(10, false);
        r.push(&stream_bytes(3, None, &[vec![], vec![1]]));
        assert_eq!(r.next_message(), Ok(Some(msg(3, None, &[]))));
        assert_eq!(r.next_message(), Ok(Some(msg(3, None, &[1]))));
        assert_eq!(r.next_message(), Ok(None));
        assert_eq!(r.buffered(), 0);
    }

    #[test]
    fn publisher_is_carried_and_cap_still_applies_to_payload() {
        let p = Some(ClientId(70_000)); // 4-byte varint
        let mut r = TopicStreamReader::new(10, true);
        r.push(&stream_bytes(3, p, &[vec![7; 10]]));
        let m = r.next_message().unwrap().unwrap();
        assert_eq!((m.publisher, m.payload.len()), (p, 10));
    }

    #[test]
    fn shared_stream_names_the_topic_in_each_frame() {
        let mut b = Vec::new();
        put_shared_stream_header(&mut b);
        for (t, p) in [(3u32, &b"ab"[..]), (900, b""), (3, b"c")] {
            put_shared_frame_header(&mut b, TopicAlias(t), Some(ClientId(7)), p.len());
            b.extend_from_slice(p);
        }
        let mut r = TopicStreamReader::new(10, true);
        r.push(&b);
        let got: Vec<_> = std::iter::from_fn(|| r.next_message().unwrap()).collect();
        assert_eq!(r.topic(), None);
        assert_eq!(
            got,
            [
                msg(3, Some(ClientId(7)), b"ab"),
                msg(900, Some(ClientId(7)), b""),
                msg(3, Some(ClientId(7)), b"c")
            ]
        );
        // Alias 0 inside a shared stream is invalid.
        let mut r = TopicStreamReader::new(10, false);
        r.push(&[0, 1, 0]);
        assert!(r.next_message().is_err());
    }

    proptest! {
        /// Any chunking of the stream yields the same messages.
        #[test]
        fn chunking_is_transparent(
            topic in any::<u32>(),
            publisher in proptest::option::of(any::<u32>().prop_map(ClientId)),
            payloads in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..300), 0..20),
            chunk in 1usize..64,
        ) {
            let bytes = stream_bytes(topic, publisher, &payloads);
            let mut r = TopicStreamReader::new(300, publisher.is_some());
            let mut got = Vec::new();
            for c in bytes.chunks(chunk) {
                r.push(c);
                while let Some(m) = r.next_message()? {
                    prop_assert_eq!(m.topic, TopicAlias(topic));
                    prop_assert_eq!(m.publisher, publisher);
                    got.push(m.payload.to_vec());
                }
            }
            prop_assert_eq!(got, payloads);
            prop_assert_eq!(r.buffered(), 0);
        }
    }
}
