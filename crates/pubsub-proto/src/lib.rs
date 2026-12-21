//! Sans-IO wire protocol for the gaming PubSub: framing, codec and session state machines.
//!
//! This crate performs no I/O and depends on no async runtime. It turns bytes into messages and
//! messages into bytes; transports (quinn) live in `pubsub-server` and `pubsub-client`.
//!
//! Three channels per connection:
//! - **Control**: one bidirectional stream of [`ClientMessage`] / [`ServerMessage`] frames,
//!   read with a [`FrameReader`] and interpreted by a [`ServerSession`] / [`ClientSession`].
//! - **Reliable topics**: one uni stream per (peer, topic), read with a [`TopicStreamReader`];
//!   or one shared stream carrying every topic (per-connection isolation, see
//!   [`put_shared_stream_header`]).
//! - **Objects**: a registered [`ObjectType`] instantiated as topics under a root whose
//!   messages are batches of field updates ([`read_batch`]), sharing one stream frame or one
//!   datagram.
//! - **Unreliable topics**: datagrams packed with a [`DatagramWriter`], read with
//!   [`read_datagram`]. Alias [`TopicAlias::POSITIONS`] (0) is reserved for
//!   [`PositionUpdate`]s from dedicated servers (latest wins, see [`LatestWins`]).
//!
//! Data sent by the broker to dedicated servers carries the publisher's [`ClientId`]; data to
//! players and from any client does not.

mod control;
mod datagram;
mod error;
mod frame;
mod object;
mod positions;
mod session;
mod types;
pub mod varint;
mod xor_delta;

pub use control::{ClientMessage, ErrorCode, MAX_REASON_LEN, Request, RequestId, ServerMessage};
pub use datagram::{DatagramReader, DatagramWriter, read_datagram};
pub use error::{DecodeError, EncodeError, TopicError};
pub use frame::{
    FrameReader, TopicStreamReader, put_frame_header, put_shared_frame_header,
    put_shared_stream_header, put_stream_header,
};
pub use object::{
    BatchReader, MAX_FIELDS, MAX_LEVELS, ObjectField, ObjectType, ObjectTypeError, ObjectTypeId,
    batch_entry_len, put_batch_entry, read_batch,
};
pub use positions::{
    Entity, LatestWins, MAX_POSITION_UPDATE_LEN, PositionSeq, PositionUpdate, seq_newer,
};
pub use session::{ClientSession, Event, Input, ServerSession, SessionError, TopicInfo};
pub use types::{
    ClientId, MAX_TOPIC_LEN, Message, Placement, Position, Reliability, Role, TopicAlias,
    TopicFilter, TopicName, WorldPlacement,
};
pub use xor_delta::{XorDecoder, XorEncoder};

/// Protocol version carried in the handshake. Peers with a different version are rejected.
pub const PROTOCOL_VERSION: u16 = 3;

/// TLS ALPN identifier negotiated by QUIC connections.
pub const ALPN: &[u8] = b"pubsub/1";

/// Size caps enforced while decoding, so a peer cannot make us allocate arbitrary memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Max reliable message payload, in bytes. Default 1 MiB.
    pub max_payload_len: usize,
    /// Max handshake token, in bytes. Default 1 KiB.
    pub max_token_len: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_payload_len: 1 << 20,
            max_token_len: 1 << 10,
        }
    }
}

impl Limits {
    /// Max control frame body. Every control message is a few varints plus at most one topic
    /// name or one token, so this follows from the token cap.
    #[must_use]
    pub fn max_control_frame_len(&self) -> usize {
        self.max_token_len + 512
    }
}
