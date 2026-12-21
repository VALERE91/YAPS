//! Decode errors. Every variant means the peer sent malformed or oversized data, which the
//! transport should treat as a protocol violation and close the connection.

/// Why a byte sequence could not be decoded.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    /// The input ended in the middle of a value.
    #[error("unexpected end of input")]
    UnexpectedEnd,
    /// A declared length exceeds the configured cap. Checked before any allocation.
    #[error("length {len} exceeds limit {max}")]
    TooLarge {
        /// Declared length.
        len: u64,
        /// Configured maximum.
        max: usize,
    },
    /// Unknown control message type id.
    #[error("unknown message type {0}")]
    UnknownMessageType(u64),
    /// An enum discriminant (role, reliability, option flag) is out of range.
    #[error("invalid {what} value {value}")]
    InvalidValue {
        /// Field name.
        what: &'static str,
        /// Received value.
        value: u64,
    },
    /// A string is not valid UTF-8.
    #[error("invalid utf-8")]
    InvalidUtf8,
    /// A topic name or filter violates the naming rules.
    #[error("invalid topic: {0}")]
    InvalidTopic(#[from] TopicError),
    /// A float is NaN/infinite, or a radius is not strictly positive.
    #[error("invalid {0}")]
    InvalidFloat(&'static str),
    /// A control frame body has bytes left after the message.
    #[error("{0} trailing bytes after message")]
    TrailingBytes(usize),
}

/// Why a topic name or filter is invalid.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TopicError {
    /// Empty string.
    #[error("empty")]
    Empty,
    /// Longer than [`crate::MAX_TOPIC_LEN`] bytes.
    #[error("longer than {} bytes", crate::MAX_TOPIC_LEN)]
    TooLong,
    /// Contains an empty segment (`a//b`, leading or trailing `/`).
    #[error("empty segment")]
    EmptySegment,
    /// `+` or `#` used in a topic name, or not as a whole segment in a filter.
    #[error("misplaced wildcard")]
    MisplacedWildcard,
    /// `#` is not the last segment of a filter.
    #[error("`#` must be the last segment")]
    HashNotLast,
}

/// Why a message could not be encoded.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EncodeError {
    /// The payload does not fit (datagram size, or a configured limit).
    #[error("payload of {len} bytes exceeds limit {max}")]
    PayloadTooLarge {
        /// Payload length.
        len: usize,
        /// Maximum allowed.
        max: usize,
    },
}
