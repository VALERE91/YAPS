//! Objects: a registered type (fields with a reliability and a level of detail) instantiated
//! as a set of ordinary topics (`P42/Life`...) under a root topic (`P42`) that carries the
//! object's updates.
//!
//! Every message on an object root is a batch: entries
//! `([topic alias: varint][len: varint][payload])*` until the end of the message, one per
//! field. A batch travels as one message on the root, so its fields share its fate: the
//! reliable fields of an update go in one stream frame, the unreliable ones in one datagram,
//! each delivered whole or not at all. Players receive the fields of the levels of detail
//! their distance allows, still as one batch.

use bytes::{Buf, BufMut, Bytes};

use crate::types::{get_str, get_u8, put_str};
use crate::{DecodeError, Reliability, TopicAlias, TopicName, varint};

/// Max levels of detail in an object type.
pub const MAX_LEVELS: usize = 8;
/// Max fields in an object type.
pub const MAX_FIELDS: usize = 64;

/// Broker-assigned object type identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ObjectTypeId(pub u32);

/// One field of an object type: a topic named `<object>/<name>`.
#[derive(Debug, Clone, PartialEq)]
pub struct ObjectField {
    /// One topic name segment (no `/`).
    pub name: String,
    /// Delivery mode.
    pub reliability: Reliability,
    /// Level of detail: index into [`ObjectType::levels`]. Level 0 is seen by everyone in
    /// range of the object.
    pub level: u8,
}

/// A validated object type.
#[derive(Debug, Clone, PartialEq)]
pub struct ObjectType {
    name: TopicName,
    levels: Vec<f32>,
    fields: Vec<ObjectField>,
}

/// Why an object type is invalid.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectTypeError {
    /// No level, more than [`MAX_LEVELS`], or radii not finite, positive and decreasing.
    Levels,
    /// No field, or more than [`MAX_FIELDS`].
    FieldCount,
    /// A field name is not one valid, unique topic segment.
    FieldName,
    /// A field's level does not exist.
    FieldLevel,
}

impl std::fmt::Display for ObjectTypeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Levels => "levels must be 1-8 finite, positive, strictly decreasing radii",
            Self::FieldCount => "an object type has 1-64 fields",
            Self::FieldName => "field names must be unique single topic segments",
            Self::FieldLevel => "field level out of range",
        })
    }
}

impl std::error::Error for ObjectTypeError {}

impl ObjectType {
    /// Validates a type. `levels` are relevancy radii, strictly decreasing: `levels[0]` is the
    /// object's range, each further level a closer one (level of detail by distance).
    ///
    /// # Errors
    /// If a rule above or in [`ObjectTypeError`] is broken.
    pub fn new(
        name: TopicName,
        levels: Vec<f32>,
        fields: Vec<ObjectField>,
    ) -> Result<Self, ObjectTypeError> {
        let radius_ok = |r: &f32| r.is_finite() && *r > 0.0;
        if levels.is_empty()
            || levels.len() > MAX_LEVELS
            || !levels.iter().all(radius_ok)
            || levels.windows(2).any(|w| w[1] >= w[0])
        {
            return Err(ObjectTypeError::Levels);
        }
        if fields.is_empty() || fields.len() > MAX_FIELDS {
            return Err(ObjectTypeError::FieldCount);
        }
        for (i, f) in fields.iter().enumerate() {
            if f.name.contains('/')
                || TopicName::new(f.name.as_str()).is_err()
                || fields[..i].iter().any(|g| g.name == f.name)
            {
                return Err(ObjectTypeError::FieldName);
            }
            if usize::from(f.level) >= levels.len() {
                return Err(ObjectTypeError::FieldLevel);
            }
        }
        Ok(Self {
            name,
            levels,
            fields,
        })
    }

    /// Type name.
    #[must_use]
    pub fn name(&self) -> &TopicName {
        &self.name
    }

    /// Relevancy radius of each level of detail, decreasing.
    #[must_use]
    pub fn levels(&self) -> &[f32] {
        &self.levels
    }

    /// Fields, in the order their topics are created.
    #[must_use]
    pub fn fields(&self) -> &[ObjectField] {
        &self.fields
    }

    pub(crate) fn encode(&self, buf: &mut impl BufMut) {
        put_str(buf, self.name.as_str());
        // At most MAX_LEVELS and MAX_FIELDS: both fit in a byte.
        buf.put_u8(u8::try_from(self.levels.len()).unwrap_or(u8::MAX));
        for r in &self.levels {
            buf.put_f32_le(*r);
        }
        buf.put_u8(u8::try_from(self.fields.len()).unwrap_or(u8::MAX));
        for f in &self.fields {
            put_str(buf, &f.name);
            f.reliability.encode(buf);
            buf.put_u8(f.level);
        }
    }

    pub(crate) fn decode(buf: &mut impl Buf) -> Result<Self, DecodeError> {
        let name = TopicName::decode(buf)?;
        let n = usize::from(get_u8(buf)?).min(MAX_LEVELS + 1);
        let mut levels = Vec::with_capacity(n);
        for _ in 0..n {
            if buf.remaining() < 4 {
                return Err(DecodeError::UnexpectedEnd);
            }
            levels.push(buf.get_f32_le());
        }
        let n = usize::from(get_u8(buf)?).min(MAX_FIELDS + 1);
        let mut fields = Vec::with_capacity(n);
        for _ in 0..n {
            fields.push(ObjectField {
                name: get_str(buf, crate::MAX_TOPIC_LEN)?,
                reliability: Reliability::decode(buf)?,
                level: get_u8(buf)?,
            });
        }
        Self::new(name, levels, fields).map_err(|_| DecodeError::InvalidValue {
            what: "object type",
            value: 0,
        })
    }
}

/// Bytes an entry takes in a batch.
#[must_use]
pub fn batch_entry_len(topic: TopicAlias, payload_len: usize) -> usize {
    varint::len(topic.0.into()) + varint::len(payload_len as u64) + payload_len
}

/// Appends one entry to a batch.
pub fn put_batch_entry(buf: &mut impl BufMut, topic: TopicAlias, payload: &[u8]) {
    varint::put(buf, topic.0.into());
    varint::put(buf, payload.len() as u64);
    buf.put_slice(payload);
}

/// Iterates over a batch's entries; payloads are zero-copy slices of it. After the first
/// error, the iterator ends.
#[must_use]
pub fn read_batch(batch: Bytes) -> BatchReader {
    BatchReader { buf: batch }
}

/// Iterator returned by [`read_batch`].
#[derive(Debug)]
pub struct BatchReader {
    buf: Bytes,
}

impl Iterator for BatchReader {
    type Item = Result<(TopicAlias, Bytes), DecodeError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.buf.is_empty() {
            return None;
        }
        let entry = (|| {
            let topic = TopicAlias(varint::get_u32(&mut self.buf, "topic alias")?);
            let len = usize::try_from(varint::get(&mut self.buf)?)
                .ok()
                .filter(|&l| l <= self.buf.len())
                .ok_or(DecodeError::UnexpectedEnd)?;
            Ok((topic, self.buf.split_to(len)))
        })();
        if entry.is_err() {
            self.buf.clear();
        }
        Some(entry)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn field(name: &str, level: u8) -> ObjectField {
        ObjectField {
            name: name.into(),
            reliability: Reliability::Reliable,
            level,
        }
    }

    #[test]
    fn object_type_rules_and_codec() {
        let n = TopicName::new("Player").unwrap();
        let t = ObjectType::new(
            n.clone(),
            vec![30.0, 12.0],
            vec![field("T", 0), field("Life", 1)],
        )
        .unwrap();
        let mut b = Vec::new();
        t.encode(&mut b);
        assert_eq!(ObjectType::decode(&mut &b[..]).unwrap(), t);
        let bad = |levels: Vec<f32>, fields| ObjectType::new(n.clone(), levels, fields).err();
        assert_eq!(
            bad(vec![], vec![field("a", 0)]),
            Some(ObjectTypeError::Levels)
        );
        assert_eq!(
            bad(vec![10.0, 10.0], vec![field("a", 0)]),
            Some(ObjectTypeError::Levels)
        );
        assert_eq!(
            bad(vec![f32::NAN], vec![field("a", 0)]),
            Some(ObjectTypeError::Levels)
        );
        assert_eq!(bad(vec![10.0], vec![]), Some(ObjectTypeError::FieldCount));
        assert_eq!(
            bad(vec![10.0], vec![field("a/b", 0)]),
            Some(ObjectTypeError::FieldName)
        );
        assert_eq!(
            bad(vec![10.0], vec![field("a", 0), field("a", 0)]),
            Some(ObjectTypeError::FieldName)
        );
        assert_eq!(
            bad(vec![10.0], vec![field("a", 1)]),
            Some(ObjectTypeError::FieldLevel)
        );
    }

    #[test]
    fn round_trip_and_truncation() {
        let mut b = Vec::new();
        put_batch_entry(&mut b, TopicAlias(7), b"spawn");
        put_batch_entry(&mut b, TopicAlias(300), b"");
        put_batch_entry(&mut b, TopicAlias(9), &[1; 200]);
        assert_eq!(
            b.len(),
            batch_entry_len(TopicAlias(7), 5)
                + batch_entry_len(TopicAlias(300), 0)
                + batch_entry_len(TopicAlias(9), 200)
        );
        let got: Vec<_> = read_batch(Bytes::from(b.clone()))
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(got.len(), 3);
        assert_eq!(got[0], (TopicAlias(7), Bytes::from_static(b"spawn")));
        assert_eq!(got[1].0, TopicAlias(300));
        assert_eq!(got[2].1.len(), 200);
        b.pop();
        let mut r = read_batch(Bytes::from(b));
        assert!(r.next().unwrap().is_ok());
        assert!(r.next().unwrap().is_ok());
        assert!(r.next().unwrap().is_err());
        assert!(r.next().is_none());
    }
}
