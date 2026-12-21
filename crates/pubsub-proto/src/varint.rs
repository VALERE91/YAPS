//! QUIC variable-length integers (RFC 9000 §16): the two high bits of the first byte give the
//! total length (1, 2, 4 or 8 bytes), so decoding needs no loop. Values up to 2^62 - 1.

use bytes::{Buf, BufMut};

use crate::DecodeError;

/// Largest encodable value.
pub const MAX: u64 = (1 << 62) - 1;

/// Number of bytes `v` takes when encoded minimally.
///
/// # Panics
/// If `v > MAX`.
#[must_use]
pub const fn len(v: u64) -> usize {
    if v < 1 << 6 {
        1
    } else if v < 1 << 14 {
        2
    } else if v < 1 << 30 {
        4
    } else {
        assert!(v <= MAX, "varint overflow");
        8
    }
}

/// Encodes `v` minimally.
///
/// # Panics
/// If `v > MAX`. Every value we encode comes from a `u32`, a length or a capped field.
pub fn put(buf: &mut impl BufMut, v: u64) {
    // The casts truncate on purpose: the length check above guarantees `v` fits.
    #[allow(clippy::cast_possible_truncation)]
    match len(v) {
        1 => buf.put_u8(v as u8),
        2 => buf.put_u16(0x4000 | v as u16),
        4 => buf.put_u32(0x8000_0000 | v as u32),
        _ => buf.put_u64(0xc000_0000_0000_0000 | v),
    }
}

/// Encodes `v` in exactly 4 bytes (non-minimal encodings are legal). Used to back-patch frame
/// lengths without knowing them up front.
///
/// # Panics
/// If `v >= 2^30`.
pub(crate) fn put_4(buf: &mut [u8], v: usize) {
    assert!(v < 1 << 30, "varint does not fit in 4 bytes");
    #[allow(clippy::cast_possible_truncation)]
    buf.copy_from_slice(&(0x8000_0000 | v as u32).to_be_bytes());
}

/// Decodes one varint, accepting non-minimal encodings.
///
/// # Errors
/// [`DecodeError::UnexpectedEnd`] if `buf` is too short.
pub fn get(buf: &mut impl Buf) -> Result<u64, DecodeError> {
    if !buf.has_remaining() {
        return Err(DecodeError::UnexpectedEnd);
    }
    let first = buf.chunk()[0];
    let n = 1usize << (first >> 6);
    if buf.remaining() < n {
        return Err(DecodeError::UnexpectedEnd);
    }
    Ok(match n {
        1 => u64::from(buf.get_u8()),
        2 => u64::from(buf.get_u16() & 0x3fff),
        4 => u64::from(buf.get_u32() & 0x3fff_ffff),
        _ => buf.get_u64() & MAX,
    })
}

/// Decodes a varint that must fit in a `u32`.
pub(crate) fn get_u32(buf: &mut impl Buf, what: &'static str) -> Result<u32, DecodeError> {
    let v = get(buf)?;
    u32::try_from(v).map_err(|_| DecodeError::InvalidValue { what, value: v })
}

/// Decodes a length prefix and checks it against `max` (before anything is allocated) and
/// against the bytes actually available.
pub(crate) fn get_len(buf: &mut impl Buf, max: usize) -> Result<usize, DecodeError> {
    let v = get(buf)?;
    let len = usize::try_from(v)
        .ok()
        .filter(|&l| l <= max)
        .ok_or(DecodeError::TooLarge { len: v, max })?;
    if buf.remaining() < len {
        return Err(DecodeError::UnexpectedEnd);
    }
    Ok(len)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn rfc9000_examples() {
        let cases: [(&[u8], u64); 4] = [
            (
                &[0xc2, 0x19, 0x7c, 0x5e, 0xff, 0x14, 0xe8, 0x8c],
                151_288_809_941_952_652,
            ),
            (&[0x9d, 0x7f, 0x3e, 0x7d], 494_878_333),
            (&[0x7b, 0xbd], 15_293),
            (&[0x25], 37),
        ];
        for (bytes, v) in cases {
            assert_eq!(get(&mut &bytes[..]), Ok(v));
            let mut out = Vec::new();
            put(&mut out, v);
            assert_eq!(out, bytes);
        }
        // Non-minimal encoding of 37 is accepted.
        assert_eq!(get(&mut &[0x40, 0x25][..]), Ok(37));
    }

    #[test]
    fn truncated_input() {
        assert_eq!(get(&mut &[][..]), Err(DecodeError::UnexpectedEnd));
        assert_eq!(get(&mut &[0x9d, 0x7f][..]), Err(DecodeError::UnexpectedEnd));
    }

    #[test]
    fn len_cap_checked_before_availability() {
        let mut b = Vec::new();
        put(&mut b, 1 << 40);
        assert!(matches!(
            get_len(&mut &b[..], 1024),
            Err(DecodeError::TooLarge { .. })
        ));
    }

    proptest! {
        #[test]
        fn roundtrip(v in 0..=MAX) {
            let mut b = Vec::new();
            put(&mut b, v);
            prop_assert_eq!(b.len(), len(v));
            prop_assert_eq!(get(&mut &b[..]), Ok(v));
        }
    }
}
