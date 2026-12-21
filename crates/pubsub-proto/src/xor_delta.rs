//! Schema-free delta for unreliable topics: the broker XORs each payload against the previous
//! one on the same topic and run-length codes the zeros, knowing nothing about the payload.
//! It encodes once per topic, not once per subscriber.
//!
//! Frame: `[kind: u8][seq: u8][body]`. A keyframe (kind 0) carries the payload. A delta (kind 1)
//! carries `[len: varint]([zeros: varint][literals: varint][xor bytes])*` against the payload of
//! frame `seq - 1`; trailing zeros are omitted. A receiver that missed the previous frame drops
//! deltas until the next keyframe, at most `keyframe_every` frames later.

use bytes::{BufMut, Bytes, BytesMut};

use crate::varint;

const KEY: u8 = 0;
const DELTA: u8 = 1;
/// Max decoded payload: a delta comes in one datagram, so anything larger is malformed.
const MAX_LEN: u64 = 1 << 16;

/// Per-topic encoder, on the broker.
#[derive(Debug, Default)]
pub struct XorEncoder {
    prev: Option<Bytes>,
    seq: u8,
    since_key: u32,
}

impl XorEncoder {
    /// Encodes the next payload: a keyframe every `keyframe_every` frames (and the first), a
    /// delta against the previous payload otherwise, unless the delta is not smaller.
    pub fn encode(&mut self, payload: Bytes, keyframe_every: u32) -> Bytes {
        self.seq = self.seq.wrapping_add(1);
        let out = match &self.prev {
            Some(prev) if self.since_key + 1 < keyframe_every => {
                let d = delta(self.seq, prev, &payload);
                if d.len() < 2 + payload.len() {
                    self.since_key += 1;
                    d
                } else {
                    key(self.seq, &payload)
                }
            }
            _ => {
                self.since_key = 0;
                key(self.seq, &payload)
            }
        };
        self.prev = Some(payload);
        out
    }

    /// The last payload as a keyframe with its own sequence number, for a new subscriber: the
    /// next delta then applies to it. `None` before the first payload.
    #[must_use]
    pub fn current_key(&self) -> Option<Bytes> {
        self.prev.as_ref().map(|p| key(self.seq, p))
    }
}

fn key(seq: u8, payload: &[u8]) -> Bytes {
    let mut b = BytesMut::with_capacity(2 + payload.len());
    b.put_u8(KEY);
    b.put_u8(seq);
    b.put_slice(payload);
    b.freeze()
}

fn delta(seq: u8, prev: &[u8], next: &[u8]) -> Bytes {
    let x = |i: usize| next[i] ^ prev.get(i).copied().unwrap_or(0);
    let mut b = BytesMut::with_capacity(4 + next.len());
    b.put_u8(DELTA);
    b.put_u8(seq);
    varint::put(&mut b, next.len() as u64);
    let mut i = 0;
    while i < next.len() {
        let start = i;
        while i < next.len() && x(i) == 0 {
            i += 1;
        }
        if i == next.len() {
            break;
        }
        let zeros = i - start;
        let lit = i;
        // A literal run ends at two zeros in a row: one zero costs less inline than a new op.
        while i < next.len() && (x(i) != 0 || (i + 1 < next.len() && x(i + 1) != 0)) {
            i += 1;
        }
        varint::put(&mut b, zeros as u64);
        varint::put(&mut b, (i - lit) as u64);
        b.extend((lit..i).map(x));
    }
    b.freeze()
}

/// Per-topic decoder, on the client.
#[derive(Debug, Default)]
pub struct XorDecoder {
    last: Option<(u8, Bytes)>,
}

impl XorDecoder {
    /// Decodes one frame. `None` if it is malformed, or a delta whose base this decoder does
    /// not hold (lost, reordered, or before the first keyframe): wait for the next keyframe.
    pub fn decode(&mut self, frame: &[u8]) -> Option<Bytes> {
        let (&kind, rest) = frame.split_first()?;
        let (&seq, mut body) = rest.split_first()?;
        let payload = match kind {
            KEY => Bytes::copy_from_slice(body),
            DELTA => {
                let (base_seq, base) = self.last.as_ref()?;
                if seq != base_seq.wrapping_add(1) {
                    return None;
                }
                apply(base, &mut body)?
            }
            _ => return None,
        };
        self.last = Some((seq, payload.clone()));
        Some(payload)
    }
}

fn apply(base: &[u8], body: &mut &[u8]) -> Option<Bytes> {
    let len = varint::get(body).ok().filter(|&l| l <= MAX_LEN)?;
    let len = usize::try_from(len).ok()?;
    let mut out = vec![0u8; len];
    let n = base.len().min(len);
    out[..n].copy_from_slice(&base[..n]);
    let mut i = 0usize;
    while !body.is_empty() {
        let zeros = usize::try_from(varint::get(body).ok()?).ok()?;
        let lit = usize::try_from(varint::get(body).ok()?).ok()?;
        i = i.checked_add(zeros)?;
        let end = i.checked_add(lit).filter(|&e| e <= len)?;
        if body.len() < lit {
            return None;
        }
        let (xs, rest) = body.split_at(lit);
        for (o, x) in out[i..end].iter_mut().zip(xs) {
            *o ^= x;
        }
        *body = rest;
        i = end;
    }
    Some(out.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state(tick: u32, x: f32) -> Bytes {
        let mut b = tick.to_le_bytes().to_vec();
        b.extend_from_slice(&tick.to_le_bytes());
        b.extend_from_slice(&x.to_le_bytes());
        b.extend_from_slice(&7.5f32.to_le_bytes());
        b.extend_from_slice(&[1, 2, 0]);
        b.into()
    }

    #[test]
    fn round_trip_and_size() {
        let (mut enc, mut dec) = (XorEncoder::default(), XorDecoder::default());
        for t in 0..20u16 {
            let p = state(u32::from(t), f32::from(t) * 0.1);
            let f = enc.encode(p.clone(), 10);
            assert_eq!(f[0], if t % 10 == 0 { KEY } else { DELTA });
            if f[0] == DELTA {
                assert!(f.len() < p.len(), "delta {} >= raw {}", f.len(), p.len());
            }
            assert_eq!(dec.decode(&f), Some(p));
        }
    }

    #[test]
    fn length_changes() {
        let (mut enc, mut dec) = (XorEncoder::default(), XorDecoder::default());
        for p in [&b"abcdef"[..], b"abcdefghij", b"ab", b"", b"xbz"] {
            let p = Bytes::from_static(p);
            assert_eq!(dec.decode(&enc.encode(p.clone(), 100)), Some(p));
        }
    }

    #[test]
    fn lost_base_waits_for_keyframe() {
        let (mut enc, mut dec) = (XorEncoder::default(), XorDecoder::default());
        assert!(dec.decode(&enc.encode(state(0, 0.0), 5)).is_some());
        let _lost = enc.encode(state(1, 1.0), 5);
        for t in 2..5 {
            assert_eq!(dec.decode(&enc.encode(state(t, 2.0), 5)), None);
        }
        let p = state(5, 3.0);
        assert_eq!(dec.decode(&enc.encode(p.clone(), 5)), Some(p));
        let p = state(6, 4.0);
        assert_eq!(dec.decode(&enc.encode(p.clone(), 5)), Some(p));
    }

    #[test]
    fn late_joiner_uses_current_key() {
        let mut enc = XorEncoder::default();
        for t in 0..3 {
            enc.encode(state(t, 0.0), 30);
        }
        let mut dec = XorDecoder::default();
        assert_eq!(dec.decode(&enc.current_key().unwrap()), Some(state(2, 0.0)));
        let p = state(3, 1.0);
        assert_eq!(dec.decode(&enc.encode(p.clone(), 30)), Some(p));
    }

    #[test]
    fn malformed_is_rejected() {
        let mut dec = XorDecoder::default();
        assert!(dec.decode(&[KEY, 0, 1, 2, 3]).is_some());
        // Literal run past the declared length.
        assert_eq!(dec.decode(&[DELTA, 1, 2, 0, 5, 1, 1, 1, 1, 1]), None);
        assert_eq!(dec.decode(&[9, 1]), None);
        assert_eq!(dec.decode(&[DELTA]), None);
    }
}
