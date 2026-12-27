//! ChaCha20-Poly1305 (RFC 8439). Only the handshake uses it, for about a kilobyte, so it is
//! written to be plain and to take the same time for all secrets, not to be fast.
use std::hint::black_box;
use velark_sys::Zeroizing;

pub const TAG: usize = 16;

fn quarter(s: &mut [u32; 16], [a, b, c, d]: [usize; 4]) {
    for (r1, r2) in [(16, 12), (8, 7)] {
        s[a] = s[a].wrapping_add(s[b]);
        s[d] = (s[d] ^ s[a]).rotate_left(r1);
        s[c] = s[c].wrapping_add(s[d]);
        s[b] = (s[b] ^ s[c]).rotate_left(r2);
    }
}
fn block(key: &[u8; 32], counter: u32, nonce: &[u8; 12]) -> Zeroizing<[u8; 64]> {
    let mut start = Zeroizing::new([0u32; 16]);
    start[..4].copy_from_slice(&[0x61707865, 0x3320646e, 0x79622d32, 0x6b206574]);
    start[12] = counter;
    let words = key.as_chunks::<4>().0.iter();
    for (s, b) in start[4..12].iter_mut().zip(words) {
        *s = u32::from_le_bytes(*b);
    }
    for (s, b) in start[13..].iter_mut().zip(nonce.as_chunks::<4>().0) {
        *s = u32::from_le_bytes(*b);
    }
    let mut s = start.clone();
    for _ in 0..10 {
        for i in 0..4 {
            quarter(&mut s, [i, 4 + i, 8 + i, 12 + i]);
        }
        for i in 0..4 {
            quarter(
                &mut s,
                [i, 4 + (i + 1) % 4, 8 + (i + 2) % 4, 12 + (i + 3) % 4],
            );
        }
    }
    let mut out = Zeroizing::new([0; 64]);
    for (o, (a, b)) in (out.as_chunks_mut::<4>().0.iter_mut()).zip(s.iter().zip(start.iter())) {
        *o = a.wrapping_add(*b).to_le_bytes();
    }
    out
}
fn apply(key: &[u8; 32], nonce: &[u8; 12], data: &mut [u8]) {
    for (i, chunk) in data.chunks_mut(64).enumerate() {
        // Block 0 is the key of the authenticator.
        let stream = block(key, i as u32 + 1, nonce);
        chunk
            .iter_mut()
            .zip(stream.iter())
            .for_each(|(d, s)| *d ^= s);
    }
}

/// Poly1305 with limbs of 44, 44 and 42 bits. All input comes in whole blocks here.
struct Poly {
    r: Zeroizing<[u64; 3]>,
    h: Zeroizing<[u64; 3]>,
    pad: Zeroizing<[u64; 2]>,
}
const M44: u64 = (1 << 44) - 1;
const M42: u64 = (1 << 42) - 1;

fn halves(b: &[u8; 16]) -> [u64; 2] {
    let n = u128::from_le_bytes(*b);
    [n as u64, (n >> 64) as u64]
}
fn limbs([a, b]: [u64; 2]) -> [u64; 3] {
    [a & M44, (a >> 44 | b << 20) & M44, b >> 24]
}
impl Poly {
    fn new(key: &[u8; 64]) -> Self {
        let parts = key.as_chunks::<16>().0;
        let r = u128::from_le_bytes(parts[0]) & 0x0ffffffc_0ffffffc_0ffffffc_0fffffff;
        Self {
            r: Zeroizing::new(limbs([r as u64, (r >> 64) as u64])),
            h: Zeroizing::new([0; 3]),
            pad: Zeroizing::new(halves(&parts[1])),
        }
    }
    fn block(&mut self, b: &[u8; 16]) {
        let m = limbs(halves(b));
        let [r0, r1, r2] = self.r.map(u128::from);
        // 2^132 is 20 in this field.
        let (s1, s2) = (r1 * 20, r2 * 20);
        let h = [
            self.h[0] + m[0],
            self.h[1] + m[1],
            self.h[2] + m[2] + (1 << 40),
        ];
        let [h0, h1, h2] = h.map(u128::from);
        let d0 = h0 * r0 + h1 * s2 + h2 * s1;
        let d1 = h0 * r1 + h1 * r0 + h2 * s2 + (d0 >> 44);
        let d2 = h0 * r2 + h1 * r1 + h2 * r0 + (d1 >> 44);
        let low = (d0 as u64 & M44) + (d2 >> 42) as u64 * 5;
        *self.h = [low & M44, (d1 as u64 & M44) + (low >> 44), d2 as u64 & M42];
    }
    /// Data followed by zeros up to a whole block.
    fn padded(&mut self, data: &[u8]) {
        for chunk in data.chunks(16) {
            let mut b = [0; 16];
            b[..chunk.len()].copy_from_slice(chunk);
            self.block(&b);
        }
    }
    fn finish(self) -> [u8; TAG] {
        let [mut h0, mut h1, mut h2] = *self.h;
        for _ in 0..2 {
            h2 += h1 >> 44;
            h1 &= M44;
            h0 += (h2 >> 42) * 5;
            h2 &= M42;
            h1 += h0 >> 44;
            h0 &= M44;
        }
        h2 += h1 >> 44;
        h1 &= M44;
        // Subtract the prime 2^130 - 5 if that does not go below zero.
        let g0 = h0 + 5;
        let g1 = h1 + (g0 >> 44);
        let g2 = (h2 + (g1 >> 44)).wrapping_sub(1 << 42);
        let keep = black_box((g2 >> 63).wrapping_neg());
        let pick = |h: u64, g: u64, m: u64| (h & keep) | (g & m & !keep);
        let (h0, h1, h2) = (pick(h0, g0, M44), pick(h1, g1, M44), pick(h2, g2, M42));
        let h = u128::from(h0) | u128::from(h1) << 44 | u128::from(h2) << 88;
        let pad = u128::from(self.pad[0]) | u128::from(self.pad[1]) << 64;
        h.wrapping_add(pad).to_le_bytes()
    }
}
fn tag(key: &[u8; 32], nonce: &[u8; 12], aad: &[u8], sealed: &[u8]) -> [u8; TAG] {
    let mut poly = Poly::new(&block(key, 0, nonce));
    poly.padded(aad);
    poly.padded(sealed);
    let mut lengths = [0; 16];
    lengths[..8].copy_from_slice(&(aad.len() as u64).to_le_bytes());
    lengths[8..].copy_from_slice(&(sealed.len() as u64).to_le_bytes());
    poly.block(&lengths);
    poly.finish()
}

/// Encrypt `data` in place and return its tag.
pub fn seal(key: &[u8; 32], nonce: &[u8; 12], aad: &[u8], data: &mut [u8]) -> [u8; TAG] {
    apply(key, nonce, data);
    tag(key, nonce, aad, data)
}
/// Decrypt `data` in place. It stays as it is if the tag is wrong.
#[must_use]
pub fn open(
    key: &[u8; 32],
    nonce: &[u8; 12],
    aad: &[u8],
    data: &mut [u8],
    expected: &[u8; TAG],
) -> bool {
    let good = super::equal(&tag(key, nonce, aad, data), expected);
    if good {
        apply(key, nonce, data);
    }
    good
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::noise::{fields, hex};
    use ring::aead::{Aad, CHACHA20_POLY1305, LessSafeKey, Nonce, UnboundKey};

    /// RFC 8439, section 2.8.2.
    #[test]
    fn matches_the_example_of_the_standard() {
        let key: [u8; 32] = std::array::from_fn(|i| 0x80 + i as u8);
        let nonce = hex("070000004041424344454647").try_into().unwrap();
        let aad = hex("50515253c0c1c2c3c4c5c6c7");
        let text = b"Ladies and Gentlemen of the class of '99: If I could offer you only one tip for the future, sunscreen would be it.";
        let mut data = text.to_vec();
        let tag = seal(&key, &nonce, &aad, &mut data);
        assert_eq!(data[..16], hex("d31a8d34648e60db7b86afbc53ef7ec2"));
        assert_eq!(tag[..], hex("1ae10b594f09e26a7e902ecbd0600691"));
        assert!(open(&key, &nonce, &aad, &mut data, &tag));
        assert_eq!(data, text);
    }

    /// Another implementation agrees for all lengths and for extreme inputs.
    #[test]
    fn agrees_with_ring() {
        let mut x = 1u64;
        let mut random = |fill: u32| {
            x = x.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
            // Runs of equal bits reach the carries that random numbers never do.
            match fill % 3 {
                0 => 0xff,
                1 => (x >> 56) as u8,
                _ => 0,
            }
        };
        for i in 0..1500usize {
            let kind = i as u32;
            let key: [u8; 32] = std::array::from_fn(|_| random(1));
            let nonce: [u8; 12] = std::array::from_fn(|_| random(kind));
            let aad: Vec<u8> = (0..i % 37).map(|_| random(kind / 3)).collect();
            let mut data: Vec<u8> = (0..i % 1100).map(|_| random(kind / 9)).collect();
            let mut theirs = data.clone();
            let ring = LessSafeKey::new(UnboundKey::new(&CHACHA20_POLY1305, &key).unwrap());
            let at = Nonce::assume_unique_for_key(nonce);
            let want = ring
                .seal_in_place_separate_tag(at, Aad::from(&aad), &mut theirs)
                .unwrap();
            let tag = seal(&key, &nonce, &aad, &mut data);
            assert_eq!((&data, &tag[..]), (&theirs, want.as_ref()), "case {i}");
        }
    }

    /// Ciphertext chosen so that the authenticator sees all ones, where carries are longest.
    #[test]
    fn long_carries_are_right() {
        for r in [[0xff; 16], [0; 16], [1; 16]] {
            for block in [[0xff; 16], [0xfe; 16], [0; 16]] {
                let mut key = [0xff; 64];
                key[..16].copy_from_slice(&r);
                let mut poly = Poly::new(&key);
                let r = u128::from_le_bytes(r) & 0x0ffffffc_0ffffffc_0ffffffc_0fffffff;
                let mut want = Big::default();
                for _ in 0..50 {
                    poly.block(&block);
                    want = want.step(u128::from_le_bytes(block), r);
                }
                let sum = want.low().wrapping_add(u128::MAX);
                assert_eq!(poly.finish(), sum.to_le_bytes());
            }
        }
    }
    /// The same sum bit by bit, slowly: a number below 2^130 - 5 as high 2 and low 128 bits.
    #[derive(Clone, Copy, Default)]
    struct Big(u128, u128);
    impl Big {
        fn add(self, o: Self) -> Self {
            let (low, carry) = self.1.overflowing_add(o.1);
            Self(self.0 + o.0 + u128::from(carry), low).reduce()
        }
        fn reduce(mut self) -> Self {
            const LOW: u128 = u128::MAX - 4;
            while self.0 > 3 || (self.0 == 3 && self.1 >= LOW) {
                let (low, borrow) = self.1.overflowing_sub(LOW);
                self = Self(self.0 - 3 - u128::from(borrow), low);
            }
            self
        }
        fn step(self, block: u128, r: u128) -> Self {
            let mut a = self.add(Self(1, block));
            let mut out = Self::default();
            for i in 0..124 {
                if r >> i & 1 == 1 {
                    out = out.add(a);
                }
                a = a.add(a);
            }
            out
        }
        fn low(self) -> u128 {
            self.1
        }
    }

    #[test]
    fn every_bit_is_authenticated() {
        let (key, nonce) = ([7; 32], [9; 12]);
        let mut data = *b"a secret";
        let tag = seal(&key, &nonce, b"about", &mut data);
        let sealed = data;
        for bit in 0..64 {
            let mut bad = sealed;
            bad[bit / 8] ^= 1 << (bit % 8);
            let before = bad;
            assert!(!open(&key, &nonce, b"about", &mut bad, &tag));
            assert_eq!(bad, before);
        }
        for bit in 0..128 {
            let mut bad = tag;
            bad[bit / 8] ^= 1 << (bit % 8);
            assert!(!open(&key, &nonce, b"about", &mut data, &bad));
        }
        assert!(!open(&key, &nonce, b"abouT", &mut data, &tag));
        assert!(open(&key, &nonce, b"about", &mut data, &tag));
        assert_eq!(&data, b"a secret");
    }

    /// Among them numbers at the limits of the authenticator, and wrong tags.
    #[test]
    fn matches_wycheproof() {
        let file = include_str!("vectors/chacha20poly1305.txt");
        for line in file.lines().filter(|l| !l.starts_with('#')) {
            let [key, nonce, aad, text, sealed, tag, result] = fields(line);
            let (key, nonce) = (hex(key).try_into().unwrap(), hex(nonce).try_into().unwrap());
            let (aad, text, sealed) = (hex(aad), hex(text), hex(sealed));
            let tag = hex(tag).try_into().unwrap();
            let (mut data, good) = (sealed.clone(), result == "valid");
            assert_eq!(open(&key, &nonce, &aad, &mut data, &tag), good, "{line}");
            assert_eq!(data, if good { &text[..] } else { &sealed }, "{line}");
            if good {
                assert_eq!(seal(&key, &nonce, &aad, &mut data), tag, "{line}");
                assert_eq!(data, sealed, "{line}");
            }
        }
    }
}
