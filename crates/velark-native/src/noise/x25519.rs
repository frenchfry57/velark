//! X25519 (RFC 7748). No branch and no memory access depends on a secret.
use std::hint::black_box;
use velark_sys::{Zeroize, Zeroizing};

/// A number modulo 2^255 - 19 in limbs of 51 bits. Results of `mul` and `square` are
/// barely above that. One `add` or `sub` of such results may go into the next product.
#[derive(Clone, Copy, Default)]
struct Field([u64; 5]);
impl Zeroize for Field {
    fn zeroize(&mut self) {
        self.0.zeroize();
    }
}
const MASK: u64 = (1 << 51) - 1;

impl Field {
    const ONE: Self = Self([1, 0, 0, 0, 0]);

    /// The highest bit is ignored, as the standard asks.
    fn read(b: &[u8; 32]) -> Self {
        let at = |i: usize| u64::from_le_bytes(std::array::from_fn(|k| b[i + k]));
        Self([
            at(0) & MASK,
            at(6) >> 3 & MASK,
            at(12) >> 6 & MASK,
            at(19) >> 1 & MASK,
            at(24) >> 12 & MASK,
        ])
    }
    /// The one representation below the prime.
    fn write(self) -> [u8; 32] {
        let mut l = Self::carry(self.0.map(u128::from)).0;
        // Whether adding 19 overflows 255 bits, so whether the number reaches the prime.
        let q = l.iter().fold(19, |q, limb| (limb + q) >> 51);
        l[0] += 19 * q;
        for i in 0..4 {
            l[i + 1] += l[i] >> 51;
            l[i] &= MASK;
        }
        l[4] &= MASK;
        let words = [
            l[0] | l[1] << 51,
            l[1] >> 13 | l[2] << 38,
            l[2] >> 26 | l[3] << 25,
            l[3] >> 39 | l[4] << 12,
        ];
        let mut out = [0; 32];
        for (o, w) in out.as_chunks_mut::<8>().0.iter_mut().zip(words) {
            *o = w.to_le_bytes();
        }
        out
    }
    fn carry(mut r: [u128; 5]) -> Self {
        const M: u128 = MASK as u128;
        for i in 0..4 {
            r[i + 1] += r[i] >> 51;
            r[i] &= M;
        }
        r[0] += (r[4] >> 51) * 19;
        r[4] &= M;
        r[1] += r[0] >> 51;
        r[0] &= M;
        Self(r.map(|x| x as u64))
    }
    fn add(self, o: Self) -> Self {
        Self(std::array::from_fn(|i| self.0[i] + o.0[i]))
    }
    /// Adds twice the prime first, so that no limb goes below zero.
    fn sub(self, o: Self) -> Self {
        const TWICE: [u64; 5] = [2 * (MASK - 18), 2 * MASK, 2 * MASK, 2 * MASK, 2 * MASK];
        Self(std::array::from_fn(|i| self.0[i] + TWICE[i] - o.0[i]))
    }
    fn mul(self, o: Self) -> Self {
        let a = self.0.map(u128::from);
        let b = o.0.map(u128::from);
        // What goes beyond 2^255 comes back 19 times.
        let [_, c1, c2, c3, c4] = o.0.map(|x| u128::from(19 * x));
        Self::carry([
            a[0] * b[0] + a[1] * c4 + a[2] * c3 + a[3] * c2 + a[4] * c1,
            a[0] * b[1] + a[1] * b[0] + a[2] * c4 + a[3] * c3 + a[4] * c2,
            a[0] * b[2] + a[1] * b[1] + a[2] * b[0] + a[3] * c4 + a[4] * c3,
            a[0] * b[3] + a[1] * b[2] + a[2] * b[1] + a[3] * b[0] + a[4] * c4,
            a[0] * b[4] + a[1] * b[3] + a[2] * b[2] + a[3] * b[1] + a[4] * b[0],
        ])
    }
    fn square(self) -> Self {
        let a = self.0.map(u128::from);
        let d = self.0.map(|x| u128::from(2 * x));
        let (c3, c4) = (u128::from(19 * self.0[3]), u128::from(19 * self.0[4]));
        Self::carry([
            a[0] * a[0] + d[1] * c4 + d[2] * c3,
            d[0] * a[1] + d[2] * c4 + a[3] * c3,
            d[0] * a[2] + a[1] * a[1] + d[3] * c4,
            d[0] * a[3] + d[1] * a[2] + a[4] * c4,
            d[0] * a[4] + d[1] * a[3] + a[2] * a[2],
        ])
    }
    fn squares(self, n: u32) -> Self {
        (0..n).fold(self, |x, _| x.square())
    }
    fn times(self, n: u32) -> Self {
        Self::carry(self.0.map(|x| u128::from(x) * u128::from(n)))
    }
    /// The power prime - 2, which is the inverse, and 0 for 0.
    fn invert(self) -> Self {
        let z2 = self.square();
        let z9 = z2.squares(2).mul(self);
        let z11 = z9.mul(z2);
        // From here on `n` ones in a row, in binary.
        let n5 = z11.square().mul(z9);
        let n10 = n5.squares(5).mul(n5);
        let n20 = n10.squares(10).mul(n10);
        let n40 = n20.squares(20).mul(n20);
        let n50 = n40.squares(10).mul(n10);
        let n100 = n50.squares(50).mul(n50);
        let n200 = n100.squares(100).mul(n100);
        let n250 = n200.squares(50).mul(n50);
        n250.squares(5).mul(z11)
    }
    /// Exchange both if `bit` is 1, without telling by time which it was.
    fn swap(bit: u64, a: &mut Self, b: &mut Self) {
        let mask = black_box(bit.wrapping_neg());
        for (x, y) in a.0.iter_mut().zip(&mut b.0) {
            let d = mask & (*x ^ *y);
            *x ^= d;
            *y ^= d;
        }
    }
}

fn ladder(scalar: &[u8; 32], point: &[u8; 32]) -> Zeroizing<[u8; 32]> {
    let mut k = Zeroizing::new(*scalar);
    k[0] &= 248;
    k[31] = k[31] & 127 | 64;
    let x1 = Field::read(point);
    // x2, z2, x3, z3 of the standard.
    let mut s = Zeroizing::new([Field::ONE, Field::default(), x1, Field::ONE]);
    let mut swapped = 0;
    for t in (0..255).rev() {
        let bit = u64::from(k[t / 8] >> (t % 8) & 1);
        let [x2, z2, x3, z3] = &mut *s;
        Field::swap(swapped ^ bit, x2, x3);
        Field::swap(swapped ^ bit, z2, z3);
        swapped = bit;
        let (a, b) = (x2.add(*z2), x2.sub(*z2));
        let (da, cb) = (x3.sub(*z3).mul(a), x3.add(*z3).mul(b));
        let (aa, bb) = (a.square(), b.square());
        let e = aa.sub(bb);
        *x3 = da.add(cb).square();
        *z3 = x1.mul(da.sub(cb).square());
        *x2 = aa.mul(bb);
        *z2 = e.mul(aa.add(e.times(121_665)));
    }
    let [x2, z2, x3, z3] = &mut *s;
    Field::swap(swapped, x2, x3);
    Field::swap(swapped, z2, z3);
    Zeroizing::new(x2.mul(z2.invert()).write())
}

/// The public key of a private one.
pub fn public(private: &[u8; 32]) -> [u8; 32] {
    let mut base = [0; 32];
    base[0] = 9;
    *ladder(private, &base)
}
/// The shared secret, unless the other key is one of the few that give everybody the same.
pub fn shared(private: &[u8; 32], public: &[u8; 32]) -> Option<Zeroizing<[u8; 32]>> {
    let secret = ladder(private, public);
    (!super::equal(&secret, &[0; 32])).then_some(secret)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::noise::{fields, hex};

    fn key(s: &str) -> [u8; 32] {
        hex(s).try_into().unwrap()
    }

    /// RFC 7748, section 5.2.
    #[test]
    fn matches_the_examples_of_the_standard() {
        for (scalar, point, want) in [
            (
                "a546e36bf0527c9d3b16154b82465edd62144c0ac1fc5a18506a2244ba449ac4",
                "e6db6867583030db3594c1a424b15f7c726624ec26b3353b10a903a6d0ab1c4c",
                "c3da55379de9c6908e94ea4df28d084f32eccf03491c71f754b4075577a28552",
            ),
            (
                "4b66e9d4d1b4673c5ad22691957d6af5c11b6421e0ea01d42ca4169e7918ba0d",
                "e5210f12786811d3f4b7959d0538ae2c31dbe7106fc03c3efc4cd549c715a493",
                "95cbde9476e8907d7aade45cb4b873f88b595a68799fa152e6f8f7647aac7957",
            ),
        ] {
            assert_eq!(*ladder(&key(scalar), &key(point)), key(want));
        }
        let mut base = [0; 32];
        base[0] = 9;
        let (mut k, mut u) = (base, base);
        for i in 1..=1000 {
            (k, u) = (*ladder(&k, &u), k);
            if i == 1 {
                let once = "422c8e7a6227d7bca1350b3e2bb7279f7897b87bb6854b783c60e80311ae3079";
                assert_eq!(k, key(once));
            }
        }
        let often = "684cf59ba83309552800ef566f2f4d3c1c3887c49360e3875f2eb94d99532c51";
        assert_eq!(k, key(often));
    }

    #[test]
    fn both_sides_agree_and_weak_keys_are_refused() {
        for i in 0..40u8 {
            let (a, b) = ([i; 32], [255 - i; 32]);
            let one = shared(&a, &public(&b)).unwrap();
            assert_eq!(*one, *shared(&b, &public(&a)).unwrap());
        }
        // 0, 1, the prime - 1, the prime, the prime + 1, and two points of order 8.
        let near = |low: u8| {
            let mut p = [0xff; 32];
            (p[0], p[31]) = (low, 0x7f);
            p
        };
        let mut weak = vec![[0; 32], near(0xec), near(0xed), near(0xee)];
        weak.push(std::array::from_fn(|i| u8::from(i == 0)));
        weak.push(key(
            "e0eb7a7c3b41b8ae1656e3faf19fc46ada098deb9c32b1fd866205165f49b800",
        ));
        weak.push(key(
            "5f9c95bca3508c24b1d0b1559c83ef5b04445cc4581c8e86d8224eddd09f1157",
        ));
        for p in weak {
            assert!(shared(&[5; 32], &p).is_none(), "{p:x?}");
            let mut high = p;
            high[31] |= 0x80;
            assert!(shared(&[5; 32], &high).is_none());
        }
    }

    #[test]
    fn numbers_at_and_above_the_prime_are_reduced() {
        for (low, want) in [(0xed, 0), (0xee, 1), (0xff, 18)] {
            let mut p = [0xff; 32];
            (p[0], p[31]) = (low, 0x7f);
            let got = Field::read(&p).write();
            assert_eq!((got[0], got[1..].iter().max()), (want, Some(&0)));
        }
        let x = Field([MASK; 5]);
        let one = x.mul(x.invert()).write();
        assert_eq!((one[0], one[1..].iter().max()), (1, Some(&0)));
        assert_eq!(x.square().write(), x.mul(x).write());
        assert_eq!(x.sub(x).write(), [0; 32]);
    }

    /// Among them points of small order, points on the twist and numbers above the prime.
    /// Where the result is zero, there must be none.
    #[test]
    fn matches_wycheproof() {
        let file = include_str!("vectors/x25519.txt");
        for line in file.lines().filter(|l| !l.starts_with('#')) {
            let [private, public, want] = fields(line);
            let got = shared(&key(private), &key(public)).map(|s| *s);
            assert_eq!(got, Some(key(want)).filter(|s| *s != [0; 32]), "{line}");
        }
    }
}
