//! BLAKE2s-256 (RFC 7693), HMAC over it, and the key derivation of Noise.
use velark_sys::Zeroizing;

pub const BLOCK: usize = 64;
const IV: [u32; 8] = [
    0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
];
const SIGMA: [[u8; 16]; 10] = [
    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15],
    [14, 10, 4, 8, 9, 15, 13, 6, 1, 12, 0, 2, 11, 7, 5, 3],
    [11, 8, 12, 0, 5, 2, 15, 13, 10, 14, 3, 6, 7, 1, 9, 4],
    [7, 9, 3, 1, 13, 12, 11, 14, 2, 6, 5, 10, 4, 0, 15, 8],
    [9, 0, 5, 7, 2, 4, 10, 15, 14, 1, 11, 12, 6, 8, 3, 13],
    [2, 12, 6, 10, 0, 11, 8, 3, 4, 13, 7, 5, 15, 14, 1, 9],
    [12, 5, 1, 15, 14, 13, 4, 10, 0, 7, 6, 3, 9, 2, 8, 11],
    [13, 11, 7, 14, 12, 1, 3, 9, 5, 0, 15, 4, 8, 6, 2, 10],
    [6, 15, 14, 9, 11, 3, 0, 8, 12, 2, 13, 7, 1, 4, 10, 5],
    [10, 2, 8, 4, 7, 6, 1, 5, 15, 11, 9, 14, 3, 12, 13, 0],
];
/// Which words each quarter round mixes: four columns, then four diagonals.
const MIX: [[usize; 4]; 8] = [
    [0, 4, 8, 12],
    [1, 5, 9, 13],
    [2, 6, 10, 14],
    [3, 7, 11, 15],
    [0, 5, 10, 15],
    [1, 6, 11, 12],
    [2, 7, 8, 13],
    [3, 4, 9, 14],
];

fn compress(h: &mut [u32; 8], block: &[u8; BLOCK], total: u64, last: bool) {
    let mut m = Zeroizing::new([0u32; 16]);
    for (w, b) in m.iter_mut().zip(block.as_chunks::<4>().0) {
        *w = u32::from_le_bytes(*b);
    }
    let mut v = Zeroizing::new([0u32; 16]);
    v[..8].copy_from_slice(h);
    v[8..].copy_from_slice(&IV);
    v[12] ^= total as u32;
    v[13] ^= (total >> 32) as u32;
    if last {
        v[14] = !v[14];
    }
    for s in &SIGMA {
        for ([a, b, c, d], xy) in MIX.iter().copied().zip(s.as_chunks::<2>().0) {
            for (i, (r1, r2)) in xy.iter().zip([(16, 12), (8, 7)]) {
                v[a] = v[a].wrapping_add(v[b]).wrapping_add(m[*i as usize]);
                v[d] = (v[d] ^ v[a]).rotate_right(r1);
                v[c] = v[c].wrapping_add(v[d]);
                v[b] = (v[b] ^ v[c]).rotate_right(r2);
            }
        }
    }
    for i in 0..8 {
        h[i] ^= v[i] ^ v[i + 8];
    }
}

/// The hash of all parts, one after the other.
pub fn hash(parts: &[&[u8]]) -> [u8; 32] {
    let mut h = IV;
    // 32 bytes of output, no key, fanout and depth 1.
    h[0] ^= 0x0101_0020;
    let mut block = Zeroizing::new([0; BLOCK]);
    let (mut used, mut total) = (0, 0u64);
    for mut part in parts.iter().copied() {
        while !part.is_empty() {
            // A full block waits until it is known not to be the last.
            if used == BLOCK {
                compress(&mut h, &block, total, false);
                used = 0;
            }
            let n = part.len().min(BLOCK - used);
            block[used..used + n].copy_from_slice(&part[..n]);
            (used, total) = (used + n, total + n as u64);
            part = &part[n..];
        }
    }
    block[used..].fill(0);
    compress(&mut h, &block, total, true);
    let mut out = [0; 32];
    for (o, w) in out.as_chunks_mut::<4>().0.iter_mut().zip(h) {
        *o = w.to_le_bytes();
    }
    out
}

fn hmac(key: &[u8; 32], data: &[&[u8]]) -> Zeroizing<[u8; 32]> {
    let mut pad = Zeroizing::new([0x36; BLOCK]);
    for (p, k) in pad.iter_mut().zip(key) {
        *p ^= k;
    }
    let mut parts = vec![&pad[..]];
    parts.extend(data);
    let inner = Zeroizing::new(hash(&parts));
    drop(parts);
    pad.iter_mut().for_each(|p| *p ^= 0x36 ^ 0x5c);
    Zeroizing::new(hash(&[&pad[..], &inner[..]]))
}

/// `HKDF(chaining key, input, 2)` of the Noise specification.
pub fn hkdf(chain: &[u8; 32], input: &[u8]) -> [Zeroizing<[u8; 32]>; 2] {
    let key = hmac(chain, &[input]);
    let first = hmac(&key, &[&[1]]);
    let second = hmac(&key, &[&first[..], &[2]]);
    [first, second]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::noise::{fields, hex};

    #[test]
    fn matches_published_hashes() {
        for (input, want) in [
            (
                "",
                "69217a3079908094e11121d042354a7c1f55b6482ca1a51e1b250dfd1ed0eef9",
            ),
            (
                "abc",
                "508c5e8c327c14e2e1a72ba34eeb452f37458b209ed63a294d999b4c86675982",
            ),
        ] {
            assert_eq!(hash(&[input.as_bytes()])[..], hex(want));
        }
    }
    /// Lengths around those of a block, in one piece and in several.
    #[test]
    fn length_and_split_of_the_input_are_handled() {
        let data: Vec<u8> = (0..300).map(|i| (i * 7) as u8).collect();
        for n in [0, 1, 63, 64, 65, 127, 128, 129, 300] {
            let whole = hash(&[&data[..n]]);
            for cut in [0, 1, 63, 64, 65].into_iter().filter(|c| *c <= n) {
                assert_eq!(hash(&[&data[..cut], &[], &data[cut..n]]), whole);
            }
            assert!(n == 0 || hash(&[&data[..n - 1]]) != whole);
        }
    }

    /// Each input is the numbers from 0 up to its length.
    #[test]
    fn matches_the_vectors_of_the_authors() {
        let input: Vec<u8> = (0..=255).collect();
        let file = include_str!("vectors/blake2s.txt");
        for line in file.lines().filter(|l| !l.starts_with('#')) {
            let [length, want] = fields(line);
            let length: usize = length.parse().unwrap();
            assert_eq!(hash(&[&input[..length]])[..], hex(want), "{length}");
        }
    }
}
