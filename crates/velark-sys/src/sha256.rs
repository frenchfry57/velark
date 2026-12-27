//! SHA-256 (FIPS 180-4), HMAC (RFC 2104) and the second half of HKDF (RFC 5869). What it
//! does and which memory it touches depends on lengths only, never on content.
use crate::{Zeroize, Zeroizing};
use std::hint::black_box;

const BLOCK: usize = 64;
const HASH: usize = 32;

/// The first 32 bits of the fractional parts of the cube roots of the first 64 primes.
#[rustfmt::skip]
const K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

/// A hash that is still being fed. It may hold what a key was mixed into.
#[derive(Clone)]
struct Sha256 {
    state: Zeroizing<[u32; 8]>,
    /// The start of a block that is not full yet.
    waiting: Zeroizing<[u8; BLOCK]>,
    /// Bytes fed so far.
    len: u64,
}
impl Sha256 {
    fn new() -> Self {
        Self {
            state: Zeroizing::new([
                0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
                0x5be0cd19,
            ]),
            waiting: Zeroizing::new([0; BLOCK]),
            len: 0,
        }
    }
    fn feed(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            let at = (self.len % BLOCK as u64) as usize;
            let (now, later) = data.split_at(data.len().min(BLOCK - at));
            self.waiting[at..at + now.len()].copy_from_slice(now);
            self.len += now.len() as u64;
            data = later;
            if at + now.len() == BLOCK {
                self.compress();
            }
        }
    }
    fn finish(mut self) -> Zeroizing<[u8; HASH]> {
        let bits = self.len * 8;
        self.feed(&[0x80]);
        while self.len % BLOCK as u64 != 56 {
            self.feed(&[0]);
        }
        self.feed(&bits.to_be_bytes());
        let mut out = Zeroizing::new([0; HASH]);
        for (o, s) in out.as_chunks_mut::<4>().0.iter_mut().zip(&*self.state) {
            *o = s.to_be_bytes();
        }
        out
    }
    /// Work in the full block that waits.
    fn compress(&mut self) {
        let mut w = Zeroizing::new([0u32; 64]);
        for (w, b) in w.iter_mut().zip(self.waiting.as_chunks::<4>().0) {
            *w = u32::from_be_bytes(*b);
        }
        for i in 16..64 {
            let (a, b) = (w[i - 15], w[i - 2]);
            let a = a.rotate_right(7) ^ a.rotate_right(18) ^ a >> 3;
            let b = b.rotate_right(17) ^ b.rotate_right(19) ^ b >> 10;
            w[i] = w[i - 16]
                .wrapping_add(a)
                .wrapping_add(w[i - 7])
                .wrapping_add(b);
        }
        let mut s = *self.state;
        for (w, k) in w.iter().zip(K) {
            let [a, b, c, d, e, f, g, h] = s;
            let x = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let one = h
                .wrapping_add(x)
                .wrapping_add(e & f ^ !e & g)
                .wrapping_add(k)
                .wrapping_add(*w);
            let y = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let two = y.wrapping_add(a & b ^ a & c ^ b & c);
            s = [one.wrapping_add(two), a, b, c, d.wrapping_add(one), e, f, g];
        }
        for (old, new) in self.state.iter_mut().zip(s) {
            *old = old.wrapping_add(new);
        }
        s.zeroize();
    }
}

/// A key for HMAC-SHA-256, already mixed into both hashes.
#[derive(Clone)]
pub struct Hmac {
    inner: Sha256,
    outer: Sha256,
}
impl Hmac {
    /// A longer key would have to be hashed first, which nobody here needs.
    pub fn new(key: &[u8; HASH]) -> Self {
        let with = |pad: u8| {
            let mut block = Zeroizing::new([pad; BLOCK]);
            block.iter_mut().zip(key).for_each(|(b, k)| *b ^= k);
            let mut hash = Sha256::new();
            hash.feed(&block[..]);
            hash
        };
        Self {
            inner: with(0x36),
            outer: with(0x5c),
        }
    }
    /// Whether this is the tag of all parts together, without telling by time how close it is.
    #[must_use]
    pub fn verify(&self, parts: &[&[u8]], tag: &[u8]) -> bool {
        let ours = self.sign(parts);
        let differs = ours.iter().zip(tag).fold(0, |d, (a, b)| d | (a ^ b));
        tag.len() == HASH && black_box(differs) == 0
    }
    /// The tag of all parts together.
    pub fn sign(&self, parts: &[&[u8]]) -> Zeroizing<[u8; HASH]> {
        let (mut inner, mut outer) = (self.inner.clone(), self.outer.clone());
        parts.iter().for_each(|p| inner.feed(p));
        outer.feed(&inner.finish()[..]);
        outer.finish()
    }
}

/// HKDF-Expand for output of no more than one hash.
pub fn expand<const N: usize>(secret: &[u8; HASH], info: &[&[u8]]) -> Zeroizing<[u8; N]> {
    const { assert!(N <= HASH) };
    let mut hmac = Hmac::new(secret);
    info.iter().for_each(|p| hmac.inner.feed(p));
    let okm = hmac.sign(&[&[1]]);
    let mut out = Zeroizing::new([0; N]);
    out.copy_from_slice(&okm[..N]);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use ring::{digest, hkdf, hmac};

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }
    fn hash(data: &[u8]) -> Vec<u8> {
        let mut h = Sha256::new();
        h.feed(data);
        h.finish().to_vec()
    }

    #[test]
    fn only_the_right_tag_is_accepted() {
        let key = Hmac::new(&[7; 32]);
        let tag = key.sign(&[b"to be", b" sure"]);
        assert!(key.verify(&[b"to be sure"], &tag[..]));
        assert!(!key.verify(&[b"to be sore"], &tag[..]));
        assert!(!Hmac::new(&[8; 32]).verify(&[b"to be sure"], &tag[..]));
        for bit in 0..256 {
            let mut bad = *tag;
            bad[bit / 8] ^= 1 << (bit % 8);
            assert!(!key.verify(&[b"to be sure"], &bad));
        }
        for len in 0..HASH {
            assert!(!key.verify(&[b"to be sure"], &tag[..len]));
        }
    }

    #[test]
    fn matches_the_examples_of_the_standards() {
        let abc = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
        assert_eq!(hex(&hash(b"abc")), abc);
        let empty = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        assert_eq!(hex(&hash(b"")), empty);
        let two = "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1";
        let long = b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq";
        assert_eq!(hex(&hash(long)), two);

        // RFC 4231, case 1, whose key counts as one of 32 bytes that ends in zeros.
        let mut key = [0; 32];
        key[..20].fill(0x0b);
        let tag = "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7";
        assert_eq!(hex(&Hmac::new(&key).sign(&[b"Hi ", b"There"])[..]), tag);
    }

    #[test]
    fn agrees_with_ring_however_the_input_is_split() {
        let data: Vec<u8> = (0..300u32).map(|i| (i * i) as u8).collect();
        let key: [u8; 32] = std::array::from_fn(|i| 200 - i as u8);
        let ours = Hmac::new(&key);
        let theirs = hmac::Key::new(hmac::HMAC_SHA256, &key);
        for n in 0..data.len() {
            let data = &data[..n];
            assert_eq!(hash(data), digest::digest(&digest::SHA256, data).as_ref());
            let (a, b) = data.split_at(n * 3 / 7);
            let tag = ours.sign(&[a, b, &[]]);
            assert_eq!(&tag[..], hmac::sign(&theirs, data).as_ref());

            let mut okm = [0; 32];
            let prk = hkdf::Prk::new_less_safe(hkdf::HKDF_SHA256, &key);
            let info = [a, b];
            prk.expand(&info, hkdf::HKDF_SHA256)
                .and_then(|o| o.fill(&mut okm))
                .unwrap();
            assert_eq!(*expand::<32>(&key, &info), okm);
            assert_eq!(expand::<12>(&key, &info)[..], okm[..12]);
        }
    }

    fn unhex(s: &str) -> Vec<u8> {
        let byte = |i| u8::from_str_radix(&s[i..i + 2], 16).unwrap();
        (0..s.len()).step_by(2).map(byte).collect()
    }

    #[test]
    fn hmac_matches_wycheproof() {
        let file = include_str!("vectors/hmac_sha256.txt");
        for line in file.lines().filter(|l| !l.starts_with('#')) {
            let parts: Vec<_> = line.split(' ').map(|p| p.trim_matches('-')).collect();
            let [key, text, tag, result] = parts[..] else {
                panic!("{line}");
            };
            let key = Hmac::new(&unhex(key).try_into().unwrap());
            let good = key.verify(&[&unhex(text)], &unhex(tag));
            assert_eq!(good, result == "valid", "{line}");
        }
    }

    /// RFC 5869, appendix A.1 and A.3, from the extracted key on. Of the output only as much
    /// as one hash, which does not depend on how much follows.
    #[test]
    fn expand_matches_the_examples_of_the_standard() {
        for (secret, info, want) in [
            (
                "077709362c2e32df0ddc3f0dc47bba6390b6c73bb50f9c3122ec844ad7c2b3e5",
                "f0f1f2f3f4f5f6f7f8f9",
                "3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5db02d56ecc4c5bf",
            ),
            (
                "19ef24a32c717b167f33a91d6f648bdf96596776afdb6377ac434c1c293ccb04",
                "",
                "8da4e775a563c18f715f802a063c5a31b8a11f5c5ee1879ec3454e5f3c738d2d",
            ),
        ] {
            let secret = unhex(secret).try_into().unwrap();
            let got = expand::<32>(&secret, &[&unhex(info)]);
            assert_eq!(hex(&got[..]), want);
        }
    }

    /// The third example of FIPS 180-2, as in RFC 6234, section 8.5.
    #[test]
    fn a_million_letters_match_the_standard() {
        let want = "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0";
        assert_eq!(hex(&hash(&vec![b'a'; 1_000_000])), want);
    }
}
