use super::*;
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};

fn hex(s: &str) -> Vec<u8> {
    let digits = s.bytes().map(|b| (b as char).to_digit(16).unwrap() as u8);
    let digits: Vec<_> = digits.collect();
    digits.chunks(2).map(|d| d[0] << 4 | d[1]).collect()
}
fn array<const N: usize>(s: &str) -> [u8; N] {
    hex(s).try_into().unwrap()
}
/// Every version that this processor can run.
fn versions(key: &[u8; 32]) -> Vec<Aes256Gcm> {
    let soft = Kind::Soft(Box::new(soft::Key::new(&expand(key))));
    #[allow(unused_mut)]
    let mut all = vec![Aes256Gcm::new(key), Aes256Gcm(soft)];
    // What a processor without registers for two blocks does.
    #[cfg(target_arch = "x86_64")]
    if let mut narrow = Aes256Gcm::new(key)
        && let Kind::Hard(hard) = &mut narrow.0
    {
        hard.pairs = false;
        all.push(narrow);
    }
    all
}
/// xorshift, so that failures repeat.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn bytes(&mut self, n: usize) -> Vec<u8> {
        (0..n).map(|_| (self.next() >> 24) as u8).collect()
    }
}

/// Test cases 13 to 16 of McGrew and Viega, "The Galois/Counter Mode of Operation".
#[test]
fn matches_the_examples_of_the_authors() {
    let long = "feffe9928665731c6d6a8f9467308308feffe9928665731c6d6a8f9467308308";
    let text = "d9313225f88406e5a55909c5aff5269a86a7a9531534f7da2e4c303d8a318a72\
                1c3c0c95956809532fcf0e2449a6b525b16aedf5aa0de657ba637b391aafd255";
    let sealed = "522dc1f099567d07f47f37a32a84427d643a8cdcbfe5c0c97598a2bd2555d1aa\
                  8cb08e48590dbb3da7b08b1056828838c5f61e6393ba7a0abcc9f662898015ad";
    let aad = "feedfacedeadbeeffeedfacedeadbeefabaddad2";
    let (zero, nonce) = ("00".repeat(32), "cafebabefacedbaddecaf888");
    let none = "00".repeat(12);
    let block = "00".repeat(16);
    for (key, nonce, aad, text, sealed, tag) in [
        (
            &*zero,
            &*none,
            "",
            "",
            "",
            "530f8afbc74536b9a963b4f1c4cb738b",
        ),
        (
            &zero,
            &none,
            "",
            &block,
            "cea7403d4d606b6e074ec5d3baf39d18",
            "d0d1c8a799996bf0265b98b5d48ab919",
        ),
        (
            long,
            nonce,
            "",
            text,
            sealed,
            "b094dac5d93471bdec1a502270e3cc6c",
        ),
        (
            long,
            nonce,
            aad,
            &text[..120],
            &sealed[..120],
            "76fc6ece0f4e1768cddf8853bb2d551b",
        ),
    ] {
        for key in versions(&array(key)) {
            let (nonce, aad, mut data) = (array(nonce), hex(aad), hex(text));
            assert_eq!(key.seal(&nonce, &aad, &mut data), array(tag));
            assert_eq!(data, hex(sealed));
            assert!(key.open(&nonce, &aad, &mut data, &array(tag)));
            assert_eq!(data, hex(text));
        }
    }
}

#[test]
fn agrees_with_ring_at_every_length() {
    let mut rng = Rng(5);
    for len in (0..700).chain([1023, 1400, 1452, 4096, 9001]) {
        let key: [u8; 32] = rng.bytes(32).try_into().unwrap();
        let nonce: [u8; 12] = rng.bytes(12).try_into().unwrap();
        let aad_len = [0, 7, 9, 16, 17, 40, 128, 200][rng.next() as usize % 8];
        let (aad, text) = (rng.bytes(aad_len), rng.bytes(len));
        let theirs = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, &key).unwrap());
        let mut expected = text.clone();
        let tag = theirs
            .seal_in_place_separate_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(&aad),
                &mut expected,
            )
            .unwrap();
        for key in versions(&key) {
            let mut data = text.clone();
            let ours = key.seal(&nonce, &aad, &mut data);
            assert_eq!(data, expected, "{len} bytes, {aad_len} beside");
            assert_eq!(ours, tag.as_ref(), "{len} bytes, {aad_len} beside");
            assert!(key.open(&nonce, &aad, &mut data, &ours));
            assert_eq!(data, text);
        }
    }
}

#[test]
fn nothing_forged_opens() {
    let key = [3; 32];
    for key in versions(&key) {
        for len in [0, 1, 40, 150] {
            let (nonce, aad, mut sealed) = ([9; 12], [4; 9], vec![7; len]);
            let tag = key.seal(&nonce, &aad, &mut sealed);
            let refused = |nonce: &[u8; 12], aad: &[u8], data: &[u8], tag: &[u8; 16]| {
                let mut data = data.to_vec();
                assert!(!key.open(nonce, aad, &mut data, tag));
                assert!(data.iter().all(|&b| b == 0), "content was left behind");
            };
            for bit in 0..128 {
                let mut bad = tag;
                bad[bit / 8] ^= 1 << (bit % 8);
                refused(&nonce, &aad, &sealed, &bad);
            }
            for i in 0..len {
                let mut bad = sealed.clone();
                bad[i] ^= 0x10;
                refused(&nonce, &aad, &bad, &tag);
            }
            for i in 0..aad.len() {
                let mut bad = aad;
                bad[i] ^= 1;
                refused(&nonce, &bad, &sealed, &tag);
            }
            refused(&[8; 12], &aad, &sealed, &tag);
            refused(&nonce, &aad[..8], &sealed, &tag);
            assert!(key.open(&nonce, &aad, &mut sealed, &tag));
        }
    }
}

/// Among them counters that wrap around and wrong tags.
#[test]
fn matches_wycheproof() {
    let file = include_str!("../vectors/aes256gcm.txt");
    for line in file.lines().filter(|l| !l.starts_with('#')) {
        let parts: Vec<_> = line.split(' ').map(|p| p.trim_matches('-')).collect();
        let [key, nonce, aad, text, sealed, tag, result] = parts[..] else {
            panic!("{line}");
        };
        for key in versions(&array(key)) {
            let (nonce, aad, mut data) = (array(nonce), hex(aad), hex(sealed));
            let good = result == "valid";
            assert_eq!(
                key.open(&nonce, &aad, &mut data, &array(tag)),
                good,
                "{line}"
            );
            if good {
                assert_eq!(data, hex(text), "{line}");
                assert_eq!(key.seal(&nonce, &aad, &mut data), array(tag), "{line}");
                assert_eq!(data, hex(sealed), "{line}");
            }
        }
    }
}
