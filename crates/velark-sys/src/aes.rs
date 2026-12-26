//! AES-256-GCM (FIPS 197, NIST SP 800-38D).
//!
//! With the AES instructions of the processor where it has them, and otherwise in plain
//! arithmetic. Neither looks anything up in a table or branches on keys or content, so
//! time and memory access tell only lengths.
use crate::Zeroizing;
use std::hint::black_box;

#[cfg(all(
    any(target_arch = "aarch64", target_arch = "x86_64"),
    target_endian = "little"
))]
mod hard;
mod soft;

/// The longest message that one nonce can protect.
const MOST: u64 = (1 << 36) - 32;

/// A key, ready for use. Its memory is overwritten when it is dropped.
pub struct Aes256Gcm(Kind);

enum Kind {
    #[cfg(all(
        any(target_arch = "aarch64", target_arch = "x86_64"),
        target_endian = "little"
    ))]
    /// Only made if the processor has the instructions.
    Hard(Box<hard::Key>),
    Soft(Box<soft::Key>),
}

impl Aes256Gcm {
    pub fn new(key: &[u8; 32]) -> Self {
        let rounds = expand(key);
        #[cfg(all(
            any(target_arch = "aarch64", target_arch = "x86_64"),
            target_endian = "little"
        ))]
        if hard::available() {
            // SAFETY: the processor has what this needs.
            return Self(Kind::Hard(Box::new(unsafe { hard::Key::new(rounds) })));
        }
        Self(Kind::Soft(Box::new(soft::Key::new(&rounds))))
    }
    /// Encrypt `data` in place and return the tag over it and `aad`.
    ///
    /// Never use a nonce twice with one key: that gives away content and lets others forge.
    #[inline]
    pub fn seal(&self, nonce: &[u8; 12], aad: &[u8], data: &mut [u8]) -> [u8; 16] {
        assert!(data.len() as u64 <= MOST, "too long for one nonce");
        self.crypt::<true>(nonce, aad, data)
    }
    /// Decrypt `data` in place if the tag is right. Otherwise return false and leave zeros.
    #[inline]
    #[must_use]
    pub fn open(&self, nonce: &[u8; 12], aad: &[u8], data: &mut [u8], tag: &[u8; 16]) -> bool {
        if data.len() as u64 > MOST {
            return false;
        }
        let ours = self.crypt::<false>(nonce, aad, data);
        // Without telling by time where the first difference is.
        let differs = u128::from_ne_bytes(ours) ^ u128::from_ne_bytes(*tag);
        if black_box(differs) != 0 {
            data.fill(0);
            return false;
        }
        true
    }
    #[inline]
    fn crypt<const SEAL: bool>(&self, nonce: &[u8; 12], aad: &[u8], data: &mut [u8]) -> [u8; 16] {
        match &self.0 {
            #[cfg(all(
                any(target_arch = "aarch64", target_arch = "x86_64"),
                target_endian = "little"
            ))]
            // SAFETY: such a key exists only if the processor has the instructions.
            Kind::Hard(key) => unsafe { hard::crypt::<SEAL>(key, nonce, aad, data) },
            Kind::Soft(key) => soft::crypt::<SEAL>(key, nonce, aad, data),
        }
    }
    /// Begin to load the key into the cache.
    pub fn prefetch(&self) {
        match &self.0 {
            #[cfg(all(
                any(target_arch = "aarch64", target_arch = "x86_64"),
                target_endian = "little"
            ))]
            Kind::Hard(key) => crate::prefetch(&**key),
            // Large, and slow for other reasons.
            Kind::Soft(_) => {}
        }
    }
}

/// One key for each step, its bytes in order from the lowest.
type Rounds = Zeroizing<[u128; 15]>;

fn expand(key: &[u8; 32]) -> Rounds {
    let mut w = Zeroizing::new([0u32; 60]);
    for (w, k) in w.iter_mut().zip(key.as_chunks::<4>().0) {
        *w = u32::from_le_bytes(*k);
    }
    for i in 8..60 {
        let before = w[i - 1];
        let mixed = match i % 8 {
            0 => soft::substitute(before.rotate_right(8)) ^ 1 << (i / 8 - 1),
            4 => soft::substitute(before),
            _ => before,
        };
        w[i] = w[i - 8] ^ mixed;
    }
    let mut rounds = Zeroizing::new([0; 15]);
    for (r, w) in rounds.iter_mut().zip(w.as_chunks::<4>().0) {
        *r = (0..4).fold(0, |r, i| r | u128::from(w[i]) << (32 * i));
    }
    rounds
}

/// The polynomial of GCM, in the notation of RFC 8452, without its highest term.
const POLYNOMIAL: u128 = 0xc200_0000_0000_0000_0000_0000_0000_0001;

/// What GCM calls H, times x. With that, sums can be computed as in RFC 8452, whose order of
/// bits suits processors. See its appendix A.
fn prepare(h: [u8; 16]) -> u128 {
    let h = u128::from_be_bytes(h);
    (h << 1) ^ (POLYNOMIAL & 0u128.wrapping_sub(h >> 127))
}

/// The last block that goes into a tag.
fn lengths(aad: usize, data: usize) -> u128 {
    ((aad as u128 * 8) << 64) | (data as u128 * 8)
}

#[cfg(test)]
mod tests;
