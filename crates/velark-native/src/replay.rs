//! Received-packet window. The same bitmap answers replay checks and builds ACKs.
use crate::wire::ACK_WORDS;

pub(crate) struct Window<const WORDS: usize = 16> {
    /// One past the highest packet number accepted.
    next: u64,
    bits: [u64; WORDS],
}
impl<const WORDS: usize> Default for Window<WORDS> {
    fn default() -> Self {
        Self {
            next: 0,
            bits: [0; WORDS],
        }
    }
}
impl<const WORDS: usize> Window<WORDS> {
    /// One word is sacrificed so advancing can clear whole words (RFC 6479).
    const SPAN: u64 = (WORDS as u64 - 1) * 64;
    pub fn next(&self) -> u64 {
        self.next
    }

    /// True if `pn` is neither a duplicate nor older than the window.
    #[inline(always)]
    pub fn fresh(&self, pn: u64) -> bool {
        pn >= self.next
            || (self.next - pn <= Self::SPAN
                && self.bits[(pn >> 6) as usize % WORDS] & (1 << (pn & 63)) == 0)
    }

    /// Record an authenticated packet. Call only after `fresh` and decryption succeed.
    #[inline(always)]
    pub fn commit(&mut self, pn: u64) {
        if pn >= self.next {
            // `next` may point at a word not yet entered, so clear from there.
            let first = self.next.div_ceil(64);
            let last = pn >> 6;
            if last >= first {
                for w in first..=last.min(first + WORDS as u64 - 1) {
                    self.bits[w as usize % WORDS] = 0;
                }
            }
            self.next = pn + 1;
        }
        self.bits[(pn >> 6) as usize % WORDS] |= 1 << (pn & 63);
    }

    /// The oldest number that it can tell of.
    pub fn oldest(&self) -> u64 {
        self.next.saturating_sub(Self::SPAN)
    }
    /// The highest packet up to `pn` that arrived, if it is not too old to tell.
    pub fn highest(&self, pn: u64) -> Option<u64> {
        let here = |n: &u64| self.bits[(n >> 6) as usize % WORDS] >> (n & 63) & 1 == 1;
        (self.oldest()..self.next.min(pn + 1)).rev().find(here)
    }

    /// Bitmap counting down from the highest packet: bit `i` is `highest - i`.
    /// At most `most` words, and the second value is how many carry information.
    #[inline(always)]
    pub fn ack(&self, most: usize) -> ([u64; ACK_WORDS], usize) {
        self.ack_below(self.next, most)
    }
    /// The same counting down from `next - 1`, which must not be older than the window.
    #[inline(always)]
    pub fn ack_below(&self, next: u64, most: usize) -> ([u64; ACK_WORDS], usize) {
        let mut out = [0; ACK_WORDS];
        let mut len = 1;
        for (k, slot) in out.iter_mut().take(most).enumerate() {
            let Some(hi) = next.checked_sub(1 + 64 * k as u64) else {
                break;
            };
            let (word, shift) = ((hi >> 6) as usize, (63 - (hi & 63)) as u32);
            // Older words have made room for newer ones.
            let kept = |word: usize| word + WORDS > ((self.next - 1) >> 6) as usize;
            if !kept(word) {
                break;
            }
            let mut v = self.bits[word % WORDS] << shift;
            if shift > 0 && hi >= 64 && kept(word - 1) {
                v |= self.bits[(word - 1) % WORDS] >> (64 - shift);
            }
            *slot = v.reverse_bits();
            if v != 0 {
                len = k + 1;
            }
        }
        (out, len)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_a_naive_model() {
        let mut w: Window = Window::default();
        let mut seen = std::collections::HashSet::new();
        let (mut x, mut base) = (7u64, 0u64);
        for _ in 0..200_000 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let pn = match x % 1000 {
                0 => base + 5000,
                1 => base + 64 * (x >> 32 & 31),
                _ => (base + 40).saturating_sub(x >> 32 & 1100),
            };
            let expected =
                pn >= w.next || (w.next - pn <= Window::<16>::SPAN && !seen.contains(&pn));
            assert_eq!(w.fresh(pn), expected, "pn {pn} next {}", w.next);
            if expected {
                w.commit(pn);
                seen.insert(pn);
                base = w.next;
                assert!(!w.fresh(pn));
            }
            let (words, len) = w.ack(ACK_WORDS);
            assert!((1..=ACK_WORDS).contains(&len));
            assert_eq!(words[0] & 1, 1);
            // The same from further down, as far as the window goes.
            let from = w.next.saturating_sub(1 + (x >> 40) % 1100);
            let oldest = w.next.saturating_sub(Window::<16>::SPAN);
            let highest = (oldest..=from).rev().find(|p| seen.contains(p));
            assert_eq!(w.highest(from), highest);
            if let Some(top) = highest {
                let (words, len) = w.ack_below(top + 1, ACK_WORDS);
                assert_eq!(words[0] & 1, 1);
                assert!(words[len..].iter().all(|w| *w == 0));
                for i in 0..64 * ACK_WORDS as u64 {
                    let here = words[i as usize / 64] >> (i % 64) & 1 == 1;
                    let arrived = top.checked_sub(i).is_some_and(|p| seen.contains(&p));
                    assert!(arrived || !here, "{top} - {i} never arrived");
                    let sure = top.checked_sub(i).is_some_and(|p| p >= oldest);
                    assert!(here || !arrived || !sure, "{top} - {i} is missing");
                }
            }
            for i in 0..64 * ACK_WORDS as u64 {
                let bit = words[i as usize / 64] >> (i % 64) & 1 == 1;
                let want = (w.next - 1)
                    .checked_sub(i)
                    .is_some_and(|p| seen.contains(&p));
                assert_eq!(bit, want);
            }
        }
    }
}
