//! Packet protection. This module owns the send counter, so a nonce cannot repeat.
use crate::time::{Duration, Instant};
use crate::wire::{HEADER, PKT_DATA, PKT_DATA_SHORT, SHORT_HEADER, TAG};
use velark_sys::{Aes256Gcm, Zeroizing};

/// Each key protects at most 2^20 packets, far below the AES-GCM usage limit.
pub(crate) const EPOCH_BITS: u32 = 20;
/// Keys are also replaced after this much time in use.
pub(crate) const REKEY_AFTER: Duration = Duration::from_secs(120);
/// How long the previous epoch's key survives to admit reordered packets.
pub(crate) const KEY_GRACE: Duration = Duration::from_secs(3);
/// Changes of keys taken from a peer in a row. Each one costs far more than a packet does. Of an
/// honest peer, which changes by time, they are what it sends in two hours. So many may have waited
/// for us if we slept.
const CHANGES_AT_ONCE: u32 = 64;
/// And one more for each time this has passed. No peer sends 2^20 packets in it.
const CHANGE_EVERY: Duration = Duration::from_millis(10);
/// Refuse to send near counter exhaustion. Unreachable in practice.
const PN_LIMIT: u64 = 1 << 62;

fn expand<const N: usize>(secret: &[u8; 32], label: &[u8], context: &[u8]) -> Zeroizing<[u8; N]> {
    velark_sys::expand(secret, &[label, context])
}

struct Epoch {
    number: u64,
    secret: Zeroizing<[u8; 32]>,
    key: Aes256Gcm,
    iv: [u8; 12],
}
impl Epoch {
    fn new(number: u64, secret: Zeroizing<[u8; 32]>) -> Self {
        let key = expand::<32>(&secret, b"velark-native/1 key", &[]);
        let iv = expand::<12>(&secret, b"velark-native/1 iv", &[]);
        Self {
            number,
            secret,
            key: Aes256Gcm::new(&key),
            iv: *iv,
        }
    }
    /// Bind the traffic secret to the complete handshake transcript.
    fn first(split: &[u8; 32], transcript: &[u8]) -> Self {
        Self::new(0, expand(split, b"velark-native/1 traffic", transcript))
    }
    fn next(&self) -> Self {
        let secret = expand(&self.secret, b"velark-native/1 update", &[]);
        Self::new(self.number + 1, secret)
    }
    fn nonce(&self, pn: u64) -> [u8; 12] {
        let mut n = self.iv;
        for (a, b) in n[4..].iter_mut().zip(pn.to_be_bytes()) {
            *a ^= b;
        }
        n
    }
}

pub(crate) struct Sealer {
    epoch: Epoch,
    next_pn: u64,
    since: Instant,
    /// Numbers left out by the last change of keys.
    gap: (u64, u64),
}
impl Sealer {
    pub fn new(split: &[u8; 32], transcript: &[u8], now: Instant) -> Self {
        Self {
            epoch: Epoch::first(split, transcript),
            next_pn: 0,
            since: now,
            gap: (0, 0),
        }
    }
    pub fn next_pn(&self) -> u64 {
        self.next_pn
    }
    /// The number `seal` would use at `now`.
    #[inline(always)]
    pub fn upcoming(&self, now: Instant) -> u64 {
        if now.saturating_duration_since(self.since) < REKEY_AFTER {
            return self.next_pn;
        }
        self.next_pn.max((self.epoch.number + 1) << EPOCH_BITS)
    }
    /// The newest packet sent whose number ends in these bits.
    pub fn sent(&self, low: u16) -> Option<u64> {
        let below = |end: u64| {
            let last = end.checked_sub(1)?;
            last.checked_sub((last as u16).wrapping_sub(low).into())
        };
        let pn = below(self.next_pn)?;
        match (self.gap.0..self.gap.1).contains(&pn) {
            true => below(self.gap.0),
            false => Some(pn),
        }
    }
    /// The first number after the last change of keys, or 0 before the first change.
    pub fn changed(&self) -> u64 {
        self.gap.1
    }
    /// Whether `low` may as well name a packet from before the last change of keys, if the
    /// peer can report nothing older than `known`.
    pub fn ambiguous(&self, low: u16, known: u64) -> bool {
        let Some(last) = self.gap.0.checked_sub(1) else {
            return false;
        };
        let old = last.checked_sub((last as u16).wrapping_sub(low).into());
        self.sent(low).is_some_and(|pn| pn >= self.gap.1) && old.is_some_and(|pn| pn >= known)
    }
    /// Change keys with the next packet.
    #[cfg(test)]
    pub fn wear_out(&mut self) {
        self.since = self.since - REKEY_AFTER;
    }
    /// Leave a deliberate gap so acknowledgements of unsent packets are detectable.
    pub fn skip(&mut self) -> u64 {
        self.next_pn += 1;
        self.next_pn - 1
    }
    /// Protect `buf[head..end]` in place. Returns the packet number and total length. With
    /// a `SHORT_HEADER` the peer must be able to tell the number from its low 16 bits.
    #[inline(always)]
    pub fn seal(
        &mut self,
        now: Instant,
        cid: u32,
        buf: &mut [u8],
        head: usize,
        end: usize,
    ) -> Option<(u64, usize)> {
        let pn = self.upcoming(now);
        if pn >= PN_LIMIT {
            return None;
        }
        if pn >> EPOCH_BITS != self.epoch.number {
            self.epoch = self.epoch.next();
            self.since = now;
            self.gap = (self.next_pn, pn);
        }
        debug_assert_eq!(pn >> EPOCH_BITS, self.epoch.number);
        // Consumed before use: no failure below can make this number available again.
        self.next_pn = pn + 1;
        debug_assert!(head == HEADER || head == SHORT_HEADER);
        let (head, rest) = buf.split_at_mut(head);
        let low = (pn as u32).to_be_bytes();
        head[1..5].copy_from_slice(&cid.to_be_bytes());
        if head.len() == HEADER {
            head[0] = PKT_DATA;
            head[5..].copy_from_slice(&low);
        } else {
            head[0] = PKT_DATA_SHORT;
            head[5..].copy_from_slice(&low[2..]);
        }
        let (plain, rest) = rest.split_at_mut(end - head.len());
        let nonce = self.epoch.nonce(pn);
        let tag = self.epoch.key.seal(&nonce, head, plain);
        rest[..TAG].copy_from_slice(&tag);
        Some((pn, end + TAG))
    }
}

pub(crate) struct Opener {
    current: Epoch,
    /// Derived on demand. Holding it cannot advance state until a packet authenticates.
    next: Option<Epoch>,
    previous: Option<(Epoch, Instant)>,
    /// When all changes of keys so far have been made up for.
    settled: Option<Instant>,
}
impl Opener {
    pub fn new(split: &[u8; 32], transcript: &[u8]) -> Self {
        Self {
            current: Epoch::first(split, transcript),
            next: None,
            previous: None,
            settled: None,
        }
    }
    /// Authenticate and decrypt a data packet in place.
    #[inline(always)]
    pub fn open<'a>(
        &mut self,
        now: Instant,
        pn: u64,
        packet: &'a mut [u8],
        head: usize,
    ) -> Option<&'a [u8]> {
        let (head, body) = packet.split_at_mut_checked(head)?;
        let number = pn >> EPOCH_BITS;
        let epoch = if number == self.current.number {
            &self.current
        } else if number == self.current.number + 1 {
            // Before the keys are derived, since that is what costs.
            if self.owed(now) >= CHANGE_EVERY * CHANGES_AT_ONCE {
                return None;
            }
            self.next.get_or_insert_with(|| self.current.next())
        } else {
            let (old, _) = self.previous.as_ref()?;
            (old.number == number).then_some(old)?
        };
        let nonce = epoch.nonce(pn);
        let (body, tag) = body.split_last_chunk_mut()?;
        if !epoch.key.open(&nonce, head, body, tag) {
            return None;
        }
        if number > self.current.number
            && let Some(next) = self.next.take()
        {
            let old = std::mem::replace(&mut self.current, next);
            self.previous = Some((old, now + KEY_GRACE));
            self.settled = Some(now + self.owed(now) + CHANGE_EVERY);
        }
        Some(body)
    }
    fn owed(&self, now: Instant) -> Duration {
        let settled = self.settled.unwrap_or(now);
        settled.saturating_duration_since(now)
    }
    /// When the previous key must be erased.
    pub fn expiry(&self) -> Option<Instant> {
        self.previous.as_ref().map(|(_, at)| *at)
    }
    pub fn expire(&mut self, now: Instant) {
        if self.expiry().is_some_and(|at| at <= now) {
            self.previous = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pair(now: Instant) -> (Sealer, Opener) {
        (
            Sealer::new(&[7; 32], b"h", now),
            Opener::new(&[7; 32], b"h"),
        )
    }
    fn seal(s: &mut Sealer, now: Instant) -> (u64, Vec<u8>) {
        seal_with(s, now, HEADER)
    }
    fn seal_with(s: &mut Sealer, now: Instant, head: usize) -> (u64, Vec<u8>) {
        let expected = s.upcoming(now);
        let mut buf = vec![0xaa; head + 5 + TAG];
        let (pn, n) = s.seal(now, 1, &mut buf, head, head + 5).unwrap();
        assert_eq!((pn, n), (expected, buf.len()));
        (pn, buf)
    }

    #[test]
    fn every_byte_is_authenticated() {
        let now = Instant::now();
        let (mut s, mut o) = pair(now);
        for head in [HEADER, SHORT_HEADER] {
            let (pn, good) = seal_with(&mut s, now, head);
            for i in 0..good.len() {
                let mut bad = good.clone();
                bad[i] ^= 1;
                assert!(o.open(now, pn, &mut bad, head).is_none(), "byte {i}");
            }
            for n in 0..good.len() {
                assert!(o.open(now, pn, &mut good.clone()[..n], head).is_none());
            }
            assert!(o.open(now, pn + 1, &mut good.clone(), head).is_none());
            assert_eq!(o.open(now, pn, &mut good.clone(), head).unwrap(), [0xaa; 5]);
        }
    }

    #[test]
    fn rekeys_by_count_and_time_and_erases_old_keys() {
        let now = Instant::now();
        let (mut s, mut o) = pair(now);
        let (old_pn, old) = seal(&mut s, now);
        s.next_pn = (1 << EPOCH_BITS) - 1;
        let (a, mut pa) = seal(&mut s, now);
        let (b, mut pb) = seal(&mut s, now);
        assert_eq!((a >> EPOCH_BITS, b >> EPOCH_BITS), (0, 1));
        // A forged packet for the next epoch must not advance the receiver.
        let mut forged = pb.clone();
        forged[HEADER] ^= 1;
        assert!(o.open(now, b, &mut forged, HEADER).is_none());
        assert_eq!(o.current.number, 0);
        assert!(o.open(now, b, &mut pb, HEADER).is_some());
        assert_eq!(o.current.number, 1);
        // Reordered packets from the old epoch stay readable, then the key is gone.
        assert!(o.open(now, a, &mut pa, HEADER).is_some());
        o.expire(now + KEY_GRACE);
        assert!(o.open(now, old_pn, &mut old.clone(), HEADER).is_none());
        let later = now + REKEY_AFTER;
        let (c, mut pc) = seal(&mut s, later);
        assert_eq!(c, 2 << EPOCH_BITS);
        assert!(o.open(later, c, &mut pc, HEADER).is_some());
        assert_eq!(seal(&mut s, later).0, c + 1);
    }

    #[test]
    fn packet_numbers_never_repeat() {
        let now = Instant::now();
        let (mut s, _) = pair(now);
        let mut last = None;
        for i in 0..5000u32 {
            if i % 7 == 0 {
                s.skip();
            }
            let at = now + Duration::from_secs(i.into());
            let (pn, _) = seal(&mut s, at);
            assert!(last.is_none_or(|l| pn > l));
            last = Some(pn);
        }
        s.next_pn = PN_LIMIT;
        s.epoch.number = PN_LIMIT >> EPOCH_BITS;
        assert!(s.seal(now, 1, &mut [0; 64], HEADER, 20).is_none());
    }

    /// Seal packets, each after the longest use of a key.
    fn changes(s: &mut Sealer, at: &mut Instant, count: u32) -> Vec<(u64, Vec<u8>)> {
        let one = |_| {
            *at += REKEY_AFTER;
            seal(s, *at)
        };
        (0..count).map(one).collect()
    }

    #[test]
    fn a_peer_that_changes_keys_all_the_time_is_slowed_down() {
        let now = Instant::now();
        let (mut s, mut o) = pair(now);
        let mut theirs = now;
        for (pn, mut packet) in changes(&mut s, &mut theirs, CHANGES_AT_ONCE) {
            assert!(o.open(now, pn, &mut packet, HEADER).is_some());
        }
        // Without a change there is no limit.
        for _ in 0..1000 {
            let (pn, mut packet) = seal(&mut s, theirs);
            assert!(o.open(now, pn, &mut packet, HEADER).is_some());
        }
        let more = changes(&mut s, &mut theirs, 2);
        let mut open = |at, i: usize| {
            let (pn, packet) = &more[i];
            o.open(at, *pn, &mut packet.clone(), HEADER).is_some()
        };
        assert!(!open(now, 0));
        // It is like a loss: what repeats it gets through a little later.
        let later = now + CHANGE_EVERY;
        assert!(open(later, 0));
        assert!(!open(later, 1));
        assert!(o.next.is_none(), "it derived keys for a packet it refused");
    }

    #[test]
    fn honest_changes_of_keys_stay_below_the_limit() {
        // Almost two hours of packets that all waited while we slept.
        let mut at = Instant::now();
        let (mut s, mut o) = pair(at);
        for (pn, mut packet) in changes(&mut s, &mut at, 58) {
            assert!(o.open(at, pn, &mut packet, HEADER).is_some());
        }
        // Then a hundred million packets a second.
        for _ in 0..1000 {
            at += Duration::from_micros(10_500);
            s.next_pn = (s.epoch.number + 1) << EPOCH_BITS;
            let (pn, mut packet) = seal(&mut s, at);
            assert!(o.open(at, pn, &mut packet, HEADER).is_some());
        }
    }

    /// Acknowledgements carry 16 bits of a packet number, and a change of keys skips many.
    #[test]
    fn sixteen_bits_name_the_newest_packet_sent_with_them() {
        let now = Instant::now();
        let (mut s, _) = pair(now);
        assert_eq!(s.sent(0), None);
        for _ in 0..70_000 {
            s.next_pn += 1;
        }
        assert_eq!(s.sent(69_999u32 as u16), Some(69_999));
        assert_eq!(s.sent(70_000u32 as u16), Some(70_000 - (1 << 16)));
        assert_eq!(s.upcoming(now), 70_000);
        let later = now + REKEY_AFTER;
        assert_eq!(s.upcoming(later), 1 << EPOCH_BITS);
        let (pn, _) = seal(&mut s, later);
        assert_eq!(pn, 1 << EPOCH_BITS);
        assert_eq!(s.sent(0), Some(pn));
        // Numbers that were never used cannot be meant.
        assert_eq!(s.sent(69_999u32 as u16), Some(69_999));
        assert_eq!(s.sent(u16::MAX), Some(u16::MAX.into()));
    }
}
