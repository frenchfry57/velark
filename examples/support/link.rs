//! Seeded model of one direction of an impaired link. It never looks inside a
//! datagram and does no I/O: callers pass time in as a duration since their epoch.
use std::{
    cmp::Reverse,
    collections::{BinaryHeap, VecDeque},
    time::Duration,
};

/// IPv4 and UDP header bytes charged against the bandwidth cap for each datagram.
pub const OVERHEAD: usize = 28;
/// Datagrams the delay line may hold, whatever the configuration.
pub const MAX_HELD: usize = 4096;
/// Payload bytes the delay line may hold.
pub const MAX_HELD_BYTES: usize = 4 << 20;

/// SplitMix64. Repeatable across platforms, not cryptographic.
#[derive(Clone)]
pub struct Rng(u64);
impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    /// Uniform in [0, 1).
    pub fn unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// An independent seed for a numbered purpose.
pub fn derive(seed: u64, n: u64) -> u64 {
    Rng::new(seed ^ Rng::new(n).next_u64()).next_u64()
}

/// Impairment applied to one direction.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Impairment {
    /// Fixed propagation delay.
    pub delay: Duration,
    /// Largest extra delay. It moves linearly between seeded uniform values
    /// drawn once per `jitter_period`, so packets keep their order while the
    /// jitter is no larger than the period.
    pub jitter: Duration,
    pub jitter_period: Duration,
    /// Independent loss probability.
    pub loss: f64,
    /// Per-packet probability of entering and leaving the burst state.
    pub burst_enter: f64,
    pub burst_exit: f64,
    /// Loss probability while in the burst state.
    pub burst_loss: f64,
    /// Probability that a packet is held back so that later ones overtake it.
    pub reorder: f64,
    pub reorder_delay: Duration,
    /// Bytes per second including `OVERHEAD`; zero leaves the link uncapped.
    pub rate: u64,
    /// Drop-tail queue ahead of the cap, in bytes including `OVERHEAD`. The
    /// datagram being serialized counts against it.
    pub queue: usize,
}
impl Impairment {
    pub const NONE: Self = Self {
        delay: Duration::ZERO,
        jitter: Duration::ZERO,
        jitter_period: Duration::from_millis(50),
        loss: 0.0,
        burst_enter: 0.0,
        burst_exit: 1.0,
        burst_loss: 0.0,
        reorder: 0.0,
        reorder_delay: Duration::ZERO,
        rate: 0,
        queue: 0,
    };
}

/// What happened to the datagrams offered to one direction.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub offered: u64,
    pub offered_bytes: u64,
    pub random_loss: u64,
    pub burst_loss: u64,
    pub queue_drop: u64,
    /// Refused by the delay line's own memory bound, not by the modelled link.
    pub overflow: u64,
    pub held_back: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fate {
    /// Release at this time.
    Deliver(Duration),
    Lost,
    QueueFull,
}

/// Decisions for one direction. Packet `n` receives the same loss and reorder
/// draws for a given seed, however the arrivals are timed. Queue drops depend on
/// arrival times, and jitter depends on when the packet leaves the queue.
#[derive(Clone)]
pub struct Link {
    set: Impairment,
    seed: u64,
    rng: Rng,
    bursting: bool,
    origin: Duration,
    free_at: Duration,
    backlog: VecDeque<(Duration, usize)>,
    backlog_bytes: usize,
    in_order: Duration,
    pub counts: Counts,
}
impl Link {
    pub fn new(set: Impairment, seed: u64, now: Duration) -> Self {
        for p in [
            set.loss,
            set.burst_enter,
            set.burst_exit,
            set.burst_loss,
            set.reorder,
        ] {
            assert!((0.0..=1.0).contains(&p), "probability out of range");
        }
        assert!(
            set.jitter.is_zero() || !set.jitter_period.is_zero(),
            "jitter needs a period"
        );
        Self {
            set,
            seed,
            rng: Rng::new(seed),
            bursting: false,
            origin: now,
            free_at: now,
            backlog: VecDeque::new(),
            backlog_bytes: 0,
            in_order: Duration::ZERO,
            counts: Counts::default(),
        }
    }

    /// Bytes waiting for or using the capped link at the last offer.
    #[allow(dead_code, reason = "read by tests/impair.rs")]
    pub fn backlog(&self) -> usize {
        self.backlog_bytes
    }

    pub fn offer(&mut self, len: usize, now: Duration) -> Fate {
        self.counts.offered += 1;
        self.counts.offered_bytes += len as u64;
        // Always four draws, so one packet's outcome never shifts the next.
        let [transition, random, burst, reorder] = std::array::from_fn(|_| self.rng.unit());
        self.bursting = if self.bursting {
            transition >= self.set.burst_exit
        } else {
            transition < self.set.burst_enter
        };
        let mut departs = now;
        if self.set.rate > 0 {
            while let Some(&(done, bytes)) = self.backlog.front()
                && done <= now
            {
                self.backlog.pop_front();
                self.backlog_bytes -= bytes;
            }
            let wire = len.saturating_add(OVERHEAD);
            if wire > self.set.queue.saturating_sub(self.backlog_bytes) {
                self.counts.queue_drop += 1;
                return Fate::QueueFull;
            }
            let nanos = (wire as u128 * 1_000_000_000).div_ceil(u128::from(self.set.rate));
            self.free_at = self.free_at.max(now)
                + Duration::from_nanos(u64::try_from(nanos).unwrap_or(u64::MAX));
            self.backlog.push_back((self.free_at, wire));
            self.backlog_bytes += wire;
            departs = self.free_at;
        }
        // Lost packets have already used capacity, as on a radio link.
        if random < self.set.loss {
            self.counts.random_loss += 1;
            return Fate::Lost;
        }
        if self.bursting && burst < self.set.burst_loss {
            self.counts.burst_loss += 1;
            return Fate::Lost;
        }
        let mut at = departs + self.set.delay + self.wobble(departs);
        if reorder < self.set.reorder {
            self.counts.held_back += 1;
            at += self.set.reorder_delay;
        } else {
            at = at.max(self.in_order);
            self.in_order = at;
        }
        Fate::Deliver(at)
    }

    fn wobble(&self, at: Duration) -> Duration {
        if self.set.jitter.is_zero() {
            return Duration::ZERO;
        }
        let t = at.saturating_sub(self.origin).as_nanos();
        let period = self.set.jitter_period.as_nanos();
        let slot = (t / period) as u64;
        let along = (t % period) as f64 / period as f64;
        let anchor = |n| Rng::new(derive(self.seed, n)).unit();
        let (a, b) = (anchor(slot), anchor(slot.wrapping_add(1)));
        self.set.jitter.mul_f64(a + (b - a) * along)
    }
}

struct Held {
    at: Duration,
    order: u64,
    data: Vec<u8>,
}
impl PartialEq for Held {
    fn eq(&self, other: &Self) -> bool {
        (self.at, self.order) == (other.at, other.order)
    }
}
impl Eq for Held {}
impl PartialOrd for Held {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Held {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.at, self.order).cmp(&(other.at, other.order))
    }
}

/// A link plus the bounded delay line holding the datagrams in flight on it.
pub struct Pipe {
    link: Link,
    line: BinaryHeap<Reverse<Held>>,
    bytes: usize,
    order: u64,
}
impl Pipe {
    pub fn new(set: Impairment, seed: u64) -> Self {
        Self {
            link: Link::new(set, seed, Duration::ZERO),
            line: BinaryHeap::new(),
            bytes: 0,
            order: 0,
        }
    }
    /// Start a fresh decision sequence and counters. Datagrams already in flight
    /// still arrive, and later ones do not overtake them.
    pub fn reset(&mut self, set: Impairment, seed: u64, now: Duration) {
        let in_order = self.link.in_order;
        self.link = Link::new(set, seed, now);
        self.link.in_order = in_order;
    }
    pub fn counts(&self) -> Counts {
        self.link.counts
    }
    /// Datagrams and bytes currently in the delay line.
    #[allow(dead_code, reason = "read by tests/impair.rs")]
    pub fn held(&self) -> (usize, usize) {
        (self.line.len(), self.bytes)
    }
    pub fn offer(&mut self, data: &[u8], now: Duration) {
        let Fate::Deliver(at) = self.link.offer(data.len(), now) else {
            return;
        };
        if self.line.len() >= MAX_HELD || data.len() > MAX_HELD_BYTES - self.bytes {
            self.link.counts.overflow += 1;
            return;
        }
        self.bytes += data.len();
        self.order += 1;
        self.line.push(Reverse(Held {
            at,
            order: self.order,
            data: data.to_vec(),
        }));
    }
    pub fn next_due(&self) -> Option<Duration> {
        self.line.peek().map(|h| h.0.at)
    }
    pub fn pop_due(&mut self, now: Duration) -> Option<Vec<u8>> {
        if self.next_due()? > now {
            return None;
        }
        let Reverse(held) = self.line.pop()?;
        self.bytes -= held.data.len();
        Some(held.data)
    }
}
