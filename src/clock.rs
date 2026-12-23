//! NTP-style offset estimation between two peers, carried in ordinary datagrams.
//!
//! Each endpoint keeps a [Clock](crate::clock::Clock) with a private epoch. One
//! side sends a probe from its [Prober](crate::clock::Prober), the other answers
//! with [Clock::reply](crate::clock::Clock::reply), and the prober turns the four
//! timestamps into an offset with an error bound. The bound relies on the peer
//! reporting honest timestamps. See `docs/clock.md` for the payload layout and
//! the exact assumptions.
//!
//! ```
//! use std::time::{Duration, Instant};
//! use velark::clock::{Clock, Config, Prober};
//!
//! let start = Instant::now();
//! let ms = |n| start + Duration::from_millis(n);
//! let mut prober = Prober::new(Clock::new(start), Config::default()).unwrap();
//! let peer = Clock::new(start);
//!
//! let probe = prober.probe(ms(10)).unwrap();
//! let reply = peer.reply(&probe, ms(15), ms(16)).unwrap();
//! let estimate = prober.accept(&reply, ms(21)).unwrap();
//! assert_eq!(estimate.delay, Duration::from_millis(10));
//! assert!(Duration::from_micros(estimate.offset.unsigned_abs()) <= estimate.uncertainty);
//! ```

use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

/// Exact size of both probe and reply payloads.
pub const PAYLOAD: usize = 22;
/// Largest timestamp accepted on the wire, in microseconds since an epoch.
/// Differences between two valid timestamps always fit in an `i64`.
pub const MAX_TIMESTAMP: u64 = (1 << 62) - 1;
/// Probes a [Prober] will keep unanswered at once.
pub const MAX_OUTSTANDING: usize = 16;
/// Largest sample window.
pub const MAX_WINDOW: usize = 64;
/// Largest configurable relative drift, one percent.
pub const MAX_DRIFT_PPM: u32 = 10_000;

const VERSION: u8 = 1;
const PROBE: u8 = 1;
const REPLY: u8 = 2;

/// A strictly parsed clock payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Payload {
    Probe {
        id: u32,
    },
    Reply {
        id: u32,
        /// When the probe arrived, on the responder's clock.
        received: u64,
        /// When the reply was built, on the responder's clock.
        sent: u64,
    },
}
impl Payload {
    /// Rejects wrong sizes, versions, kinds, nonzero probe padding and
    /// timestamps above [MAX_TIMESTAMP]. Reply ordering is checked by [Prober].
    pub fn parse(input: &[u8]) -> Option<Self> {
        let input: &[u8; PAYLOAD] = input.try_into().ok()?;
        let [version, kind, a, b, c, d, rest @ ..] = *input;
        if version != VERSION {
            return None;
        }
        let id = u32::from_be_bytes([a, b, c, d]);
        match kind {
            PROBE => (rest == [0; 16]).then_some(Self::Probe { id }),
            REPLY => {
                let (received, sent) = rest.split_first_chunk::<8>()?;
                let received = u64::from_be_bytes(*received);
                let sent = u64::from_be_bytes(sent.try_into().ok()?);
                (received <= MAX_TIMESTAMP && sent <= MAX_TIMESTAMP).then_some(Self::Reply {
                    id,
                    received,
                    sent,
                })
            }
            _ => None,
        }
    }

    fn encode(self) -> [u8; PAYLOAD] {
        let mut out = [0; PAYLOAD];
        out[0] = VERSION;
        match self {
            Self::Probe { id } => {
                out[1] = PROBE;
                out[2..6].copy_from_slice(&id.to_be_bytes());
            }
            Self::Reply { id, received, sent } => {
                out[1] = REPLY;
                out[2..6].copy_from_slice(&id.to_be_bytes());
                out[6..14].copy_from_slice(&received.to_be_bytes());
                out[14..].copy_from_slice(&sent.to_be_bytes());
            }
        }
        out
    }
}

/// Microsecond timestamps relative to a private epoch.
///
/// Use one per connection, shared by replies, probes and any timestamps sent
/// to the same peer. The values reveal only the time since the chosen epoch.
#[derive(Debug, Clone, Copy)]
pub struct Clock {
    epoch: Instant,
}
impl Clock {
    pub fn new(epoch: Instant) -> Self {
        Self { epoch }
    }

    /// Whole microseconds since the epoch. None before it or past [MAX_TIMESTAMP].
    pub fn stamp(&self, now: Instant) -> Option<u64> {
        let micros = now.checked_duration_since(self.epoch)?.as_micros();
        u64::try_from(micros).ok().filter(|&t| t <= MAX_TIMESTAMP)
    }

    /// Answer a probe. `received` is when it arrived and `now` is just before
    /// sending the reply. Returns None for anything other than a valid probe.
    pub fn reply(&self, probe: &[u8], received: Instant, now: Instant) -> Option<[u8; PAYLOAD]> {
        let Payload::Probe { id } = Payload::parse(probe)? else {
            return None;
        };
        if now < received {
            return None;
        }
        let reply = Payload::Reply {
            id,
            received: self.stamp(received)?,
            sent: self.stamp(now)?,
        };
        Some(reply.encode())
    }
}

/// Limits for a [Prober].
#[derive(Debug, Clone, Copy)]
pub struct Config {
    /// Assumed ceiling on the rate difference between the two clocks, at most
    /// [MAX_DRIFT_PPM]. The bound holds only while the real drift stays within it.
    pub drift_ppm: u32,
    /// Replies to probes older than this are rejected.
    pub timeout: Duration,
    /// Samples older than this are no longer used.
    pub max_age: Duration,
    /// Number of recent samples kept, 1 through [MAX_WINDOW].
    pub window: usize,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            drift_ppm: 200,
            timeout: Duration::from_secs(2),
            max_age: Duration::from_secs(60),
            window: 8,
        }
    }
}

/// Where the peer's clock stands relative to the local one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Estimate {
    /// Peer timestamp minus local timestamp, in microseconds.
    pub offset: i64,
    /// Round trip of the underlying exchange, excluding the peer's turnaround.
    pub delay: Duration,
    /// The true offset is within this distance of `offset`, under the
    /// assumptions in `docs/clock.md`.
    pub uncertainty: Duration,
    /// Time since the underlying exchange completed.
    pub age: Duration,
}

/// A peer timestamp expressed on the local monotonic clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalTime {
    pub at: Instant,
    pub uncertainty: Duration,
}

/// Why a reply did not become a sample.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refused {
    /// Not a valid reply payload.
    Malformed,
    /// No such probe is outstanding, including duplicates of accepted replies.
    Unsolicited,
    /// The probe timed out before the reply arrived.
    Stale,
    /// The peer claims to have sent the reply before receiving the probe.
    Reversed,
    /// The peer's turnaround exceeds the round trip, or local time ran backwards.
    Impossible,
}

/// The offset interval established by one exchange, valid at local time `at`.
#[derive(Debug, Clone, Copy)]
struct Sample {
    low: i64,
    high: i64,
    at: u64,
    delay: u64,
}
impl Sample {
    fn midpoint(&self) -> i64 {
        self.low + (self.high - self.low) / 2
    }
    /// Half the interval, rounded up so the midpoint still covers both ends.
    fn radius(&self) -> u64 {
        (self.high - self.low).unsigned_abs().div_ceil(2)
    }
}

/// Sends probes, matches replies and keeps a bounded window of samples.
///
/// The estimate comes from the single sample with the smallest uncertainty
/// after ageing, which favors low-delay exchanges until drift outweighs them.
#[derive(Debug)]
pub struct Prober {
    clock: Clock,
    drift_ppm: u32,
    timeout: u64,
    max_age: u64,
    window: usize,
    next: u32,
    pending: VecDeque<(u32, u64)>,
    samples: VecDeque<Sample>,
    contradictions: u64,
}
impl Prober {
    /// None if the window or drift is out of range, or a duration is below 1 µs.
    pub fn new(clock: Clock, config: Config) -> Option<Self> {
        let micros = |d: Duration| u64::try_from(d.as_micros()).unwrap_or(u64::MAX);
        let (timeout, max_age) = (micros(config.timeout), micros(config.max_age));
        if !(1..=MAX_WINDOW).contains(&config.window)
            || config.drift_ppm > MAX_DRIFT_PPM
            || timeout == 0
            || max_age == 0
        {
            return None;
        }
        Some(Self {
            clock,
            drift_ppm: config.drift_ppm,
            timeout,
            max_age,
            window: config.window,
            next: 0,
            pending: VecDeque::with_capacity(MAX_OUTSTANDING),
            samples: VecDeque::with_capacity(config.window),
            contradictions: 0,
        })
    }

    /// Build the next probe. Send it at once, on an unordered channel.
    /// None while [MAX_OUTSTANDING] probes are unexpired, or outside the clock range.
    pub fn probe(&mut self, now: Instant) -> Option<[u8; PAYLOAD]> {
        let sent = self.clock.stamp(now)?;
        let timeout = self.timeout;
        self.pending
            .retain(|&(_, then)| sent.saturating_sub(then) <= timeout);
        if self.pending.len() >= MAX_OUTSTANDING {
            return None;
        }
        let id = self.next;
        self.next = id.wrapping_add(1);
        self.pending.push_back((id, sent));
        Some(Payload::Probe { id }.encode())
    }

    /// Match a reply received at `now` and add it to the window. Returns what
    /// this exchange alone establishes. A matched probe is consumed even when
    /// the reply is refused.
    pub fn accept(&mut self, reply: &[u8], now: Instant) -> Result<Estimate, Refused> {
        let Some(Payload::Reply { id, received, sent }) = Payload::parse(reply) else {
            return Err(Refused::Malformed);
        };
        let index = self
            .pending
            .iter()
            .position(|&(p, _)| p == id)
            .ok_or(Refused::Unsolicited)?;
        let (_, origin) = self.pending.remove(index).ok_or(Refused::Unsolicited)?;
        let arrived = self.clock.stamp(now).ok_or(Refused::Impossible)?;
        let round_trip = arrived.checked_sub(origin).ok_or(Refused::Impossible)?;
        if round_trip > self.timeout {
            return Err(Refused::Stale);
        }
        let turnaround = sent.checked_sub(received).ok_or(Refused::Reversed)?;
        // All four values are at most MAX_TIMESTAMP, so these cannot overflow.
        // One microsecond on each side covers truncation. The upper end also
        // allows for drift while the probe was in flight.
        let low = sent as i64 - arrived as i64 - 1;
        let high = (received as i64 - origin as i64)
            .saturating_add(1 + self.drift(round_trip.saturating_add(1)) as i64);
        if low > high {
            return Err(Refused::Impossible);
        }
        let sample = Sample {
            low,
            high,
            at: arrived,
            delay: round_trip.saturating_sub(turnaround),
        };
        self.insert(sample);
        Ok(self.describe(&sample, arrived))
    }

    /// The best current estimate, or None without a sample younger than the
    /// configured maximum age.
    pub fn estimate(&self, now: Instant) -> Option<Estimate> {
        let now = self.clock.stamp(now)?;
        Some(self.describe(self.best(now)?, now))
    }

    /// Place a peer timestamp on the local clock, as estimated at `now`.
    /// The uncertainty grows with the distance between the event and the sample.
    /// None without a usable estimate or if the instant cannot be represented.
    pub fn to_local(&self, remote: u64, now: Instant) -> Option<LocalTime> {
        if remote > MAX_TIMESTAMP {
            return None;
        }
        let sample = self.best(self.clock.stamp(now)?)?;
        let local = (remote as i64).checked_sub(sample.midpoint())?;
        let offset = Duration::from_micros(local.unsigned_abs());
        let at = if local < 0 {
            self.clock.epoch.checked_sub(offset)?
        } else {
            self.clock.epoch.checked_add(offset)?
        };
        let radius = sample.radius();
        let distance = local.abs_diff(sample.at as i64);
        // The event's true time is itself uncertain, hence the division.
        let spread = u128::from(radius.saturating_add(self.drift(distance))) * 1_000_000;
        let spread = spread.div_ceil(u128::from(1_000_000 - self.drift_ppm));
        // One more microsecond for truncation of the peer's timestamp.
        let uncertainty = u64::try_from(spread).unwrap_or(u64::MAX).saturating_add(1);
        Some(LocalTime {
            at,
            uncertainty: Duration::from_micros(uncertainty),
        })
    }

    /// Older samples discarded because a newer one could not agree with them.
    /// Any increase means an assumption behind the bound was broken.
    pub fn contradictions(&self) -> u64 {
        self.contradictions
    }

    fn drift(&self, elapsed: u64) -> u64 {
        let drift = (u128::from(elapsed) * u128::from(self.drift_ppm)).div_ceil(1_000_000);
        u64::try_from(drift).unwrap_or(u64::MAX)
    }

    /// How far a sample's interval widens between its own time and `now`.
    fn ageing(&self, sample: &Sample, now: u64) -> u64 {
        self.drift(sample.at.abs_diff(now).saturating_add(1))
    }

    fn insert(&mut self, new: Sample) {
        let mut kept = std::mem::take(&mut self.samples);
        kept.retain(|old| new.at.abs_diff(old.at) <= self.max_age);
        let before = kept.len();
        kept.retain(|old| {
            let wider = self.ageing(old, new.at) as i64;
            old.low.saturating_sub(wider) <= new.high && new.low <= old.high.saturating_add(wider)
        });
        let dropped = (before - kept.len()) as u64;
        self.contradictions = self.contradictions.saturating_add(dropped);
        if kept.len() >= self.window {
            kept.pop_front();
        }
        kept.push_back(new);
        self.samples = kept;
    }

    fn best(&self, now: u64) -> Option<&Sample> {
        self.samples
            .iter()
            .rev()
            .filter(|s| s.at.abs_diff(now) <= self.max_age)
            .min_by_key(|s| s.radius().saturating_add(self.ageing(s, now)))
    }

    fn describe(&self, sample: &Sample, now: u64) -> Estimate {
        let uncertainty = sample.radius().saturating_add(self.ageing(sample, now));
        Estimate {
            offset: sample.midpoint(),
            delay: Duration::from_micros(sample.delay),
            uncertainty: Duration::from_micros(uncertainty),
            age: Duration::from_micros(sample.at.abs_diff(now)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probe_ids_wrap() {
        let start = Instant::now();
        let clock = Clock::new(start);
        let mut prober = Prober::new(clock, Config::default()).unwrap();
        prober.next = u32::MAX;
        let last = prober.probe(start).unwrap();
        let first = prober.probe(start).unwrap();
        assert_eq!(Payload::parse(&last), Some(Payload::Probe { id: u32::MAX }));
        assert_eq!(Payload::parse(&first), Some(Payload::Probe { id: 0 }));
        for probe in [first, last] {
            let reply = clock.reply(&probe, start, start).unwrap();
            assert!(prober.accept(&reply, start).is_ok());
            assert_eq!(prober.accept(&reply, start), Err(Refused::Unsolicited));
        }
    }
}
