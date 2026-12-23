//! Advises an encoder how many bytes per second to produce.
//!
//! The controller only reads measurements. It never sends, and it neither
//! replaces nor bypasses QUIC congestion control. It has been exercised in
//! simulation and has not been tuned on real networks.
//!
//! ```
//! use std::time::Instant;
//! use velark::{metrics::Path, rate::{Config, Controller, Signals}};
//!
//! let mut controller = Controller::new(Config::new(50_000, 2_000_000)).unwrap();
//! // A few times a second, pass Path::snapshot(&connection).
//! let advice = controller.observe(Path::default(), Signals::default(), Instant::now());
//! assert_eq!(advice.target, 50_000);
//! ```
use crate::metrics::Path;
use std::time::{Duration, Instant};

/// Observations closer together than this are merged into the next one.
const MIN_INTERVAL: Duration = Duration::from_millis(100);
/// A longer silence than this breaks any run of congested observations.
const MAX_GAP: Duration = Duration::from_secs(5);
/// Longest interval one increase step is credited for.
const MAX_STEP: Duration = Duration::from_secs(2);
/// Shortest pause between two back-offs, so the previous one can take effect.
const SETTLE: Duration = Duration::from_millis(400);
/// Consecutive congested observations needed before backing off.
const SUSTAIN: u8 = 2;
/// Delay verdicts with an unmoved queue after which the path itself has changed.
const UNMOVED: u8 = 3;

/// Limits and tuning. Rates are application bytes per second.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct Config {
    /// The target never drops below this, whatever the path reports.
    pub floor: u64,
    /// The target never rises above this.
    pub ceiling: u64,
    /// Target before the first back-off or increase.
    pub start: u64,
    /// RTT above the windowed minimum that counts as queueing.
    pub delay: Duration,
    /// How long a minimum RTT is remembered, at most.
    pub rtt_window: Duration,
    /// No increase for at least this long after a back-off.
    pub hold: Duration,
    /// Increase per second, as a percentage of the current target.
    pub increase_percent: u8,
    /// Share of the target kept by a back-off.
    pub backoff_percent: u8,
    /// Share of packets lost that counts as congestion. Half of it pauses increases.
    pub loss_percent: u8,
    /// Smallest number of sent packets from which loss is judged.
    pub min_packets: u64,
}
impl Config {
    /// Default tuning, starting at the floor.
    pub fn new(floor: u64, ceiling: u64) -> Self {
        Self {
            floor,
            ceiling,
            start: floor,
            delay: Duration::from_millis(25),
            rtt_window: Duration::from_secs(20),
            hold: Duration::from_secs(1),
            increase_percent: 8,
            backoff_percent: 85,
            loss_percent: 10,
            min_packets: 50,
        }
    }
    fn valid(&self) -> bool {
        self.floor > 0
            && (self.floor..=self.ceiling).contains(&self.start)
            && !self.delay.is_zero()
            && self.rtt_window >= MIN_INTERVAL
            && (1..=100).contains(&self.increase_percent)
            && (1..100).contains(&self.backoff_percent)
            && (1..=100).contains(&self.loss_percent)
            && self.min_packets > 0
    }
}

/// What the application saw locally since its previous observation.
#[derive(Debug, Copy, Clone, Default, Eq, PartialEq)]
pub struct Signals {
    /// Application bytes handed to QUIC. `None` uses the growth of
    /// [Path::udp_sent_bytes], which also counts overhead and control traffic.
    pub sent_bytes: Option<u64>,
    /// Queued items whose deadline passed before they were sent.
    pub expired: u64,
    /// Items a full local queue refused.
    pub rejected: u64,
}

/// Why the last observation left the target where it is.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum Reason {
    /// Waiting for a second observation to measure from.
    Starting,
    /// A path counter went backwards, so measurement started over.
    Reset,
    /// Backed off after sustained packet loss.
    Loss,
    /// Backed off after sustained queueing delay.
    Delay,
    /// Backed off after the local queue kept expiring or refusing work.
    Local,
    /// Waiting after a back-off, or watching a sign of congestion.
    Hold,
    /// Nothing was sent.
    Idle,
    /// The application is not using the current target.
    AppLimited,
    /// Capped at congestion window divided by RTT.
    CwndLimited,
    /// Capped at the configured ceiling.
    Ceiling,
    /// Raised the target.
    Increase,
}

/// The advice after an observation.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct Decision {
    /// Application bytes per second to aim for.
    pub target: u64,
    pub reason: Reason,
}

/// Minimum RTT over the last half to whole window, in constant space.
#[derive(Debug)]
struct Base {
    since: Instant,
    current: Duration,
    previous: Duration,
}
impl Base {
    fn observe(&mut self, rtt: Duration, window: Duration, now: Instant) -> Duration {
        let age = now.saturating_duration_since(self.since);
        if age >= window / 2 {
            self.previous = if age >= window {
                Duration::MAX
            } else {
                self.current
            };
            self.current = Duration::MAX;
            self.since = now;
        }
        self.current = self.current.min(rtt);
        self.current.min(self.previous)
    }
}

/// State kept between observations.
#[derive(Debug)]
struct History {
    at: Instant,
    path: Path,
    base: Base,
    /// Sent and lost packets not yet numerous enough to judge.
    sample: (u64, u64),
    /// Bytes used over a decaying stretch of time.
    used: (u64, Duration),
    loss_high: u8,
    loss_seen: bool,
    delay_high: u8,
    /// Queueing delay at the previous judged observation.
    queued: Duration,
    local_high: u8,
    backed_off: Option<Instant>,
    /// Queueing delay at a delay back-off, and how many verdicts have matched it.
    stuck: (Duration, u8),
}
impl History {
    fn new(path: Path, now: Instant) -> Self {
        Self {
            at: now,
            path,
            base: Base {
                since: now,
                current: if path.rtt.is_zero() {
                    Duration::MAX
                } else {
                    path.rtt
                },
                previous: Duration::MAX,
            },
            sample: (0, 0),
            used: (0, Duration::ZERO),
            loss_high: 0,
            loss_seen: false,
            delay_high: 0,
            queued: Duration::ZERO,
            local_high: 0,
            backed_off: None,
            stuck: (Duration::ZERO, 0),
        }
    }
    fn clear_evidence(&mut self) {
        self.sample = (0, 0);
        self.loss_high = 0;
        self.loss_seen = false;
        self.delay_high = 0;
        self.local_high = 0;
    }
    /// Weighs one interval, adjusts `target` and says why.
    #[allow(clippy::too_many_arguments)]
    fn judge(
        &mut self,
        config: &Config,
        target: &mut u64,
        path: Path,
        signals: Signals,
        (sent, lost, udp): (u64, u64, u64),
        elapsed: Duration,
        now: Instant,
    ) -> Reason {
        if elapsed > MAX_GAP {
            self.clear_evidence();
            self.stuck.1 = 0;
            self.used = (0, Duration::ZERO);
        }
        let bytes = signals.sent_bytes.unwrap_or(udp);
        self.used.0 = self.used.0.saturating_add(bytes);
        self.used.1 = self.used.1.saturating_add(elapsed.min(MAX_STEP));
        while self.used.1 > Duration::from_secs(1) {
            self.used = (self.used.0 / 2, self.used.1 / 2);
        }
        // Without new packets the RTT estimate is old news.
        let mut queueing = Duration::ZERO;
        if sent > 0 && !path.rtt.is_zero() {
            let base = self.base.observe(path.rtt, config.rtt_window, now);
            queueing = path.rtt.saturating_sub(base);
            if queueing <= config.delay {
                self.stuck.1 = 0;
            }
            // A queue shrinking by 100 ms a second needs no further cut.
            let draining = queueing.saturating_add(elapsed / 10) <= self.queued;
            self.queued = queueing;
            self.delay_high = if queueing > config.delay && !draining {
                self.delay_high.saturating_add(1)
            } else {
                0
            };
        } else {
            self.delay_high = 0;
        }
        // Losses surface late, so they accumulate until enough packets back them.
        self.sample.0 = self.sample.0.saturating_add(sent);
        self.sample.1 = self.sample.1.saturating_add(lost);
        if self.sample.0 >= config.min_packets {
            let (sent, lost) = (u128::from(self.sample.0), u128::from(self.sample.1));
            let limit = sent * u128::from(config.loss_percent);
            self.loss_high = if lost * 100 >= limit {
                self.loss_high.saturating_add(1)
            } else {
                0
            };
            self.loss_seen = lost * 200 >= limit;
            self.sample = (0, 0);
        }
        self.local_high = if signals.expired > 0 || signals.rejected > 0 {
            self.local_high.saturating_add(1)
        } else {
            0
        };
        let since = self.backed_off.map(|at| now.saturating_duration_since(at));
        if since.is_some_and(|d| d < SETTLE.max(path.rtt.saturating_mul(2))) {
            // These measurements still describe the rate that was just cut.
            self.clear_evidence();
            return Reason::Hold;
        }
        let cause = if self.loss_high >= SUSTAIN {
            Some(Reason::Loss)
        } else if self.delay_high >= SUSTAIN {
            Some(Reason::Delay)
        } else if self.local_high >= SUSTAIN {
            Some(Reason::Local)
        } else {
            None
        };
        if let Some(cause) = cause {
            self.clear_evidence();
            if cause != Reason::Delay {
                self.stuck.1 = 0;
            } else if self.stuck.1 > 0 && queueing.abs_diff(self.stuck.0) <= config.delay / 2 {
                self.stuck.1 += 1;
                // Our own queue grows or drains as the rate changes. One that
                // does neither belongs to a longer route or to someone else.
                if self.stuck.1 >= UNMOVED {
                    self.stuck.1 = 0;
                    self.base.current = path.rtt;
                    self.base.previous = Duration::MAX;
                    return Reason::Hold;
                }
            } else {
                self.stuck = (queueing, 1);
            }
            self.backed_off = Some(now);
            let kept = u128::from(*target) * u128::from(config.backoff_percent) / 100;
            *target = (kept as u64).max(config.floor);
            return cause;
        }
        let watching = self.loss_high > 0
            || self.loss_seen
            || self.local_high > 0
            || queueing > config.delay / 2
            || since.is_some_and(|d| d < config.hold.max(path.rtt.saturating_mul(4)));
        if sent == 0 && bytes == 0 {
            return Reason::Idle;
        }
        if watching {
            return Reason::Hold;
        }
        // Used less than three quarters of the target.
        if u128::from(self.used.0) * 4_000_000_000
            < u128::from(*target) * 3 * self.used.1.as_nanos()
        {
            return Reason::AppLimited;
        }
        let step = u128::from(*target)
            * u128::from(config.increase_percent)
            * elapsed.min(MAX_STEP).as_millis()
            / 100_000;
        let step = u64::try_from(step).unwrap_or(u64::MAX).max(1);
        *target = target.saturating_add(step);
        Reason::Increase
    }
}

/// A deterministic rate controller for one connection's path.
#[derive(Debug)]
pub struct Controller {
    config: Config,
    decision: Decision,
    history: Option<History>,
    pending: Signals,
}
impl Controller {
    /// Returns `None` for a zero floor, `start` outside floor to ceiling, or
    /// tuning values that are zero or out of range.
    pub fn new(config: Config) -> Option<Self> {
        config.valid().then_some(Self {
            config,
            decision: Decision {
                target: config.start,
                reason: Reason::Starting,
            },
            history: None,
            pending: Signals::default(),
        })
    }
    /// The latest advice, without observing anything.
    pub fn decision(&self) -> Decision {
        self.decision
    }
    /// Feed a fresh snapshot of one connection, a few times per second.
    ///
    /// An observation dated before the previous one is ignored. Signals from
    /// calls less than 100 ms apart are added up and judged together. A gap of
    /// more than five seconds discards the evidence gathered so far.
    pub fn observe(&mut self, path: Path, signals: Signals, now: Instant) -> Decision {
        if self.history.as_ref().is_some_and(|h| now < h.at) {
            return self.decision;
        }
        let pending = &mut self.pending;
        pending.expired = pending.expired.saturating_add(signals.expired);
        pending.rejected = pending.rejected.saturating_add(signals.rejected);
        if let Some(n) = signals.sent_bytes {
            pending.sent_bytes = Some(pending.sent_bytes.unwrap_or(0).saturating_add(n));
        }
        let Some(history) = &mut self.history else {
            self.history = Some(History::new(path, now));
            self.pending = Signals::default();
            return self.cap(path, Reason::Starting);
        };
        let elapsed = now.duration_since(history.at);
        if elapsed < MIN_INTERVAL {
            let reason = self.decision.reason;
            return self.cap(path, reason);
        }
        let signals = std::mem::take(&mut self.pending);
        let last = std::mem::replace(&mut history.path, path);
        history.at = now;
        let (Some(sent), Some(lost), Some(udp)) = (
            path.sent_packets.checked_sub(last.sent_packets),
            path.lost_packets.checked_sub(last.lost_packets),
            path.udp_sent_bytes.checked_sub(last.udp_sent_bytes),
        ) else {
            history.clear_evidence();
            history.used = (0, Duration::ZERO);
            return self.cap(path, Reason::Reset);
        };
        let deltas = (sent, lost, udp);
        let target = &mut self.decision.target;
        let reason = history.judge(&self.config, target, path, signals, deltas, elapsed, now);
        self.cap(path, reason)
    }
    /// Applies the ceiling, the congestion window and the floor, in that order.
    fn cap(&mut self, path: Path, mut reason: Reason) -> Decision {
        let mut limit = self.config.ceiling;
        let mut capped = Reason::Ceiling;
        if !path.rtt.is_zero() {
            let window = u128::from(path.congestion_window) * 1_000_000_000 / path.rtt.as_nanos();
            if let Ok(window) = u64::try_from(window)
                && window < limit
            {
                limit = window.max(self.config.floor);
                capped = Reason::CwndLimited;
            }
        }
        if self.decision.target > limit {
            self.decision.target = limit;
            if !matches!(
                reason,
                Reason::Starting | Reason::Loss | Reason::Delay | Reason::Local
            ) {
                reason = capped;
            }
        }
        self.decision.reason = reason;
        self.decision
    }
}
