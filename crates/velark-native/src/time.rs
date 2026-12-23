//! Time as one integer. The standard types keep seconds and nanoseconds apart, so
//! every comparison and sum in the protocol core would cost several branches.
use std::{
    ops::{Add, AddAssign, Div, DivAssign, Mul, Sub},
    time,
};

/// Nanoseconds. All arithmetic saturates.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Duration(u64);
impl Duration {
    pub const ZERO: Self = Self(0);
    pub const MAX: Self = Self(u64::MAX);
    pub const fn from_secs(s: u64) -> Self {
        Self(s * 1_000_000_000)
    }
    pub const fn from_millis(ms: u64) -> Self {
        Self(ms * 1_000_000)
    }
    pub const fn from_micros(us: u64) -> Self {
        Self(us * 1000)
    }
    /// Negative and undefined values become zero.
    pub fn from_secs_f64(s: f64) -> Self {
        Self((s * 1e9) as u64)
    }
    pub fn as_secs_f64(self) -> f64 {
        self.0 as f64 * 1e-9
    }
    #[cfg(test)]
    pub fn from_nanos(ns: u64) -> Self {
        Self(ns)
    }
    #[cfg(test)]
    pub fn as_nanos(self) -> u64 {
        self.0
    }
    pub fn as_micros(self) -> u64 {
        self.0 / 1000
    }
    pub fn is_zero(self) -> bool {
        self.0 == 0
    }
    pub fn saturating_sub(self, other: Self) -> Self {
        Self(self.0.saturating_sub(other.0))
    }
    pub fn abs_diff(self, other: Self) -> Self {
        Self(self.0.abs_diff(other.0))
    }
}
impl From<time::Duration> for Duration {
    fn from(d: time::Duration) -> Self {
        Self(u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
    }
}
impl From<Duration> for time::Duration {
    fn from(d: Duration) -> Self {
        Self::from_nanos(d.0)
    }
}
impl Add for Duration {
    type Output = Self;
    fn add(self, other: Self) -> Self {
        Self(self.0.saturating_add(other.0))
    }
}
impl Sub for Duration {
    type Output = Self;
    fn sub(self, other: Self) -> Self {
        self.saturating_sub(other)
    }
}
impl Mul<u32> for Duration {
    type Output = Self;
    fn mul(self, n: u32) -> Self {
        Self(self.0.saturating_mul(n.into()))
    }
}
impl Mul<Duration> for u32 {
    type Output = Duration;
    fn mul(self, d: Duration) -> Duration {
        d * self
    }
}
impl Div<u32> for Duration {
    type Output = Self;
    fn div(self, n: u32) -> Self {
        Self(self.0 / u64::from(n))
    }
}
impl DivAssign<u32> for Duration {
    fn div_assign(&mut self, n: u32) {
        *self = *self / n;
    }
}

/// Nanoseconds on the endpoint's clock. All arithmetic saturates.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Instant(u64);
impl Instant {
    /// Never.
    pub const FAR: Self = Self(u64::MAX);
    pub fn saturating_duration_since(self, earlier: Self) -> Duration {
        Duration(self.0.saturating_sub(earlier.0))
    }
    #[cfg(test)]
    pub fn now() -> Self {
        static START: std::sync::OnceLock<Clock> = std::sync::OnceLock::new();
        let now = time::Instant::now();
        START.get_or_init(|| Clock::new(now)).read(now)
    }
}
impl Add<Duration> for Instant {
    type Output = Self;
    fn add(self, d: Duration) -> Self {
        Self(self.0.saturating_add(d.0))
    }
}
impl AddAssign<Duration> for Instant {
    fn add_assign(&mut self, d: Duration) {
        *self = *self + d;
    }
}
impl Sub<Duration> for Instant {
    type Output = Self;
    fn sub(self, d: Duration) -> Self {
        Self(self.0.saturating_sub(d.0))
    }
}
#[cfg(test)]
impl Sub for Instant {
    type Output = Duration;
    fn sub(self, earlier: Self) -> Duration {
        self.saturating_duration_since(earlier)
    }
}

/// Converts between the application's clock and ours.
#[derive(Clone, Copy)]
pub(crate) struct Clock(time::Instant);
impl Clock {
    /// Room for callers whose time runs slightly before the start.
    const START: u64 = 3_600_000_000_000;
    pub fn new(start: time::Instant) -> Self {
        Self(start)
    }
    pub fn now(&self) -> Instant {
        self.read(time::Instant::now())
    }
    pub fn read(&self, now: time::Instant) -> Instant {
        match now.checked_duration_since(self.0) {
            Some(d) => Instant(Self::START.saturating_add(Duration::from(d).0)),
            None => Instant(Self::START - Duration::from(self.0 - now).0.min(Self::START)),
        }
    }
    /// The application's name for `at`. Unrepresentable times are far away, and
    /// waking early is harmless.
    pub fn show(&self, at: Instant) -> time::Instant {
        let since = time::Duration::from_nanos(at.0.saturating_sub(Self::START));
        self.0
            .checked_add(since)
            .unwrap_or_else(|| self.0 + time::Duration::from_secs(1 << 30))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clocks_convert_both_ways_and_saturate() {
        let start = time::Instant::now();
        let clock = Clock::new(start);
        for nanos in [0, 1, 999_999_999, 1_000_000_001, 1 << 50] {
            let at = start + time::Duration::from_nanos(nanos);
            assert_eq!(clock.show(clock.read(at)), at);
        }
        let early = clock.read(start - time::Duration::from_millis(5));
        assert_eq!(clock.read(start) - early, Duration::from_millis(5));
        assert!(clock.show(Instant::FAR) > start);
        assert_eq!(Duration::from(time::Duration::MAX), Duration::MAX);
        assert_eq!(Duration::MAX * 3 + Duration::MAX, Duration::MAX);
        assert_eq!(Duration::from_secs_f64(-1.0), Duration::ZERO);
        assert_eq!(Duration::from_secs_f64(f64::NAN), Duration::ZERO);
    }
}
