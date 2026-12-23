//! The traffic every transport carries, and how its delivery is judged.
use std::{
    collections::HashMap,
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};

/// What a game client sends: voice that is worthless when late, and button presses
/// that must all arrive in order.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Kind {
    Voice = 1,
    Event = 2,
}
pub const KINDS: [Kind; 2] = [Kind::Voice, Kind::Event];
impl Kind {
    pub fn len(self) -> usize {
        match self {
            Kind::Voice => 120,
            Kind::Event => 40,
        }
    }
    pub fn every(self) -> Duration {
        match self {
            Kind::Voice => Duration::from_millis(20),
            Kind::Event => Duration::from_millis(50),
        }
    }
    pub fn of(message: &[u8]) -> Option<Self> {
        KINDS
            .into_iter()
            .find(|k| message.first() == Some(&(*k as u8)))
    }
}
/// Voice older than this is useless.
pub const DEADLINE: Duration = Duration::from_millis(150);

fn clock() -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_nanos() as u64
}

/// Sends everything on schedule, whatever happened to earlier messages.
pub struct Schedule {
    start: Instant,
    length: Duration,
    sent: [u32; 2],
}
impl Schedule {
    pub fn new(length: Duration) -> Self {
        Self {
            start: Instant::now(),
            length,
            sent: [0; 2],
        }
    }
    /// The next message and when to send it.
    pub fn next(&self) -> Option<(Instant, Kind)> {
        let at = |i: usize| KINDS[i].every() * self.sent[i];
        let i = usize::from(at(1) < at(0));
        (at(i) < self.length).then(|| (self.start + at(i), KINDS[i]))
    }
    /// Build that message now. Its age counts from here.
    pub fn take(&mut self, kind: Kind) -> Vec<u8> {
        let count = &mut self.sent[kind as usize - 1];
        let mut m = vec![kind as u8; kind.len()];
        m[1..5].copy_from_slice(&count.to_be_bytes());
        m[5..13].copy_from_slice(&clock().to_be_bytes());
        *count += 1;
        m
    }
}

#[derive(Default)]
pub struct Log(Mutex<HashMap<(Kind, u32), Duration>>);
impl Log {
    /// Record an arrival. Repeated ones do not count.
    pub fn arrived(&self, message: &[u8]) {
        let now = clock();
        let kind = Kind::of(message).expect("a known kind");
        assert_eq!(message.len(), kind.len(), "message boundaries kept");
        let number = u32::from_be_bytes(message[1..5].try_into().unwrap());
        let sent = u64::from_be_bytes(message[5..13].try_into().unwrap());
        let age = Duration::from_nanos(now.saturating_sub(sent));
        self.0.lock().unwrap().entry((kind, number)).or_insert(age);
    }
    /// Ages in ascending order. What never arrived is infinitely old.
    pub fn ages(&self, kind: Kind, length: Duration) -> Ages {
        let log = self.0.lock().unwrap();
        let sent = length.as_nanos().div_ceil(kind.every().as_nanos()) as u32;
        let mut ages: Vec<_> = (0..sent)
            .map(|n| log.get(&(kind, n)).copied().unwrap_or(Duration::MAX))
            .collect();
        ages.sort_unstable();
        Ages(ages)
    }
}

pub struct Ages(Vec<Duration>);
impl Ages {
    pub fn percentile(&self, p: f64) -> Duration {
        self.0[((self.0.len() - 1) as f64 * p) as usize]
    }
    pub fn lost(&self) -> usize {
        self.later_than(Duration::MAX - Duration::from_nanos(1))
    }
    pub fn later_than(&self, limit: Duration) -> usize {
        self.0.len() - self.0.partition_point(|a| *a <= limit)
    }
    /// Percentage that missed the limit.
    pub fn missed(&self, limit: Duration) -> f64 {
        100.0 * self.later_than(limit) as f64 / self.0.len() as f64
    }
}
