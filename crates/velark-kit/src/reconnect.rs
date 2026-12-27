//! When a client dials again after it lost its session, and when it gives up. No I/O and
//! no clock. What it then joins again is up to `rooms`.
use crate::event::Reason;
use std::time::{Duration, Instant};

/// Delay before the first dial, and the longest one.
const FIRST: Duration = Duration::from_millis(250);
const MOST: Duration = Duration::from_secs(15);
/// A session that lasted this long was a good one, so the delays start over.
const STEADY: Duration = Duration::from_secs(30);

/// What to do now.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Step {
    Dial,
    /// With why the session was lost.
    GiveUp(Reason),
}

#[derive(Clone, Copy, Debug)]
enum Phase {
    /// There is a session, or there never was one.
    Idle,
    Waiting(Instant),
    Dialing,
}

pub(crate) struct Redial {
    limit: Duration,
    delay: Duration,
    phase: Phase,
    /// When the latest session became usable.
    up: Option<Instant>,
    /// When to give up. Set once dialing may start.
    deadline: Option<Instant>,
    why: Reason,
    dice: u64,
}

/// Whether the end of a session was an accident. Anything deliberate stays ended.
fn accident(reason: Reason) -> bool {
    matches!(
        reason,
        Reason::Lost | Reason::Slow | Reason::Replaced | Reason::Shutdown
    )
}

impl Redial {
    /// `limit` is how long to keep trying.
    pub fn new(limit: Duration, seed: u64) -> Self {
        Self {
            limit,
            delay: FIRST,
            phase: Phase::Idle,
            up: None,
            deadline: None,
            why: Reason::Lost,
            dice: seed | 1,
        }
    }

    #[cfg(test)]
    pub fn seed(&mut self, seed: u64) {
        self.dice = seed | 1;
    }

    /// Between a lost session and the next usable one.
    pub fn lost(&self) -> bool {
        !matches!(self.phase, Phase::Idle)
    }

    pub fn up(&mut self, now: Instant) {
        self.phase = Phase::Idle;
        self.up = Some(now);
        self.deadline = None;
    }

    /// A usable session ended. False if that is the end of it.
    pub fn down(&mut self, now: Instant, reason: Reason) -> bool {
        if !accident(reason) {
            return false;
        }
        if self.up.is_some_and(|at| now - at >= STEADY) {
            self.delay = FIRST;
        }
        self.why = reason;
        self.deadline = None;
        self.wait(now);
        true
    }

    /// A dial led to no usable session. False if no other try can do better.
    pub fn failed(&mut self, now: Instant, reason: Reason) -> bool {
        if !matches!(self.phase, Phase::Dialing) {
            return true;
        }
        // A slow link can make the hello late, which counts as a violation, so only what
        // the server says on purpose ends this.
        if matches!(reason, Reason::Version | Reason::Remote(_)) {
            return false;
        }
        self.wait(now);
        true
    }

    fn wait(&mut self, now: Instant) {
        // Between three and five quarters, so that the clients of a server that
        // restarted do not all come back at once.
        self.dice ^= self.dice << 13;
        self.dice ^= self.dice >> 7;
        self.dice ^= self.dice << 17;
        let quarter = self.delay / 4;
        let spread = (self.dice >> 8) % (2 * quarter.as_micros() as u64 + 1);
        let delay = (quarter * 3 + Duration::from_micros(spread)).min(MOST);
        self.phase = Phase::Waiting(now + delay);
        self.delay = (self.delay * 2).min(MOST);
    }

    /// `ready` is false while the application has not seen that the session ended. Dialing
    /// waits for that, so that a busy application does not collect one session after
    /// another, and the time to give up only runs from then.
    pub fn tick(&mut self, now: Instant, ready: bool) -> Option<Step> {
        match self.phase {
            Phase::Idle => return None,
            Phase::Waiting(_) if !ready => return None,
            _ => {}
        }
        // `None` if the limit is too large to ever pass.
        self.deadline = self.deadline.or_else(|| now.checked_add(self.limit));
        if self.deadline.is_some_and(|at| at <= now) {
            self.phase = Phase::Idle;
            return Some(Step::GiveUp(self.why));
        }
        match self.phase {
            Phase::Waiting(at) if at <= now => {
                self.phase = Phase::Dialing;
                Some(Step::Dial)
            }
            _ => None,
        }
    }

    /// When to call `tick` again.
    pub fn wake(&self, ready: bool) -> Option<Instant> {
        match self.phase {
            Phase::Idle => None,
            Phase::Waiting(_) if !ready => None,
            Phase::Waiting(at) => Some(self.deadline.map_or(at, |d| d.min(at))),
            Phase::Dialing => self.deadline,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMIT: Duration = Duration::from_secs(300);

    /// Dial as often as it asks and fail each time. Returns the waits and when it gave up.
    fn fail_all(redial: &mut Redial, lost: Instant) -> (Vec<Duration>, Duration) {
        let (mut now, mut since, mut waits) = (lost, lost, vec![]);
        loop {
            match redial.tick(now, true) {
                Some(Step::Dial) => {
                    waits.push(now - since);
                    assert!(redial.failed(now, Reason::Lost));
                    since = now;
                }
                Some(Step::GiveUp(why)) => {
                    assert_eq!(why, Reason::Lost);
                    return (waits, now - lost);
                }
                None => now = redial.wake(true).unwrap(),
            }
        }
    }

    #[test]
    fn delays_double_with_jitter_up_to_a_limit_and_then_it_gives_up() {
        for seed in crate::sim::seeds(199) {
            let start = Instant::now();
            let mut redial = Redial::new(LIMIT, seed * 0x9e37_79b9);
            redial.up(start);
            assert!(redial.down(start, Reason::Lost));
            let (waits, gave_up) = fail_all(&mut redial, start);
            assert_eq!(gave_up, LIMIT, "seed {seed}");
            let mut base = FIRST;
            for wait in &waits {
                assert!(*wait >= base * 3 / 4 && *wait <= (base * 5 / 4).min(MOST));
                base = (base * 2).min(MOST);
            }
            assert!((20..35).contains(&waits.len()), "{}", waits.len());
            assert!(!redial.lost() && redial.tick(start + LIMIT * 2, true).is_none());
        }
    }

    #[test]
    fn only_a_session_that_lasted_resets_the_delays() {
        let mut now = Instant::now();
        let mut redial = Redial::new(LIMIT, 7);
        let mut after = |lasted: Duration| {
            redial.up(now);
            now += lasted;
            assert!(redial.down(now, Reason::Lost));
            assert_eq!(redial.tick(now, true), None);
            let at = redial.wake(true).unwrap();
            let wait = at - now;
            now = at;
            assert_eq!(redial.tick(now, true), Some(Step::Dial));
            wait
        };
        let short: Vec<_> = (0..10).map(|_| after(Duration::from_secs(29))).collect();
        assert!(short[9] >= MOST * 3 / 4, "{short:?}");
        assert!(after(STEADY) <= FIRST * 5 / 4);
    }

    #[test]
    fn deliberate_ends_stay_ended() {
        let now = Instant::now();
        for reason in [
            Reason::Local,
            Reason::Remote(0),
            Reason::Remote(9),
            Reason::Version,
            Reason::Violation,
        ] {
            let mut redial = Redial::new(LIMIT, 1);
            redial.up(now);
            assert!(!redial.down(now, reason), "{reason:?}");
        }
        for reason in [Reason::Version, Reason::Remote(1)] {
            let mut redial = Redial::new(LIMIT, 1);
            redial.up(now);
            assert!(redial.down(now, Reason::Slow));
            assert_eq!(redial.tick(now + FIRST * 2, true), Some(Step::Dial));
            assert!(!redial.failed(now, reason));
        }
    }

    #[test]
    fn nothing_happens_until_the_application_has_seen_the_loss() {
        let now = Instant::now();
        let mut redial = Redial::new(LIMIT, 1);
        redial.up(now);
        assert!(redial.down(now, Reason::Lost));
        let late = now + LIMIT * 3;
        assert_eq!(redial.tick(late, false), None);
        assert_eq!(redial.wake(false), None);
        assert_eq!(redial.tick(late, true), Some(Step::Dial));
    }
}
