//! Holds voice frames until their time has come. No network, no clock of its own.
//!
//! The sender stamps each frame with its own clock, so only differences of capture times
//! mean anything. `arrival - capture` is the transit time plus an unknown constant. Its
//! smallest recent value stands for the fastest path, and everything above it is jitter.
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

/// One encoded unit of a stream.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Frame {
    /// Counts up with every push of the sender, and wraps around.
    pub number: u32,
    /// The clock of the sender, from an arbitrary start. Only differences mean anything.
    pub captured_at: Duration,
    /// What the sender pushed.
    pub data: Vec<u8>,
}

/// No frame plays later than this after the fastest path would have delivered it.
pub(crate) const MAX_DELAY: Duration = Duration::from_millis(150);
/// The least that is added on a clean link, to absorb the timer and small ripples.
pub(crate) const MIN_DELAY: Duration = Duration::from_millis(10);
/// Before anything is known about the link.
const START_DELAY: i64 = 20_000;
/// Room above the jitter that is covered.
const MARGIN: i64 = 5_000;
/// The delay falls by one part in this of the time that passed: 10 ms each second.
const SHRINK: i64 = 100;
/// The delay covers the jitter of this many in a thousand recent frames. The rest are
/// dropped, rather than have everyone wait for them. Measured at 10 % loss and 40 ms of
/// jitter on each of two legs: waiting for the worst frame plays 99.2 % and adds 107 ms
/// (median), this plays 98.9 % and adds 76 ms. Lower saves little more and costs frames on
/// links where nothing is repaired.
const COVERED: usize = 950;
/// Transit times that are remembered: at most so many, and none older. Long enough that the
/// delay does not sag between spikes, short enough that clock drift moves little within it.
const SAMPLES: usize = 256;
const AGE: i64 = 6_000_000;
/// The newest of them are also judged on their own, so that jitter which has just begun is
/// covered after a few late frames and not only once it is a share of all that is remembered.
const RECENT: usize = 64;
/// Frames that stay beyond the limit for this long are not stragglers. The path or the clock
/// of the sender has changed, and what was measured before is forgotten.
const PROVEN: i64 = 300_000;
/// And at least this many, so that two odd frames far apart do not count.
const PROOF: u32 = 5;
/// Bounds of what waits, so that a flood cannot fill the memory.
pub(crate) const MAX_FRAMES: usize = 64;
pub(crate) const MAX_BYTES: usize = 64 * 1024;

const MAX: i64 = MAX_DELAY.as_micros() as i64;

/// Is `a` later in the sequence than `b`, across the wraparound?
pub(crate) fn newer(a: u32, b: u32) -> bool {
    a.wrapping_sub(b) as i32 > 0
}

struct Held {
    frame: Frame,
    /// Capture time since that of the first frame, and arrival since its arrival.
    captured: i64,
    arrived: i64,
}

/// Frames in a row that were too late to play.
struct Jump {
    since: i64,
    count: u32,
    least: i64,
    most: i64,
}

#[derive(Default)]
pub(crate) struct Jitter {
    /// Arrival and capture time of the first frame. All microseconds count from these.
    anchor: Option<(Instant, u64)>,
    /// Arrival and transit time of recent frames.
    samples: VecDeque<(i64, i64)>,
    /// The smallest transit time among them.
    least: i64,
    jump: Option<Jump>,
    delay: i64,
    updated: i64,
    /// In order of their numbers.
    held: VecDeque<Held>,
    bytes: usize,
    /// The number of the frame that played last.
    played: Option<u32>,
    /// Frames that came after their turn.
    pub late: u64,
    /// When which frame came, to check the limit from outside.
    #[cfg(test)]
    pub log: Vec<(u32, Instant)>,
}
impl Jitter {
    /// How long after the fastest path a frame plays.
    pub fn delay(&self) -> Duration {
        Duration::from_micros(self.delay.max(0) as u64)
    }

    pub fn push(&mut self, now: Instant, frame: Frame) {
        let micros = u64::try_from(frame.captured_at.as_micros()).unwrap_or(u64::MAX);
        let first = self.anchor.is_none();
        let (start, base) = *self.anchor.get_or_insert((now, micros));
        let arrived = since(start, now);
        #[cfg(test)]
        self.log.push((frame.number, now));
        let captured = micros.wrapping_sub(base) as i64;
        if first {
            self.delay = START_DELAY;
            self.updated = arrived;
        }
        self.measure(arrived, arrived.saturating_sub(captured));
        if self.played.is_some_and(|p| !newer(frame.number, p)) {
            self.late += 1;
            return;
        }
        let at = self
            .held
            .iter()
            .rposition(|h| !newer(h.frame.number, frame.number));
        if at.is_some_and(|i| self.held[i].frame.number == frame.number) {
            return;
        }
        self.bytes += frame.data.len();
        let held = Held {
            frame,
            captured,
            arrived,
        };
        self.held.insert(at.map_or(0, |i| i + 1), held);
        while self.held.len() > MAX_FRAMES || self.bytes > MAX_BYTES {
            self.take();
        }
    }

    /// Learn from the transit time of one frame.
    fn measure(&mut self, arrived: i64, transit: i64) {
        while (self.samples.front())
            .is_some_and(|&(at, _)| at <= arrived - AGE || self.samples.len() >= SAMPLES)
        {
            self.samples.pop_front();
        }
        self.samples.push_back((arrived, transit));
        self.notice_a_jump(arrived, transit);
        let transits = self.samples.iter().map(|s| s.1);
        self.least = transits.clone().min().unwrap_or(transit);

        let recent = self.samples.len().saturating_sub(RECENT);
        let covered = self.covered(0).max(self.covered(recent));
        let target = (covered + MARGIN).clamp(MIN_DELAY.as_micros() as i64, MAX);
        // Up at once, down slowly.
        let fallen = (arrived - self.updated).clamp(0, 1_000_000) / SHRINK;
        self.delay = target.max(self.delay - fallen);
        self.updated = arrived;
    }

    /// The jitter that covers enough of the samples from `skip` on. With only a few of
    /// them this is the worst.
    fn covered(&self, skip: usize) -> i64 {
        let mut excess = [0; SAMPLES];
        let mut n = 0;
        for &(_, transit) in self.samples.iter().skip(skip) {
            let late = transit.saturating_sub(self.least);
            // What is beyond the limit is lost anyway and must not hold back the others.
            if late <= MAX {
                excess[n] = late;
                n += 1;
            }
        }
        if n == 0 {
            return 0;
        }
        let rank = (n * COVERED).div_ceil(1000).saturating_sub(1);
        *excess[..n].select_nth_unstable(rank).1
    }

    /// Forget the past if frames keep coming too late, and at a steady transit time. A burst
    /// after a stall also comes late, but all at once, and its transit times spread.
    fn notice_a_jump(&mut self, arrived: i64, transit: i64) {
        let least = self.samples.iter().map(|s| s.1).min().unwrap_or(transit);
        if transit.saturating_sub(least) <= MAX {
            self.jump = None;
            return;
        }
        let new = Jump {
            since: arrived,
            count: 0,
            least: transit,
            most: transit,
        };
        let jump = self.jump.get_or_insert(new);
        jump.least = jump.least.min(transit);
        jump.most = jump.most.max(transit);
        if jump.most.saturating_sub(jump.least) > MAX {
            *jump = Jump {
                since: arrived,
                count: 0,
                least: transit,
                most: transit,
            };
        }
        jump.count += 1;
        if arrived - jump.since >= PROVEN && jump.count >= PROOF {
            let since = jump.since;
            self.samples.retain(|s| s.0 >= since);
            self.jump = None;
        }
    }

    /// When the frame should play, in microseconds since the start. Never more than the
    /// limit after it arrived, whatever the capture times claim.
    fn due(&self, h: &Held) -> i64 {
        let planned = self.planned(h, self.delay);
        planned.min(h.arrived.saturating_add(MAX)).max(0)
    }
    fn planned(&self, h: &Held, delay: i64) -> i64 {
        h.captured.saturating_add(self.least).saturating_add(delay)
    }

    fn take(&mut self) -> Option<Held> {
        let h = self.held.pop_front()?;
        self.bytes -= h.frame.data.len();
        Some(h)
    }

    /// The next frame whose time has come. Call until it returns `None`.
    pub fn pop(&mut self, now: Instant) -> Option<Frame> {
        let (start, _) = self.anchor?;
        let now = since(start, now);
        while self.held.front().is_some_and(|h| self.due(h) <= now) {
            let h = self.take()?;
            // We were called too late for this one.
            if now > self.planned(&h, MAX) {
                continue;
            }
            self.played = Some(h.frame.number);
            return Some(h.frame);
        }
        None
    }

    /// When `pop` has something to do next. `None` if nothing waits.
    pub fn wake(&self) -> Option<Instant> {
        let (start, _) = self.anchor?;
        let due = self.due(self.held.front()?);
        Some(start + Duration::from_micros(due as u64))
    }
}

fn since(start: Instant, now: Instant) -> i64 {
    i64::try_from(now.saturating_duration_since(start).as_micros()).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: u64 = 1000;

    struct Dice(u64);
    impl Dice {
        fn roll(&mut self, below: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 >> 8) % below.max(1)
        }
    }

    /// One frame on its way: all times in microseconds of the receiver.
    #[derive(Clone, Copy)]
    struct Trip {
        number: u32,
        sent: u64,
        arrives: u64,
        captured: u64,
    }

    struct Run {
        /// Number, send time and playout time of everything that played.
        played: Vec<(u32, u64, u64)>,
        most_held: usize,
    }

    fn frame(number: u32, captured: u64) -> Frame {
        Frame {
            number,
            captured_at: Duration::from_micros(captured),
            data: number.to_be_bytes().to_vec(),
        }
    }

    /// Feed the trips to a buffer and call it exactly when it asks.
    fn play(mut trips: Vec<Trip>) -> Run {
        trips.sort_by_key(|t| t.arrives);
        let start = Instant::now();
        let at = |us: u64| start + Duration::from_micros(us);
        let mut jitter = Jitter::default();
        let mut run = Run {
            played: vec![],
            most_held: 0,
        };
        let sent: std::collections::HashMap<_, _> =
            trips.iter().map(|t| (t.number, t.sent)).collect();
        let mut next = 0;
        // Time does not run back, even if the buffer asks for a moment that has passed.
        let mut now = start;
        loop {
            let arrival = trips.get(next).map(|t| at(t.arrives));
            let wake = jitter.wake();
            match (arrival, wake) {
                (Some(a), w) if w.is_none_or(|w| a < w) => {
                    let t = trips[next];
                    now = now.max(a);
                    jitter.push(now, frame(t.number, t.captured));
                    next += 1;
                }
                (_, Some(w)) => {
                    now = now.max(w);
                    while let Some(f) = jitter.pop(now) {
                        assert_eq!(f.data, f.number.to_be_bytes());
                        let us = now.duration_since(start).as_micros() as u64;
                        run.played.push((f.number, sent[&f.number], us));
                    }
                    assert!(jitter.wake().is_none_or(|next| next > now), "would spin");
                }
                _ => break,
            }
            run.most_held = run.most_held.max(jitter.held.len());
            assert_eq!(jitter.wake().is_some(), !jitter.held.is_empty());
        }
        run
    }

    struct Path {
        delay: u64,
        jitter: u64,
        loss: u64,
        repeat: u64,
        /// Parts per million that the clock of the sender runs fast.
        drift: i64,
        first: u32,
        /// One frame in this many is followed by a pause.
        pause: u64,
    }
    impl Path {
        fn clean() -> Self {
            Self {
                delay: 40 * MS,
                jitter: 0,
                loss: 0,
                repeat: 0,
                drift: 0,
                first: 0,
                pause: 0,
            }
        }
        fn trips(&self, seed: u64, frames: u32) -> Vec<Trip> {
            let mut dice = Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
            let (mut now, mut trips) = (0u64, vec![]);
            // The clock of the sender starts anywhere.
            let origin = dice.roll(u64::MAX / 2);
            for i in 0..frames {
                now += 20 * MS;
                if self.pause > 0 && dice.roll(self.pause) == 0 {
                    now += dice.roll(20_000 * MS);
                }
                let drifted = (now as i64 + now as i64 * self.drift / 1_000_000) as u64;
                let mut trip = Trip {
                    number: self.first.wrapping_add(i),
                    sent: now,
                    arrives: 0,
                    captured: origin + drifted,
                };
                if dice.roll(100) < self.loss {
                    continue;
                }
                let copies = 1 + u64::from(dice.roll(100) < self.repeat);
                for _ in 0..copies {
                    trip.arrives = now + self.delay + dice.roll(self.jitter + 1);
                    trips.push(trip);
                }
            }
            trips
        }
    }

    fn latest(run: &Run, after: usize) -> u64 {
        let all = run.played.iter().skip(after);
        all.map(|p| p.2 - p.1).max().unwrap()
    }
    fn in_order(run: &Run) {
        assert!(run.played.windows(2).all(|w| newer(w[1].0, w[0].0)));
    }

    #[test]
    fn a_clean_link_adds_only_the_least_delay() {
        let run = play(Path::clean().trips(1, 1000));
        assert_eq!(run.played.len(), 1000);
        // After the start delay has drained away.
        let added = latest(&run, 100) - 40 * MS;
        assert_eq!(added, MIN_DELAY.as_micros() as u64, "added {added} us");
    }

    #[test]
    fn jitter_and_loss_cost_only_what_was_lost() {
        for seed in crate::sim::seeds(29) {
            let path = Path {
                jitter: 40 * MS,
                loss: 10,
                repeat: 5,
                ..Path::clean()
            };
            let trips = path.trips(seed, 2000);
            let mut arrived: Vec<_> = trips.iter().map(|t| t.number).collect();
            arrived.dedup();
            let run = play(trips);
            in_order(&run);
            assert!(run.played.len() * 100 >= arrived.len() * 99, "seed {seed}");
            assert!(latest(&run, 0) <= 40 * MS + MAX_DELAY.as_micros() as u64);
            // Steady: the delay settles a little above the jitter.
            assert!(latest(&run, 200) <= 40 * MS + 47 * MS, "seed {seed}");
        }
    }

    /// Frames 20 ms apart, each as late as `late` says. Returns the delay after each.
    fn delays(frames: u64, late: impl Fn(u64) -> u64) -> Vec<i64> {
        let start = Instant::now();
        let mut jitter = Jitter::default();
        (0..frames)
            .map(|i| {
                let at = start + Duration::from_micros(i * 20 * MS + late(i));
                jitter.push(at, frame(i as u32, i * 20 * MS));
                while jitter.pop(at).is_some() {}
                jitter.delay
            })
            .collect()
    }

    #[test]
    fn the_delay_falls_slowly_once_the_link_is_calm_again() {
        let all = delays(900, |i| if (500..510).contains(&i) { 60 * MS } else { 0 });
        assert_eq!(all[499], MIN_DELAY.as_micros() as i64);
        assert_eq!(all[509], 65 * MS as i64);
        // 3 s later it is still on its way down.
        let later = all[659];
        assert!((40 * MS as i64..55 * MS as i64).contains(&later), "{later}");
    }

    #[test]
    fn a_rare_straggler_delays_nobody_but_repeated_jitter_does_at_once() {
        let rare = delays(1000, |i| if i % 200 == 150 { 90 * MS } else { 0 });
        assert!(rare[300..].iter().all(|&d| d <= 25 * MS as i64), "{rare:?}");
        // From frame 500 on, one in ten is late: covered within a second.
        let often = delays(600, |i| if i >= 500 && i % 10 == 0 { 60 * MS } else { 0 });
        assert_eq!(often[550], 65 * MS as i64);
    }

    #[test]
    fn a_lasting_delay_jump_is_silent_for_well_under_a_second() {
        let mut trips = Path::clean().trips(1, 1000);
        for t in &mut trips[500..] {
            t.arrives += 400 * MS;
        }
        let run = play(trips);
        in_order(&run);
        let back = run.played.iter().find(|p| p.0 >= 500).unwrap();
        assert!(back.0 < 525, "back at {}", back.0);
        assert_eq!(run.played.last().unwrap().0, 999);
        assert!(run.played.len() >= 970, "{}", run.played.len());
    }

    #[test]
    fn a_burst_after_a_stall_does_not_play_late() {
        let mut trips = Path::clean().trips(1, 500);
        // Everything sent during 600 ms arrives in one burst.
        for (i, t) in trips[200..230].iter_mut().enumerate() {
            t.arrives = 230 * 20 * MS + 40 * MS + i as u64 * 2 * MS;
        }
        let run = play(trips);
        let limit = 40 * MS + MAX_DELAY.as_micros() as u64;
        assert!(latest(&run, 0) <= limit, "{}", latest(&run, 0));
        assert!(run.played.len() >= 470);
    }

    #[test]
    fn a_drifting_clock_neither_piles_up_nor_starves() {
        for drift in [200, -200] {
            let path = Path {
                jitter: 10 * MS,
                drift,
                ..Path::clean()
            };
            // Ten minutes, in which the clocks move 120 ms apart.
            let run = play(path.trips(3, 30_000));
            in_order(&run);
            assert!(run.played.len() >= 29_900, "{drift}: {}", run.played.len());
            assert!(latest(&run, 100) <= 40 * MS + 25 * MS, "{drift}");
            assert!(run.most_held <= 4, "{drift}: {}", run.most_held);
        }
    }

    #[test]
    fn talk_spurts_and_wraparound_lose_nothing() {
        for seed in crate::sim::seeds(19) {
            let path = Path {
                jitter: 30 * MS,
                first: u32::MAX - 500,
                pause: 50,
                ..Path::clean()
            };
            let run = play(path.trips(seed, 1000));
            in_order(&run);
            assert!(run.played.len() >= 990, "seed {seed}: {}", run.played.len());
            assert!(latest(&run, 0) <= 40 * MS + MAX_DELAY.as_micros() as u64);
        }
    }

    #[test]
    fn a_gap_does_not_hold_up_what_follows() {
        let mut trips = Path::clean().trips(1, 200);
        trips.retain(|t| !(150..160).contains(&t.number));
        let run = play(trips);
        let after = run.played.iter().find(|p| p.0 == 160).unwrap();
        assert_eq!(after.2 - after.1, 50 * MS);
    }

    #[test]
    fn stragglers_beyond_the_limit_are_dropped_and_do_not_slow_the_rest() {
        let mut trips = Path::clean().trips(1, 500);
        trips[300].arrives += 400 * MS;
        let run = play(trips);
        assert_eq!(run.played.len(), 499);
        assert_eq!(latest(&run, 100), 50 * MS);
    }

    #[test]
    fn a_frame_is_dropped_if_the_caller_comes_too_late() {
        let start = Instant::now();
        let mut jitter = Jitter::default();
        jitter.push(start, frame(1, 0));
        assert_eq!(jitter.pop(start + Duration::from_secs(1)), None);
        assert!(jitter.held.is_empty());
    }

    /// Anything a hostile sender may claim: no panic, order kept, memory and waiting bounded.
    #[test]
    fn random_input_stays_in_bounds() {
        for seed in crate::sim::seeds(299) {
            let mut dice = Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
            let start = Instant::now();
            let mut jitter = Jitter::default();
            let (mut now, mut last) = (start, None);
            let wild = seed % 3 == 0;
            for i in 0..600u32 {
                now += Duration::from_micros(dice.roll(if wild { 3000 * MS } else { 40 * MS }));
                let number = match dice.roll(10) {
                    0 if wild => dice.roll(u64::MAX) as u32,
                    _ => i.wrapping_add(dice.roll(8) as u32),
                };
                let captured = match dice.roll(8) {
                    0 => dice.roll(u64::MAX),
                    1 => u64::MAX - dice.roll(10),
                    _ => u64::from(i) * 20 * MS,
                };
                let size = dice.roll(if wild { 40_000 } else { 100 }) as usize;
                let mut f = frame(number, captured);
                f.data = vec![0; size];
                jitter.push(now, f);
                assert!(jitter.held.len() <= MAX_FRAMES && jitter.bytes <= MAX_BYTES);
                assert_eq!(
                    jitter.bytes,
                    jitter.held.iter().map(|h| h.frame.data.len()).sum()
                );
                assert!(jitter.wake().is_none_or(|w| w <= now + MAX_DELAY));
                while let Some(f) = jitter.pop(now) {
                    assert!(last.is_none_or(|l| newer(f.number, l)), "seed {seed}");
                    last = Some(f.number);
                }
                assert!(jitter.wake().is_none_or(|w| w > now));
            }
        }
    }
}
