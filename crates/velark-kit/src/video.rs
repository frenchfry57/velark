//! Video frames that build on one another, on the side of who receives them.
//!
//! A sender may say what each frame needs, see `Stream::push_video`. A frame whose reference
//! never came is not shown: a delta on top of a missing picture would only show garbage.
//! Frames can overtake each other, so one waits a moment for its reference before it is
//! given up, and then a key frame is asked for.
use crate::{jitter::Frame, jitter::newer};
use std::time::{Duration, Instant};

/// What a video frame needs from the ones before it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum FrameKind {
    /// Stands alone. Everything can start here.
    Key,
    /// Builds on the latest key or delta frame before it.
    Delta,
    /// Builds on the latest key or delta frame, and nothing builds on it.
    Disposable,
}
impl FrameKind {
    pub(crate) fn byte(self) -> u8 {
        match self {
            Self::Key => 0,
            Self::Delta => 1,
            Self::Disposable => 2,
        }
    }
    pub(crate) fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            0 => Some(Self::Key),
            1 => Some(Self::Delta),
            2 => Some(Self::Disposable),
            _ => None,
        }
    }
}

/// How long a frame waits for the one that it needs.
const WAIT: Duration = Duration::from_millis(120);
/// How often a key frame is asked for while the picture is broken.
const AGAIN: Duration = Duration::from_millis(500);
/// Bounds of what waits.
const MAX_WAITING: usize = 8;
pub(crate) const MAX_WAITING_BYTES: usize = 384 * 1024;

struct Held {
    frame: Frame,
    /// The number of the frame that it builds on.
    needs: u32,
    kind: FrameKind,
    arrived: Instant,
}

/// What became of the frames, for `StreamStats`.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Counts {
    pub late: u64,
    /// Given up because what they build on did not come.
    pub skipped: u64,
}

#[derive(Default)]
pub(crate) struct Chain {
    /// The newest key or delta frame that was shown.
    reference: Option<u32>,
    /// The newest frame that was shown.
    shown: Option<u32>,
    waiting: Vec<Held>,
    bytes: usize,
    /// A frame could not be shown, so a key frame is needed.
    broken: bool,
    asked: Option<Instant>,
    /// A frame came since the last ask. A sender that stopped is not asked again and again.
    fresh: bool,
    pub counts: Counts,
}
impl Chain {
    /// Take one frame and add to `show` what can be shown now, in order.
    pub fn push(
        &mut self,
        now: Instant,
        frame: Frame,
        needs: u32,
        kind: FrameKind,
        show: &mut Vec<Frame>,
    ) {
        self.fresh = true;
        if self.shown.is_some_and(|n| !newer(frame.number, n)) {
            self.counts.late += 1;
            return;
        }
        if kind == FrameKind::Key || self.reference == Some(needs) {
            self.show(frame, kind, show);
            self.follow(show);
        } else if self.reference.is_some_and(|r| newer(r, needs)) {
            self.counts.skipped += 1;
        } else {
            self.hold(Held {
                frame,
                needs,
                kind,
                arrived: now,
            });
        }
        // With nothing to build on, waiting alone will not help.
        self.broken |= self.reference.is_none();
    }

    fn show(&mut self, frame: Frame, kind: FrameKind, show: &mut Vec<Frame>) {
        self.shown = Some(frame.number);
        if kind != FrameKind::Disposable {
            self.reference = Some(frame.number);
        }
        if kind == FrameKind::Key {
            self.broken = false;
        }
        show.push(frame);
    }

    /// Show what waited for the frames just shown, and drop what is older than them.
    fn follow(&mut self, show: &mut Vec<Frame>) {
        loop {
            let shown = self.shown;
            let before = self.waiting.len();
            self.waiting
                .retain(|h| shown.is_none_or(|n| newer(h.frame.number, n)));
            self.counts.skipped += (before - self.waiting.len()) as u64;
            self.recount();
            let next = (self.waiting.iter().enumerate())
                .filter(|(_, h)| Some(h.needs) == self.reference)
                .min_by_key(|(_, h)| h.frame.number.wrapping_sub(shown.unwrap_or(0)));
            let Some((i, _)) = next else {
                return;
            };
            let held = self.waiting.remove(i);
            self.show(held.frame, held.kind, show);
        }
    }

    fn hold(&mut self, held: Held) {
        if self
            .waiting
            .iter()
            .any(|h| h.frame.number == held.frame.number)
        {
            return;
        }
        self.waiting.push(held);
        self.recount();
        while self.waiting.len() > MAX_WAITING || self.bytes > MAX_WAITING_BYTES {
            self.waiting.remove(0);
            self.recount();
            self.counts.skipped += 1;
            self.broken = true;
        }
    }
    fn recount(&mut self) {
        self.bytes = self.waiting.iter().map(|h| h.frame.data.len()).sum();
    }

    /// Give up on what waited too long. Returns whether to ask for a key frame now.
    pub fn tick(&mut self, now: Instant) -> bool {
        let before = self.waiting.len();
        self.waiting.retain(|h| now < h.arrived + WAIT);
        let given_up = before - self.waiting.len();
        self.counts.skipped += given_up as u64;
        self.broken |= given_up > 0;
        self.recount();
        let ask = self.broken && self.fresh && self.asked.is_none_or(|at| now >= at + AGAIN);
        if ask {
            self.asked = Some(now);
            self.fresh = false;
        }
        ask
    }

    /// When `tick` has something to do.
    pub fn wake(&self) -> Option<Instant> {
        self.waiting.iter().map(|h| h.arrived + WAIT).min()
    }

    #[cfg(test)]
    pub fn waiting_bytes(&self) -> usize {
        self.bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use FrameKind::*;

    fn frame(number: u32) -> Frame {
        Frame {
            number,
            captured_at: Duration::ZERO,
            data: vec![0; 10],
        }
    }
    struct Screen {
        chain: Chain,
        now: Instant,
    }
    impl Screen {
        fn new() -> Self {
            Self {
                chain: Chain::default(),
                now: Instant::now(),
            }
        }
        fn push(&mut self, number: u32, needs: u32, kind: FrameKind) -> Vec<u32> {
            let mut show = vec![];
            self.chain
                .push(self.now, frame(number), needs, kind, &mut show);
            show.iter().map(|f| f.number).collect()
        }
        fn tick(&mut self, ms: u64) -> bool {
            self.now += Duration::from_millis(ms);
            self.chain.tick(self.now)
        }
    }

    #[test]
    fn a_frame_that_overtook_its_reference_waits_for_it() {
        let mut s = Screen::new();
        assert_eq!(s.push(0, 0, Key), [0]);
        assert_eq!(s.push(2, 1, Delta), [0u32; 0]);
        assert_eq!(s.push(3, 2, Delta), [0u32; 0]);
        assert_eq!(s.push(1, 0, Delta), [1, 2, 3]);
        assert!(!s.tick(1000));
        assert_eq!(s.chain.counts.skipped, 0);
    }

    #[test]
    fn a_missing_reference_is_given_up_and_a_key_frame_is_asked_for_now_and_then() {
        let mut s = Screen::new();
        s.push(0, 0, Key);
        assert_eq!(s.push(2, 1, Delta), [0u32; 0]);
        assert!(!s.tick(60), "not yet");
        assert!(s.tick(100));
        assert_eq!(s.chain.counts.skipped, 1);
        assert!(!s.tick(100), "asked a moment ago");
        assert!(
            !s.tick(500),
            "no frame since, so the sender may have stopped"
        );
        assert_eq!(s.push(3, 2, Delta), [0u32; 0], "still broken");
        assert!(s.tick(0));
        assert_eq!(s.push(4, 0, Key), [4]);
        assert!(!s.tick(1000));
        assert_eq!(s.push(5, 4, Delta), [5]);
    }

    #[test]
    fn a_newcomer_asks_at_once_and_shows_nothing_before_a_key_frame() {
        let mut s = Screen::new();
        assert_eq!(s.push(7, 6, Delta), [0u32; 0]);
        assert!(s.tick(0));
        assert_eq!(s.push(8, 0, Key), [8]);
    }

    #[test]
    fn a_lost_disposable_frame_breaks_nothing_and_a_late_one_is_not_shown() {
        let mut s = Screen::new();
        s.push(0, 0, Key);
        // Number 1 was disposable and is gone.
        assert_eq!(s.push(2, 0, Delta), [2]);
        assert_eq!(s.push(1, 0, Disposable), [0u32; 0]);
        assert_eq!(s.push(3, 2, Disposable), [3]);
        assert_eq!(s.push(4, 2, Delta), [4]);
        assert_eq!(s.chain.counts.late, 1);
    }

    #[test]
    fn whatever_is_lost_or_overtakes_nothing_is_shown_without_its_reference() {
        for seed in crate::sim::seeds(499) {
            let mut state = seed * 0x9e37_79b9;
            let mut random = |below: u64| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state % below
            };
            // Numbers may wrap around in the middle.
            let start = u32::MAX - random(400) as u32;
            let mut reference = start;
            let sent: Vec<_> = (0..300)
                .map(|i| {
                    let number = start.wrapping_add(i);
                    let kind = match random(10) {
                        _ if i == 0 => Key,
                        0 => Key,
                        1 | 2 => Disposable,
                        _ => Delta,
                    };
                    let needs = if kind == Key { number } else { reference };
                    if kind != Disposable {
                        reference = number;
                    }
                    (number, needs, kind)
                })
                .collect();
            let loss = random(20);
            let mut arriving = vec![];
            for (i, &frame) in sent.iter().enumerate() {
                if random(100) >= loss {
                    arriving.push((i as u64 * 33 + random(300), frame));
                }
            }
            arriving.sort_by_key(|a| a.0);
            let mut s = Screen::new();
            let (mut at, mut shown, mut last) = (0, vec![], None);
            for (came, &(when, (number, needs, kind))) in (1..).zip(&arriving) {
                s.tick(when - at);
                at = when;
                for n in s.push(number, needs, kind) {
                    let (_, needs, kind) = sent[n.wrapping_sub(start) as usize];
                    assert!(last.is_none_or(|l| newer(n, l)), "seed {seed}: order");
                    assert!(kind == Key || shown.contains(&needs), "seed {seed}: {n}");
                    last = Some(n);
                    shown.push(n);
                }
                assert!(s.chain.waiting.len() <= MAX_WAITING);
                let counted = s.chain.counts.late + s.chain.counts.skipped;
                let held = s.chain.waiting.len();
                let told = shown.len() + counted as usize + held;
                assert_eq!(told, came, "seed {seed}: the counts do not add up");
            }
            s.tick(1000);
            assert!(s.chain.waiting.is_empty() && s.chain.wake().is_none());
            let next = start.wrapping_add(300);
            assert_eq!(s.push(next, next, Key), [next], "seed {seed}");
        }
    }

    #[test]
    fn what_waits_is_bounded() {
        let mut s = Screen::new();
        s.push(0, 0, Key);
        for n in 2..1000 {
            s.push(n, n - 1, Delta);
        }
        assert!(s.chain.waiting.len() <= MAX_WAITING);
        assert!(s.chain.waiting_bytes() <= MAX_WAITING_BYTES);
    }
}
