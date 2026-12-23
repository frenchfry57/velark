use crate::media::{Assembly, Chunk, Part, ReassemblyBudget, Reservation, Sample};
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

/// Hard limit on consecutive frames held by one window.
pub const MAX_FRAMES: usize = 64;
/// Advancing frame numbers, each more than [MAX_FRAMES] behind the window,
/// needed before it follows them.
pub const RESYNC_FRAMES: u8 = 4;

/// What happened to the fragment given to [FrameWindow::push].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    Buffered,
    Invalid,
    Duplicate,
    /// Behind the window, or part of a frame that already expired.
    Late,
    /// The budget refused this frame. It will be skipped.
    OverBudget,
}

/// Output in the order it must be applied.
#[derive(Debug, PartialEq, Eq)]
pub enum Event {
    Frame(Sample),
    /// `count` consecutive frames starting at `first` will never be delivered.
    /// Numbers wrap. A codec with inter-frame references may need a keyframe.
    Skipped {
        first: u32,
        count: u32,
    },
    /// The window abandoned its numbering and restarts at `first`.
    Resync {
        first: u32,
    },
}

#[derive(Debug)]
pub struct Push {
    pub admission: Admission,
    pub events: Vec<Event>,
}

/// Frame counters since creation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// Frames that received every part. All of them are delivered unless the
    /// window is dropped first.
    pub completed: u64,
    /// Incomplete frames abandoned because a deadline passed.
    pub expired: u64,
    /// Incomplete frames pushed out by newer frame numbers.
    pub evicted: u64,
    /// Frames refused by the budget.
    pub over_budget: u64,
    /// Total of all reported skips, including frames never seen.
    pub skipped: u64,
    pub resyncs: u64,
}

enum State {
    // Field order frees the buffers before their credit returns.
    Held {
        assembly: Assembly,
        complete: bool,
        _reservation: Reservation,
    },
    Expired,
    Refused,
}

struct Frame {
    timestamp: u32,
    deadline: Instant,
    state: State,
}
impl Frame {
    fn complete(&self) -> bool {
        matches!(self.state, State::Held { complete: true, .. })
    }
}

struct Stale {
    since: Instant,
    frame: u32,
    run: u8,
}

#[derive(Clone, Copy)]
enum Cause {
    Deadline,
    Eviction,
}

/// Reassembles several consecutive frames at once and releases them in order.
///
/// Only the oldest frame in the window is ever given up. An incomplete one
/// stops blocking at its deadline, at the deadline of a complete frame waiting
/// behind it, or when a newer number pushes it out. A frame with no parts
/// stops blocking at the deadline of any later frame, or when pushed out.
pub struct FrameWindow {
    next: Option<u32>,
    /// Always `depth` long. Index zero is frame `next`.
    slots: VecDeque<Option<Frame>>,
    ttl: Duration,
    budget: ReassemblyBudget,
    stale: Option<Stale>,
    stats: Stats,
}

impl FrameWindow {
    /// Hold up to `depth` consecutive frames, one through [MAX_FRAMES], each
    /// for `ttl` from its first accepted part. The first valid fragment sets
    /// the starting frame. Returns None for a zero `ttl` or a bad depth.
    pub fn new(ttl: Duration, depth: usize, budget: ReassemblyBudget) -> Option<Self> {
        if ttl.is_zero() || !(1..=MAX_FRAMES).contains(&depth) {
            return None;
        }
        let mut slots = VecDeque::with_capacity(depth);
        slots.resize_with(depth, || None);
        Some(Self {
            next: None,
            slots,
            ttl,
            budget,
            stale: None,
            stats: Stats::default(),
        })
    }

    /// Fix the first expected frame, so reordering cannot make the window
    /// start past it. Has no effect once the window has a starting frame.
    pub fn starting_at(mut self, first: u32) -> Self {
        self.next.get_or_insert(first);
        self
    }

    pub fn stats(&self) -> Stats {
        self.stats
    }

    /// The next instant at which [Self::poll] has work, if any.
    pub fn next_deadline(&self) -> Option<Instant> {
        // A refused frame's deadline only matters to an empty head before it.
        let gap = matches!(self.slots.front(), Some(None));
        self.slots
            .iter()
            .flatten()
            .filter(|f| match f.state {
                State::Held { .. } => true,
                State::Refused => gap,
                State::Expired => false,
            })
            .map(|f| f.deadline)
            .min()
    }

    /// Apply deadlines. Call at [Self::next_deadline] during silence.
    pub fn poll(&mut self, now: Instant) -> Vec<Event> {
        let mut events = Vec::new();
        self.drain(now, &mut events);
        events
    }

    /// Apply deadlines, then one fragment. `now` must not go backwards. A
    /// newer number moves the window even if the budget then refuses it. A
    /// call returns at most `depth` samples and `2 * depth + 3` events.
    pub fn push(&mut self, p: Chunk<'_>, now: Instant) -> Push {
        let mut events = Vec::new();
        self.drain(now, &mut events);
        let admission = self.admit(p, now, &mut events);
        self.drain(now, &mut events);
        Push { admission, events }
    }

    fn admit(&mut self, p: Chunk<'_>, now: Instant, events: &mut Vec<Event>) -> Admission {
        let Some(deadline) = now.checked_add(self.ttl).filter(|_| p.valid()) else {
            return Admission::Invalid;
        };
        let next = *self.next.get_or_insert(p.frame);
        let depth = self.slots.len();
        let mut offset = p.frame.wrapping_sub(next);
        if offset >= 1 << 31 {
            if !self.resync(p.frame, now) {
                return Admission::Late;
            }
            events.push(Event::Resync { first: p.frame });
            offset = 0;
        } else if offset as usize >= depth {
            let last = depth as u32 - 1;
            self.slide(offset - last, events);
            offset = last;
        }
        let slot = &mut self.slots[offset as usize];
        let Some(frame) = slot else {
            let state = match self.budget.acquire(p.count) {
                Ok(reservation) => {
                    let Some(assembly) = Assembly::start(p) else {
                        return Admission::Invalid;
                    };
                    let complete = p.count == 1;
                    self.stats.completed += u64::from(complete);
                    State::Held {
                        assembly,
                        complete,
                        _reservation: reservation,
                    }
                }
                Err(_) => {
                    self.stats.over_budget += 1;
                    State::Refused
                }
            };
            let admission = match state {
                State::Refused => Admission::OverBudget,
                _ => Admission::Buffered,
            };
            *slot = Some(Frame {
                timestamp: p.timestamp,
                deadline,
                state,
            });
            self.stale = None;
            return admission;
        };
        match &mut frame.state {
            State::Expired => Admission::Late,
            State::Refused => Admission::OverBudget,
            State::Held {
                assembly, complete, ..
            } => match assembly.insert(p) {
                Part::Invalid => Admission::Invalid,
                Part::Duplicate => Admission::Duplicate,
                part => {
                    if part == Part::Complete {
                        *complete = true;
                        self.stats.completed += 1;
                    }
                    self.stale = None;
                    Admission::Buffered
                }
            },
        }
    }

    /// Follow numbers far behind the window only once they keep advancing for
    /// a full lifetime while nothing is admitted. Everything held has expired
    /// by then. Nearer numbers are reordering, or will catch up on their own.
    fn resync(&mut self, frame: u32, now: Instant) -> bool {
        let near = MAX_FRAMES as u32;
        if self
            .next
            .is_none_or(|next| next.wrapping_sub(frame) <= near)
        {
            return false;
        }
        let fresh = Stale {
            since: now,
            frame,
            run: 1,
        };
        let stale = match self.stale.take() {
            Some(mut s) if (1..=near).contains(&frame.wrapping_sub(s.frame)) => {
                s.frame = frame;
                s.run = s.run.saturating_add(1);
                s
            }
            Some(s) if s.frame.wrapping_sub(frame) <= near => s,
            _ => fresh,
        };
        if stale.run < RESYNC_FRAMES || now.saturating_duration_since(stale.since) < self.ttl {
            self.stale = Some(stale);
            return false;
        }
        // Already empty unless the caller's clock ran backwards.
        self.slots.iter_mut().for_each(|s| *s = None);
        self.next = Some(frame);
        self.stats.resyncs += 1;
        true
    }

    /// Move the window forward. Work depends on the depth, never the distance.
    fn slide(&mut self, distance: u32, events: &mut Vec<Event>) {
        let held = distance.min(self.slots.len() as u32);
        for _ in 0..held {
            self.pop(Cause::Eviction, events);
        }
        self.skip(distance - held, events);
    }

    fn drain(&mut self, now: Instant, events: &mut Vec<Event>) {
        for frame in self.slots.iter_mut().flatten() {
            let pending = matches!(
                frame.state,
                State::Held {
                    complete: false,
                    ..
                }
            );
            if pending && now >= frame.deadline {
                frame.state = State::Expired;
                self.stats.expired += 1;
            }
        }
        loop {
            let mut due = self.slots.iter().flatten().filter(|f| now >= f.deadline);
            let ready = match self.slots.front() {
                Some(Some(head)) => match head.state {
                    State::Held { complete, .. } => complete || due.any(Frame::complete),
                    State::Expired | State::Refused => true,
                },
                _ => due.next().is_some(),
            };
            if !ready {
                return;
            }
            self.pop(Cause::Deadline, events);
        }
    }

    fn pop(&mut self, cause: Cause, events: &mut Vec<Event>) {
        let Some(frame) = self.next else {
            return;
        };
        let head = self.slots.pop_front().flatten();
        self.slots.push_back(None);
        if let Some(Frame {
            timestamp,
            state: State::Held {
                assembly, complete, ..
            },
            ..
        }) = head
        {
            if complete && let Some(data) = assembly.finish() {
                self.next = Some(frame.wrapping_add(1));
                events.push(Event::Frame(Sample {
                    frame,
                    timestamp,
                    data,
                }));
                return;
            }
            match cause {
                Cause::Deadline => self.stats.expired += 1,
                Cause::Eviction => self.stats.evicted += 1,
            }
        }
        self.skip(1, events);
    }

    fn skip(&mut self, frames: u32, events: &mut Vec<Event>) {
        let Some(next) = self.next.filter(|_| frames != 0) else {
            return;
        };
        self.next = Some(next.wrapping_add(frames));
        self.stats.skipped += u64::from(frames);
        match events.last_mut() {
            Some(Event::Skipped { first, count }) if first.wrapping_add(*count) == next => {
                *count = count.saturating_add(frames);
            }
            _ => events.push(Event::Skipped {
                first: next,
                count: frames,
            }),
        }
    }
}

impl std::fmt::Debug for FrameWindow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FrameWindow")
            .field("next", &self.next)
            .field("depth", &self.slots.len())
            .field("stats", &self.stats)
            .finish_non_exhaustive()
    }
}
