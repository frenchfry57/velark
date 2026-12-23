//! Loss-tolerant per-tick input for a server-authoritative game.
//!
//! A client sends one small input per simulation tick. Every payload repeats the
//! inputs the server has not acknowledged, so a lost datagram is covered by the
//! next one without waiting for a retransmission. The server takes exactly one
//! input per simulation tick, or learns that it is missing, and reports how early
//! inputs arrive so that the client can nudge its tick rate.
//!
//! Send inputs on an unordered channel and acknowledgements on a latest channel.
//! Inputs are untrusted: validate every one in game logic. The byte format and
//! the limits are in `docs/input.md`.
//!
//! ```
//! use velark::input::{Buffer, Config, History};
//!
//! let config = Config::new(16, 32, 8).unwrap();
//! let (mut client, mut server) = (History::new(config, 100), Buffer::new(config, 100));
//!
//! client.push(b"jump").unwrap(); // tick 100, lost in transit
//! client.push(b"run").unwrap(); // tick 101 repeats tick 100
//! let bundle = client.payload(1100).unwrap();
//! server.receive(bundle.payload()).unwrap();
//!
//! let step = server.take();
//! assert_eq!((step.tick, step.input.as_deref()), (100, Some(&b"jump"[..])));
//! client.acknowledge(&server.ack()).unwrap();
//! assert_eq!(client.unacked(), 0);
//! ```
use crate::wire::MAX_PAYLOAD;
use bytes::Bytes;
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

/// Largest configurable input, in bytes.
pub const MAX_INPUT: usize = 255;
/// Largest configurable client history, and the most ticks in one payload.
pub const MAX_HISTORY: usize = 255;
/// Largest configurable distance a client may run ahead of the server.
pub const MAX_LEAD: usize = 128;
/// Size of an acknowledgement payload.
pub const ACK_LEN: usize = 8;
/// Largest tick rate change a [Nudge] asks for, in parts per million.
pub const MAX_NUDGE_PPM: i32 = 50_000;

const INPUTS: u8 = 0x20;
const ACK: u8 = 0x21;
const HEADER: usize = 6;
const NO_MARGIN: i16 = i16::MIN;
/// Simulated ticks remembered to tell a late input from a redundant copy.
const PAST: usize = 256;

/// Limits shared by both ends of one input stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Config {
    max_input: usize,
    history: usize,
    max_lead: usize,
}
impl Config {
    /// Inputs of at most `max_input` bytes. The client retains `history` ticks,
    /// which is also the most one payload carries. The server holds inputs at
    /// most `max_lead` ticks past the next one it will simulate. Use the same
    /// `max_input` and `max_lead` at both ends.
    pub fn new(max_input: usize, history: usize, max_lead: usize) -> Option<Self> {
        ((1..=MAX_INPUT).contains(&max_input)
            && (1..=MAX_HISTORY).contains(&history)
            && (1..=MAX_LEAD).contains(&max_lead))
        .then_some(Self {
            max_input,
            history,
            max_lead,
        })
    }
    /// Largest input either end accepts.
    pub fn max_input(self) -> usize {
        self.max_input
    }
    /// Ticks the client retains.
    pub fn history(self) -> usize {
        self.history
    }
    /// Ticks the server accepts beyond the next one.
    pub fn max_lead(self) -> usize {
        self.max_lead
    }
}

/// An input above the configured maximum. It consumed no tick.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TooLong {
    /// The refused length.
    pub len: usize,
    /// The configured maximum.
    pub limit: usize,
}

/// A payload that is not exactly one valid encoding. Nothing was changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Malformed;

/// One input payload, ready to send.
pub struct Bundle {
    first: u32,
    ticks: u8,
    omitted: usize,
    payload: Vec<u8>,
}
impl Bundle {
    /// The bytes to send.
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }
    /// The oldest tick carried.
    pub fn first(&self) -> u32 {
        self.first
    }
    /// The newest tick carried, which is the last one pushed.
    pub fn newest(&self) -> u32 {
        self.first.wrapping_add(u32::from(self.ticks) - 1)
    }
    /// Consecutive ticks carried.
    pub fn ticks(&self) -> usize {
        usize::from(self.ticks)
    }
    /// Unacknowledged ticks older than [Bundle::first] that did not fit.
    pub fn omitted(&self) -> usize {
        self.omitted
    }
}
impl std::fmt::Debug for Bundle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Bundle")
            .field("first", &self.first)
            .field("ticks", &self.ticks)
            .field("omitted", &self.omitted)
            .field("bytes", &self.payload.len())
            .finish()
    }
}

/// A decoded acknowledgement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Feedback {
    /// The next tick the server will simulate.
    pub server_tick: u32,
    /// Every tick through this one has been received or already simulated.
    pub received_through: u32,
    /// The smallest number of ticks by which a newly arrived input was early
    /// since the previous acknowledgement. Zero is just in time, negative is
    /// late. None if nothing new arrived.
    pub margin: Option<i16>,
}

/// The client's inputs that the server may still need.
pub struct History {
    config: Config,
    /// The tick the next push gets.
    next: u32,
    acked: Option<u32>,
    /// Consecutive ticks ending just before `next`.
    inputs: VecDeque<Bytes>,
    evicted: u64,
}
impl History {
    /// An empty history. Take `first_tick` from the server's tick numbering.
    pub fn new(config: Config, first_tick: u32) -> Self {
        Self {
            config,
            next: first_tick,
            acked: None,
            inputs: VecDeque::new(),
            evicted: 0,
        }
    }
    /// The tick the next [History::push] records.
    pub fn next_tick(&self) -> u32 {
        self.next
    }
    /// Forget everything and continue at `tick`. Use this to move the client's
    /// clock further than a [Nudge] can, after joining or a long stall.
    pub fn restart(&mut self, tick: u32) {
        self.next = tick;
        self.acked = None;
        self.inputs.clear();
    }
    /// Record the input of the next tick and return that tick. A full history
    /// discards its oldest tick.
    pub fn push(&mut self, input: &[u8]) -> Result<u32, TooLong> {
        if input.len() > self.config.max_input {
            return Err(TooLong {
                len: input.len(),
                limit: self.config.max_input,
            });
        }
        if self.inputs.len() == self.config.history {
            if self.unacked() == self.inputs.len() {
                self.evicted = self.evicted.saturating_add(1);
            }
            self.inputs.pop_front();
        }
        let tick = self.next;
        self.inputs.push_back(Bytes::copy_from_slice(input));
        self.next = tick.wrapping_add(1);
        self.trim();
        Ok(tick)
    }
    /// Retained ticks the server has not acknowledged.
    pub fn unacked(&self) -> usize {
        let newest = self.next.wrapping_sub(1);
        match self.acked {
            None => self.inputs.len(),
            Some(acked) if newer(newest, acked) => {
                (newest.wrapping_sub(acked) as usize).min(self.inputs.len())
            }
            Some(_) => 0,
        }
    }
    /// Retained ticks. The newest is kept even once acknowledged.
    pub fn retained(&self) -> usize {
        self.inputs.len()
    }
    /// Unacknowledged ticks discarded because the history was full.
    pub fn evicted(&self) -> u64 {
        self.evicted
    }
    fn trim(&mut self) {
        let keep = self.unacked().max(1);
        while self.inputs.len() > keep {
            self.inputs.pop_front();
        }
    }
    /// Encode the newest unacknowledged inputs that fit in `limit` bytes, as
    /// consecutive ticks ending at the last one pushed. Older ticks that do not
    /// fit are left out and counted. With everything acknowledged, the newest
    /// input is still sent so that the server can measure its timing. None
    /// before the first push, or if even the newest does not fit. Pass
    /// [crate::session::payload_limit] as the limit.
    pub fn payload(&self, limit: usize) -> Option<Bundle> {
        let limit = limit.min(MAX_PAYLOAD);
        let unacked = self.unacked();
        // Runs of identical inputs, newest first.
        let mut runs: Vec<(&Bytes, u8)> = Vec::new();
        let mut size = HEADER;
        let mut ticks = 0u8;
        for input in self.inputs.iter().rev().take(unacked.max(1)) {
            match runs.last_mut() {
                Some((last, repeat)) if *last == input => *repeat += 1,
                _ => {
                    if size + 2 + input.len() > limit {
                        break;
                    }
                    size += 2 + input.len();
                    runs.push((input, 1));
                }
            }
            ticks += 1;
        }
        if ticks == 0 {
            return None;
        }
        let first = self.next.wrapping_sub(u32::from(ticks));
        let mut payload = Vec::with_capacity(size);
        payload.push(INPUTS);
        payload.extend(first.to_be_bytes());
        payload.push(ticks);
        for (input, repeat) in runs.into_iter().rev() {
            payload.push(repeat);
            payload.push(input.len() as u8);
            payload.extend_from_slice(input);
        }
        Some(Bundle {
            first,
            ticks,
            omitted: unacked.saturating_sub(usize::from(ticks)),
            payload,
        })
    }
    /// Apply an acknowledgement from the server, dropping what it covers. An
    /// older acknowledgement never brings anything back.
    pub fn acknowledge(&mut self, payload: &[u8]) -> Result<Feedback, Malformed> {
        let &[ACK, a, b, c, d, held, m, n] = payload else {
            return Err(Malformed);
        };
        if usize::from(held) > self.config.max_lead + 1 {
            return Err(Malformed);
        }
        let server_tick = u32::from_be_bytes([a, b, c, d]);
        let through = server_tick.wrapping_sub(1).wrapping_add(held.into());
        if self.acked.is_none_or(|acked| newer(through, acked)) {
            self.acked = Some(through);
            self.trim();
        }
        let margin = i16::from_be_bytes([m, n]);
        Ok(Feedback {
            server_tick,
            received_through: through,
            margin: (margin != NO_MARGIN).then_some(margin),
        })
    }
}
impl std::fmt::Debug for History {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("History")
            .field("next", &self.next)
            .field("unacked", &self.unacked())
            .field("evicted", &self.evicted)
            .finish_non_exhaustive()
    }
}

/// How the ticks of one payload were classified.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Arrival {
    /// Stored for a tick still to be simulated.
    pub accepted: u16,
    /// Already held, already applied, or already counted as late.
    pub duplicate: u16,
    /// For a tick that was simulated without it. Never applied.
    pub late: u16,
    /// Further ahead than the configured lead. Not stored.
    pub ahead: u16,
}

/// Running totals of a [Buffer].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// Ticks taken with their input.
    pub applied: u64,
    /// Ticks taken without an input.
    pub missing: u64,
    /// Inputs that arrived after their tick was taken without them.
    pub late: u64,
    /// Ticks refused as too far ahead, counted on every arrival.
    pub ahead: u64,
    /// Redundant copies.
    pub duplicate: u64,
    /// Rejected payloads.
    pub malformed: u64,
}

/// The input for one simulation tick.
pub struct Step {
    /// The tick being simulated.
    pub tick: u32,
    /// Its input, or None if it has not arrived. It can no longer be used, so
    /// repeat the previous input or neutralise it.
    pub input: Option<Bytes>,
}
impl std::fmt::Debug for Step {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Step")
            .field("tick", &self.tick)
            .field("bytes", &self.input.as_ref().map(Bytes::len))
            .finish()
    }
}

/// The server's pending inputs from one client.
pub struct Buffer {
    config: Config,
    next: u32,
    /// The inputs of `next` through `next + max_lead`.
    slots: VecDeque<Option<Bytes>>,
    /// Whether each recently taken tick is still waiting to be counted as late.
    missed: VecDeque<bool>,
    margin: Option<i16>,
    stats: Stats,
}
impl Buffer {
    /// An empty buffer whose first [Buffer::take] is for `first_tick`.
    pub fn new(config: Config, first_tick: u32) -> Self {
        let mut slots = VecDeque::new();
        slots.resize(config.max_lead + 1, None);
        Self {
            config,
            next: first_tick,
            slots,
            missed: VecDeque::new(),
            margin: None,
            stats: Stats::default(),
        }
    }
    /// The tick the next [Buffer::take] returns.
    pub fn next_tick(&self) -> u32 {
        self.next
    }
    /// Inputs held for coming ticks, at most `max_lead + 1`.
    pub fn buffered(&self) -> usize {
        self.slots.iter().flatten().count()
    }
    /// Totals since creation.
    pub fn stats(&self) -> Stats {
        self.stats
    }
    /// Store the inputs of one payload. The first input received for a tick is
    /// kept. A later, different one cannot replace it.
    pub fn receive(&mut self, payload: &[u8]) -> Result<Arrival, Malformed> {
        let Some((first, runs)) = parse(payload, self.config.max_input) else {
            self.stats.malformed = self.stats.malformed.saturating_add(1);
            return Err(Malformed);
        };
        let mut got = Arrival::default();
        let mut tick = first;
        let mut newest = None;
        for (repeat, input) in runs {
            for _ in 0..repeat {
                newest = Some(self.store(tick, input, &mut got));
                tick = tick.wrapping_add(1);
            }
        }
        // Redundant copies say nothing about the client's timing. Only the
        // newest tick does, and only when it is news.
        if newest == Some(true) {
            let lead = tick.wrapping_sub(1).wrapping_sub(self.next) as i32;
            let lead = lead.clamp(-i32::from(i16::MAX), i16::MAX.into()) as i16;
            self.margin = Some(self.margin.map_or(lead, |m| m.min(lead)));
        }
        let total = &mut self.stats;
        total.late = total.late.saturating_add(got.late.into());
        total.ahead = total.ahead.saturating_add(got.ahead.into());
        total.duplicate = total.duplicate.saturating_add(got.duplicate.into());
        Ok(got)
    }
    /// Classify one tick. Returns false for a redundant copy.
    fn store(&mut self, tick: u32, input: &[u8], got: &mut Arrival) -> bool {
        let distance = tick.wrapping_sub(self.next);
        if distance as usize <= self.config.max_lead {
            let slot = &mut self.slots[distance as usize];
            if slot.is_none() {
                *slot = Some(Bytes::copy_from_slice(input));
                got.accepted += 1;
                return true;
            }
        } else if distance < 1 << 31 {
            got.ahead += 1;
            return true;
        } else {
            // Ticks older than the memory cannot be told apart and count as late.
            let back = self.next.wrapping_sub(tick) as usize;
            let index = self.missed.len().checked_sub(back);
            if index.is_none_or(|i| std::mem::take(&mut self.missed[i])) {
                got.late += 1;
                return true;
            }
        }
        got.duplicate += 1;
        false
    }
    /// Advance the simulation by one tick. Call this exactly once per server
    /// tick, after receiving what has arrived.
    pub fn take(&mut self) -> Step {
        let input = self.slots.pop_front().flatten();
        self.slots.push_back(None);
        if self.missed.len() == PAST {
            self.missed.pop_front();
        }
        self.missed.push_back(input.is_none());
        if input.is_some() {
            self.stats.applied = self.stats.applied.saturating_add(1);
        } else {
            self.stats.missing = self.stats.missing.saturating_add(1);
        }
        let tick = self.next;
        self.next = tick.wrapping_add(1);
        Step { tick, input }
    }
    /// Build an acknowledgement and start a new timing measurement. Send one per
    /// server tick, or less often.
    pub fn ack(&mut self) -> [u8; ACK_LEN] {
        let held = self.slots.iter().take_while(|s| s.is_some()).count();
        let mut out = [ACK; ACK_LEN];
        out[1..5].copy_from_slice(&self.next.to_be_bytes());
        out[5] = held as u8;
        out[6..].copy_from_slice(&self.margin.take().unwrap_or(NO_MARGIN).to_be_bytes());
        out
    }
}
impl std::fmt::Debug for Buffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Buffer")
            .field("next", &self.next)
            .field("buffered", &self.buffered())
            .field("stats", &self.stats)
            .finish_non_exhaustive()
    }
}

/// Each input and the number of consecutive ticks that have it.
type Runs<'a> = Vec<(u8, &'a [u8])>;

/// The first tick and the runs of an input payload, or None unless it is exactly
/// the encoding [History::payload] produces.
fn parse(payload: &[u8], max_input: usize) -> Option<(u32, Runs<'_>)> {
    let (&[tag, a, b, c, d, mut ticks], mut rest) = payload.split_first_chunk::<HEADER>()?;
    if tag != INPUTS || ticks == 0 {
        return None;
    }
    let mut runs = Runs::new();
    while ticks > 0 {
        let (&[repeat, len], tail) = rest.split_first_chunk::<2>()?;
        let (input, tail) = tail.split_at_checked(len.into())?;
        if repeat == 0 || input.len() > max_input || runs.last().is_some_and(|r| r.1 == input) {
            return None;
        }
        ticks = ticks.checked_sub(repeat)?;
        runs.push((repeat, input));
        rest = tail;
    }
    rest.is_empty()
        .then_some((u32::from_be_bytes([a, b, c, d]), runs))
}

const GAIN_PPM: i32 = 10_000;
const SLEW_PPM_PER_SECOND: u128 = 100_000;
const WINDOW: Duration = Duration::from_millis(500);
const STALE: Duration = Duration::from_secs(1);
const SAMPLES: usize = 64;

/// Adjusts the client's tick period until inputs arrive a small lead early.
///
/// It acts on the smallest recent margin. The rate differs from nominal by at
/// most [MAX_NUDGE_PPM] and changes by at most 100,000 ppm per second.
#[derive(Debug)]
pub struct Nudge {
    target: i16,
    samples: VecDeque<(Instant, i16)>,
    ppm: i32,
    updated: Option<Instant>,
}
impl Nudge {
    /// Aim for inputs that arrive `target` ticks early at worst. It must cover
    /// jitter and the run of losses to be survived, and stay well below the
    /// server's maximum lead. At most [MAX_LEAD].
    pub fn new(target: usize) -> Option<Self> {
        (target <= MAX_LEAD).then(|| Self {
            target: target as i16,
            samples: VecDeque::new(),
            ppm: 0,
            updated: None,
        })
    }
    /// Record a [Feedback::margin].
    pub fn observe(&mut self, margin: i16, now: Instant) {
        if self.samples.len() == SAMPLES {
            self.samples.pop_front();
        }
        self.samples.push_back((now, margin));
    }
    /// The current rate change in parts per million. Positive runs faster.
    pub fn ppm(&self) -> i32 {
        self.ppm
    }
    /// Forget measurements, after [History::restart].
    pub fn reset(&mut self) {
        self.samples.clear();
        self.ppm = 0;
        self.updated = None;
    }
    /// How long to wait before the next client tick. Call once per tick.
    /// Without feedback for a second the rate returns to nominal.
    pub fn period(&mut self, nominal: Duration, now: Instant) -> Duration {
        let age = |at: Instant| now.saturating_duration_since(at);
        while self.samples.len() > 1 && self.samples.front().is_some_and(|s| age(s.0) > WINDOW) {
            self.samples.pop_front();
        }
        if self.samples.back().is_some_and(|s| age(s.0) > STALE) {
            self.samples.clear();
        }
        let wanted = self.samples.iter().map(|s| s.1).min().map_or(0, |low| {
            // One tick above the target is close enough.
            let short = i32::from(self.target) - i32::from(low);
            let error = if short > 0 { short } else { (short + 1).min(0) };
            error
                .saturating_mul(GAIN_PPM)
                .clamp(-MAX_NUDGE_PPM, MAX_NUDGE_PPM)
        });
        let elapsed = self.updated.map_or(Duration::ZERO, age);
        let step = (elapsed.as_nanos().saturating_mul(SLEW_PPM_PER_SECOND) / 1_000_000_000)
            .min(2 * MAX_NUDGE_PPM as u128) as i32;
        self.updated = Some(self.updated.map_or(now, |last| last.max(now)));
        self.ppm += (wanted - self.ppm).clamp(-step, step);
        let rate = (1_000_000 + self.ppm) as u128;
        let nanos = nominal.as_nanos().saturating_mul(1_000_000) / rate;
        Duration::from_nanos(u64::try_from(nanos).unwrap_or(u64::MAX))
    }
}

/// Serial order for ticks less than half the counter range apart.
fn newer(tick: u32, than: u32) -> bool {
    (1..1 << 31).contains(&tick.wrapping_sub(than))
}
