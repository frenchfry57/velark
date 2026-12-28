//! RTT estimation, loss detection, congestion control and pacing.
//!
//! The base is RFC 9002. It departs where RFC 9002 serves interactive traffic
//! badly on lossy links:
//!
//! * A packet is lost once a later one arrived and the path's observed reordering
//!   has had time to play out, instead of after three packets.
//! * Loss alone does not shrink the window. Loss with a standing queue does, so does
//!   loss that strikes whenever the queue is fuller than usual for the path, and
//!   so does loss that strikes harder the more is in flight. Loss that ignores how
//!   much is in flight is the path's own.
use crate::{
    mtu::Doubt,
    repair::{Capacity, Path},
    time::{Duration, Instant},
    wire::{ACK_WORDS, Ack, BASE_DATAGRAM},
};
use std::{cmp::Ordering, collections::VecDeque};

const MTU: u64 = BASE_DATAGRAM as u64;
const INITIAL_WINDOW: u64 = 10 * MTU;
const MIN_WINDOW: u64 = 4 * MTU;
/// Bounds sender bookkeeping for one connection.
pub(crate) const MAX_TRACKED: usize = 1984;
const MAX_WINDOW: u64 = MAX_TRACKED as u64 * MTU;
/// Slots beyond `MAX_TRACKED` reserved for loss probes.
const PROBE_SLOTS: usize = 16;
/// Without observed reordering, this many later packets prove a loss at once.
const REORDER: u64 = 3;
const GRANULARITY: Duration = Duration::from_millis(1);
const INITIAL_RTT: Duration = Duration::from_millis(100);
/// Receivers hold an acknowledgement at most this long.
pub(crate) const MAX_ACK_DELAY: Duration = Duration::from_millis(5);
/// And this long if the sender expects a later packet to reveal a loss.
pub(crate) const LAZY_ACK_DELAY: Duration = Duration::from_millis(50);
/// How late a peer's timer may run on top of that: Windows wakes on ticks of 15.6 ms. A
/// sender asks again before this has passed, but calls nothing lost for silence until it
/// has. Otherwise it shrinks its window on a path that lost nothing.
const PEER_TIMER: Duration = Duration::from_millis(16);
/// A packet that nothing was heard of is remembered for so long, unless a later one is
/// acknowledged. Until then it may have arrived: the acknowledgements may be what got lost, as
/// when the peer sends more than we keep up with, or the round trip may have become longer.
/// By default a session that hears nothing for so long ends anyway.
const LONGEST_RTT: Duration = Duration::from_secs(15);
/// A timer that runs this late means that the application did not let us listen. What waited
/// in the socket meanwhile would make the round trip look longer than it is.
const STALL: Duration = Duration::from_millis(250);
/// Packets closer together than this share their fate, so repeating one in the other is of no use.
const APART: Duration = Duration::from_millis(8);
/// Longest wait between tail probes. A blackout ends within this time.
const MAX_PROBE_WAIT: Duration = Duration::from_millis(200);
/// The same for the first [`SOON`] of them. Most outages of a radio are over by then, and what
/// is waiting should not wait much longer than that.
const SOON_WAIT: Duration = Duration::from_millis(50);
/// About a second on a short path.
const SOON: u32 = 20;
/// Stop growing the window once this much queueing delay has built up.
const DELAY_TARGET: Duration = Duration::from_millis(25);
/// The same while more important messages wait behind that queue.
const HURRIED_TARGET: Duration = Duration::from_millis(6);
/// How long after the last of those it stays so.
const HURRY: Duration = Duration::from_secs(10);
/// On faster paths, look at the bigger picture only this often.
const MIN_ROUND: Duration = Duration::from_millis(5);
const MIN_RTT_WINDOW: Duration = Duration::from_secs(10);
/// The line got slower if for this long only [`SLOWER`] of the rate of the last two rounds
/// arrives, behind a queue of at least the same length.
const COLLAPSE: Duration = Duration::from_millis(50);
const SLOWER: f64 = 0.4;
/// While more important messages wait, look this often. The line got slower if the queue is at
/// least [`NOTICED`] and grew by [`RISE`] of the time since the last look. That we send less
/// ourselves also makes less arrive, but it never makes the queue grow.
const GLANCE: Duration = Duration::from_millis(20);
const NOTICED: Duration = Duration::from_millis(12);
const RISE: f64 = 0.2;
/// Queue to leave then.
const SPARE: Duration = Duration::from_millis(5);
/// Once somebody else was found to fill the queue, holding back like that only makes room for
/// them. Not for this long.
const RIVALS: Duration = Duration::from_secs(30);
/// How far a small message may go beyond a full window if it overtakes less important data.
const AHEAD: u64 = 3 * MTU;
/// Queueing delay that marks a loss as an overflow.
const QUEUE_EVIDENCE: Duration = Duration::from_millis(4);
/// A queue this long shows that the buffer holds more than a few packets, so that the next
/// queue is noticed before anything gets lost.
const DEEP: Duration = Duration::from_millis(10);
/// The path has room if so many round trips in a row filled the window but no queue.
const ROOM: u32 = 2;
/// This many round trips after congestion, go no further than what the path held then.
const SETTLED: u32 = 25;
/// Standard errors that make a dependence on load certain.
const SURE: f64 = 3.0;
/// The same for losses that strike while the queue is fuller than usual. At 3 some
/// lossy links with jitter were taken for full ones.
const SURE_FULL: f64 = 3.5;
/// Loss below this fraction never counts as congestion without signs of a queue.
const TOLERATED: f64 = 0.005;
/// How long another sender is assumed to keep filling the queue.
const CONTENDED: Duration = Duration::from_secs(10);
/// After congestion, redundancy stays off for this long.
const CAUTION: Duration = Duration::from_secs(1);
/// Frames one packet can carry that need tracking.
pub(crate) const MAX_SEGMENTS: usize = 12;

/// A tracked frame: channel slot, message or segment number, and shard.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Segment {
    pub channel: u8,
    pub unit: u16,
    pub number: u32,
}

/// Compact on purpose: one of these is written for every packet sent.
#[derive(Clone, Copy, Default)]
pub(crate) struct Segments {
    numbers: [u32; MAX_SEGMENTS],
    units: [u16; MAX_SEGMENTS],
    channels: [u8; MAX_SEGMENTS],
    /// Bit `i`: a sum over several packets may rebuild frame `i`, see `shield`.
    covered: u16,
    len: u8,
}
impl Segments {
    pub fn push(&mut self, s: Segment) {
        let i = self.len as usize;
        self.channels[i] = s.channel;
        self.units[i] = s.unit;
        self.numbers[i] = s.number;
        self.len += 1;
    }
    /// The same for a small frame that `shield` took.
    pub fn push_covered(&mut self, s: Segment) {
        self.covered |= 1 << self.len;
        self.push(s);
    }
    pub fn full(&self) -> bool {
        self.len as usize == MAX_SEGMENTS
    }
    fn iter(&self) -> impl Iterator<Item = Segment> + '_ {
        (0..self.len as usize).map(|i| Segment {
            channel: self.channels[i],
            unit: self.units[i],
            number: self.numbers[i],
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Status {
    Flying,
    Acked,
    /// Declared lost, but kept for a while in case it was only late.
    Lost,
}
struct Packet {
    pn: u64,
    at: Instant,
    bytes: u16,
    status: Status,
    /// Its acknowledgement may take `LAZY_ACK_DELAY`.
    lazy: bool,
    /// Bytes in flight including this packet.
    load: u32,
    /// Recent bytes including this packet.
    burst: u32,
    segments: Segments,
    /// Its segments were sent again before it was judged, so a verdict must not do so once more.
    repeated: bool,
}

impl Packet {
    /// Hand over the segments to send them again, but only once.
    fn repeat(&mut self, lost: impl FnMut(Segment)) {
        if !std::mem::replace(&mut self.repeated, true) {
            self.segments.iter().for_each(lost);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fate {
    Acked,
    Lost,
}

/// The peer acknowledged a packet that was never sent.
#[derive(Debug)]
pub(crate) struct BogusAck;

/// Lost and total packets, forgetting old ones.
#[derive(Clone, Copy, Default)]
struct Tally {
    lost: f64,
    total: f64,
}
impl Tally {
    fn add(&mut self, lost: bool) {
        // An effective memory of 256 packets.
        self.lost = self.lost * (255.0 / 256.0) + f64::from(u8::from(lost));
        self.total = self.total * (255.0 / 256.0) + 1.0;
    }
    fn rate(&self) -> f64 {
        if self.total > 0.0 {
            self.lost / self.total
        } else {
            0.0
        }
    }
}

/// Relates losses to the load at sending time, forgetting old packets.
#[derive(Clone, Copy, Default)]
struct Trend {
    n: f64,
    x: f64,
    xx: f64,
    y: f64,
    xy: f64,
}
impl Trend {
    fn add(&mut self, load: f64, lost: bool) {
        let y = f64::from(u8::from(lost));
        for (sum, new) in [
            (&mut self.n, 1.0),
            (&mut self.x, load),
            (&mut self.xx, load * load),
            (&mut self.y, y),
            (&mut self.xy, load * y),
        ] {
            *sum = *sum * (511.0 / 512.0) + new;
        }
    }
    fn loss(&self) -> f64 {
        if self.n > 0.0 { self.y / self.n } else { 0.0 }
    }
    /// A path with capacity C loses 1 - C/load, so relative to the load the slope
    /// is 1 - loss. Of a shared one we own only a part, and the slope is flatter. On a
    /// path that loses packets by itself it is 0. `again` widens the error for bursty
    /// loss.
    /// Several standard errors are asked for, since every loss puts the question anew.
    fn verdict(&self, again: f64) -> Verdict {
        if self.n < 30.0 || self.y < 1.0 {
            return Verdict::Unknown;
        }
        let (mean, loss) = (self.x / self.n, self.loss().min(0.95));
        let spread = self.xx / self.n - mean * mean;
        if spread <= mean * mean * 1e-3 {
            return Verdict::Unknown;
        }
        let slope = (self.xy / self.n - mean * loss) / spread * mean / (1.0 - loss);
        let correlation = ((again - loss) / (1.0 - loss)).max(0.0);
        let burst = (1.0 + correlation) / (1.0 - correlation).max(0.05);
        let error = (loss * (1.0 - loss) * burst / (self.n * spread)).sqrt() * mean / (1.0 - loss);
        if slope > (SURE * error).max(0.2) {
            Verdict::Congestion
        } else if slope + error < 0.5 {
            Verdict::Random
        } else {
            Verdict::Unknown
        }
    }
}

/// Tells whether losses strike while the queue is fuller than usual for this path.
///
/// A full queue drops packets, so those losses come with a delay near the top of what
/// the path shows. Losses that have nothing to do with load come at any delay. Ranks
/// compare the two without assuming how large the buffer is or how much delay varies.
#[derive(Clone, Copy)]
struct Fullness {
    /// Microseconds of delay of every so many packets, spread over the recent round trips. Counting
    /// packets matters: a sender of bursts meets its own queue more often than a clock.
    delays: [u32; 64],
    len: usize,
    /// Packets since the last sample.
    skipped: u64,
    /// Sum of the ranks at recent losses and their number, forgetting old ones.
    ranks: f64,
    losses: f64,
}
impl Fullness {
    fn new() -> Self {
        Self {
            delays: [0; 64],
            len: 0,
            skipped: 0,
            ranks: 0.0,
            losses: 0.0,
        }
    }
    /// Samples a few delays per round trip, so that they cover many of them.
    fn sample(&mut self, delay: Duration, packets: u64, round: u64) {
        self.skipped += packets;
        if self.skipped * 4 >= round {
            self.delays[self.len % 64] = delay.as_micros() as u32;
            self.len += 1;
            self.skipped = 0;
        }
    }
    /// Share of recent delays below this one. Equal ones count half.
    fn rank(&self, delay: Duration) -> Option<f64> {
        let seen = &self.delays[..self.len.min(64)];
        if seen.len() < 16 {
            return None;
        }
        let delay = delay.as_micros() as u32;
        let points: usize = seen
            .iter()
            .map(|d| match d.cmp(&delay) {
                Ordering::Less => 2,
                Ordering::Equal => 1,
                Ordering::Greater => 0,
            })
            .sum();
        Some(points as f64 / (2 * seen.len()) as f64)
    }
    /// Whether this loss came from a full queue. Ranks of unrelated losses are uniform:
    /// their mean is 1/2 and its variance 1/12 by the number of losses.
    fn overflowed(&mut self, delay: Duration) -> bool {
        let Some(rank) = self.rank(delay) else {
            return false;
        };
        self.ranks = self.ranks * (15.0 / 16.0) + rank;
        self.losses = self.losses * (15.0 / 16.0) + 1.0;
        let excess = self.ranks / self.losses - 0.5;
        rank > 0.5 && excess * (12.0 * self.losses).sqrt() > SURE_FULL
    }
}

/// A deliberate dip of the window to see the queue empty.
#[derive(Clone, Copy)]
struct Drain {
    /// Only done to measure the path's own delay again.
    refresh: bool,
    /// Standing queue beforehand.
    queue: Duration,
    /// Window to return to.
    window: u64,
    /// With less in flight, a queue of our own shrinks to about this round trip or less
    /// and still keeps the path busy, so at least this many bytes per second arrive. Next
    /// to others, whoever sends less gets less.
    ours: (Duration, f64),
    /// Smallest RTT seen meanwhile.
    floor: Duration,
    rounds: u8,
    /// Done to look once more, because a line that gets slower meanwhile looks like a rival.
    again: bool,
}

/// Growth while somebody else fills the queue: CUBIC of RFC 9438, as most senders use it.
/// Soon back to where it was, careful there, and then faster and faster.
#[derive(Clone, Copy)]
struct Cubic {
    since: Instant,
    /// The window before it was reduced, in packets.
    top: f64,
    /// Seconds until it is back there.
    back: f64,
    /// The queue that the others were found to keep.
    level: Duration,
}
impl Cubic {
    fn new(now: Instant, top: u64, window: u64, level: Duration) -> Self {
        let packets = |bytes: u64| bytes as f64 / MTU as f64;
        let (top, window) = (packets(top.max(window)), packets(window));
        Self {
            since: now,
            top,
            back: ((top - window) / 0.4).cbrt(),
            level,
        }
    }
    /// The window before it was reduced, in bytes.
    fn top(&self) -> u64 {
        (self.top * MTU as f64) as u64
    }
    /// The window to have at `at`, in bytes.
    fn target(&self, at: Instant) -> u64 {
        let t = at.saturating_duration_since(self.since).as_secs_f64() - self.back;
        ((self.top + 0.4 * t.powi(3)).max(0.0) * MTU as f64) as u64
    }
}

/// What a loss says about the path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    /// Loss does not depend on how much we send.
    Random,
    /// Loss grows with what is in flight.
    Congestion,
    /// Too few packets sent under light load to tell.
    Unknown,
}

/// TEMPORARY: a number from the environment, to try variants.
pub(crate) fn x(name: &str) -> f64 {
    thread_local!(static X: std::cell::RefCell<std::collections::HashMap<String, f64>> = Default::default());
    X.with(|m| *m.borrow_mut().entry(name.into()).or_insert_with(|| std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(0.0)))
}
/// What a silence changed, until it is clear whether anything got lost in it.
#[derive(Clone, Copy)]
struct Before {
    window: u64,
    threshold: u64,
    drain: Option<u64>,
    climb: Option<Cubic>,
    cubic: Option<Cubic>,
    congested_at: Option<Instant>,
    /// Packets called lost that may still come.
    open: u32,
}

pub(crate) struct Recovery {
    /// Grows on demand up to its bound. A small ring stays in the CPU cache.
    sent: VecDeque<Packet>,
    in_flight: u64,
    largest_acked: Option<u64>,
    /// Whether the path still carries larger datagrams.
    pub larger: Doubt,
    /// Deliberately skipped number. Acknowledging it proves the peer is guessing.
    pub skipped: Option<u64>,

    srtt: Option<Duration>,
    /// What stands in for it before the first sample.
    first: Duration,
    rttvar: Duration,
    latest: Duration,
    min_rtt: (Duration, Instant),
    /// Smallest RTT in this round trip and in the one before.
    round_rtt: [Duration; 2],
    round_end: u64,
    /// When the round began, what has arrived in it, and the rate of the last one.
    round_start: Instant,
    round_bytes: u64,
    /// The rate of the round before that. The last one may hold a part of the collapse.
    earlier: f64,
    /// Since when and how much, for [`COLLAPSE`].
    lately: (Instant, u64),
    /// The least of the recent round trips at that time.
    glanced: Duration,
    /// Packets from this one on were sent after the window followed a slower line.
    followed: u64,
    arrival: f64,
    round_due: Instant,
    /// The last few RTT samples. Their minimum ignores jitter but follows a queue.
    recent: [Duration; 8],
    samples: usize,
    /// Round trip of the newest packet that arrived.
    delivered: Duration,
    /// Extra time that reordered packets have needed.
    reorder: Duration,
    reordered_at: Instant,

    window: u64,
    /// Growth too small for a whole byte so far, in the units of `grow`.
    unspent: u64,
    threshold: u64,
    recovering_since: Option<Instant>,
    /// When losses were last judged. Packets sent before belong to that judgement.
    judged_at: Option<Instant>,
    /// Window and threshold before the last reduction that nothing yet confirms.
    undo: Option<(u64, u64)>,
    /// Most bytes in flight in this round trip and over the recent ones.
    round_peak: u64,
    peak: u64,
    /// Round trips in a row that filled the window but no queue. Stays 0 until the path has
    /// shown one.
    empty: u32,
    deep: bool,
    trend: Trend,
    /// Loss up to this rate was found to be the path's own.
    trusted: f64,
    /// Relates losses to the bytes sent within the last few milliseconds.
    bursts: Trend,
    fullness: Fullness,
    recent_bytes: f64,
    recent_at: Instant,
    /// The path drops bursts: pace everything.
    tight: Option<Instant>,
    congested_at: Option<Instant>,
    drain: Option<Drain>,
    contended: Option<Instant>,
    /// When a queue was last found to be somebody else's.
    rival: Option<Instant>,
    /// When a message last overtook less important data that was waiting to be sent.
    hurried: Option<Instant>,
    /// Only while that is set.
    cubic: Option<Cubic>,
    /// When a queue first ended slow start. Taken once that turns out to be a mistake.
    slowed: Option<Instant>,
    /// The way back up after a loss of our own, by the same curve. One packet for each round
    /// trip would take minutes on a long and fast path.
    climb: Option<Cubic>,
    tokens: f64,
    refilled: Instant,

    /// Loss process as seen in sending order.
    slow: Tally,
    fast: f64,
    again: Tally,
    burst: Duration,
    burst_from: Option<Instant>,
    last_lost: bool,
    /// Path conditions last handed out by `changed_path`.
    reported: Path,
    /// A round trip ended or a packet was lost since then.
    path_moved: bool,

    probed_at: Option<Instant>,
    loss_time: Option<Instant>,
    timeouts: u32,
    /// A late timer was let off, and nothing was acknowledged since.
    excused: bool,
    /// Packets allowed out regardless of the congestion window.
    pub probes: u8,
    pub lost: u64,
    pub why: [u64; 10],
    before: Option<Before>,
    /// Arrivals close together: when the last came, the wait before the first, and when the oldest
    /// and the newest packet of them left.
    bunch: (Instant, Duration, Instant, Instant),
    /// How long the line usually keeps packets back to hand them on together.
    pub held: Duration,
    pub trace: Option<Instant>,
}

impl Recovery {
    pub fn new(now: Instant) -> Self {
        Self {
            sent: VecDeque::new(),
            in_flight: 0,
            largest_acked: None,
            larger: Doubt::default(),
            skipped: None,
            srtt: None,
            first: INITIAL_RTT,
            rttvar: INITIAL_RTT / 2,
            latest: INITIAL_RTT,
            min_rtt: (Duration::MAX, now),
            round_rtt: [Duration::MAX; 2],
            round_end: 0,
            round_start: now,
            round_bytes: 0,
            earlier: 0.0,
            lately: (now, 0),
            glanced: Duration::MAX,
            followed: 0,
            arrival: 0.0,
            round_due: now,
            recent: [Duration::ZERO; 8],
            samples: 0,
            delivered: INITIAL_RTT,
            reorder: Duration::ZERO,
            reordered_at: now,
            window: INITIAL_WINDOW,
            unspent: 0,
            threshold: u64::MAX,
            recovering_since: None,
            judged_at: None,
            undo: None,
            round_peak: 0,
            peak: 0,
            empty: 0,
            deep: false,
            trend: Trend::default(),
            trusted: 0.0,
            bursts: Trend::default(),
            fullness: Fullness::new(),
            recent_bytes: 0.0,
            recent_at: now,
            tight: None,
            congested_at: None,
            drain: None,
            contended: None,
            rival: None,
            hurried: None,
            cubic: None,
            climb: None,
            slowed: None,
            tokens: INITIAL_WINDOW as f64,
            refilled: now,
            slow: Tally::default(),
            fast: 0.0,
            again: Tally::default(),
            burst: Duration::ZERO,
            burst_from: None,
            last_lost: false,
            reported: Path::default(),
            path_moved: false,
            probed_at: None,
            loss_time: None,
            timeouts: 0,
            excused: false,
            probes: 0,
            lost: 0,
            why: [0; 10],
            before: None,
            bunch: (now, Duration::ZERO, now, now),
            held: Duration::ZERO,
            trace: None,
        }
    }
    /// The handshake took this long, so what is lost before the first acknowledgement need not
    /// wait as on a long path. A longer time proves nothing: the application may have been slow.
    pub fn expect(&mut self, rtt: Duration) {
        self.first = rtt.min(INITIAL_RTT);
        self.rttvar = self.first / 2;
        self.latest = self.first;
    }
    pub fn rtt(&self) -> Option<Duration> {
        self.srtt
    }
    /// Without queues, as far as that was seen lately.
    pub fn min_rtt(&self) -> Option<Duration> {
        self.srtt.and(Some(self.min_rtt.0))
    }
    pub fn rtt_variation(&self) -> Duration {
        self.rttvar
    }
    /// Share of packets lost lately.
    pub fn loss(&self) -> f64 {
        self.slow.rate()
    }
    #[cfg(test)]
    pub fn squeeze(&mut self) {
        self.window = MIN_WINDOW;
    }
    pub fn window(&self) -> u64 {
        self.window
    }
    /// One past the newest packet the peer is known to have.
    pub fn arrived(&self) -> u64 {
        self.largest_acked.map_or(0, |pn| pn + 1)
    }
    /// Nothing has come back for several round trips, so the window is scarce and needed for
    /// whatever finds out when that ends.
    pub fn silent(&self) -> bool {
        self.timeouts > 1
    }
    pub fn in_flight(&self) -> u64 {
        self.in_flight
    }

    /// What the path takes at once and after that.
    pub fn capacity(&self) -> Capacity {
        Capacity {
            now: self.window.saturating_sub(self.in_flight) as usize,
            per_second: self.window as f64
                / self.srtt.unwrap_or(self.first).as_secs_f64().max(1e-6),
        }
    }
    /// Path conditions, if they moved enough to plan repairs anew.
    pub fn changed_path(&mut self, now: Instant) -> Option<Path> {
        if !std::mem::take(&mut self.path_moved) {
            return None;
        }
        let srtt = self.srtt?;
        // React to a rise at once and forget it slowly.
        let loss = self.slow.rate().max(self.fast * 0.75).min(0.5);
        let congested = self
            .congested_at
            .is_some_and(|t| now.saturating_duration_since(t) < CAUTION.max(srtt * 4));
        let old = &self.reported;
        let near = |a: f64, b: f64| (a - b).abs() <= 0.15 * a.max(b);
        let time = |a: Duration, b: Duration| {
            near(a.as_secs_f64(), b.as_secs_f64()) || a.abs_diff(b) < 2 * GRANULARITY
        };
        if congested == old.congested
            && (near(loss, old.loss) || loss.max(old.loss) < 2e-4)
            && time(srtt, old.rtt)
            && time(self.reorder, old.reorder)
        {
            return None;
        }
        self.reported = Path {
            rtt: srtt,
            queue: srtt.saturating_sub(self.min_rtt.0),
            reorder: self.reorder,
            loss,
            again: self.again(loss),
            burst: self.burst,
            congested,
        };
        Some(self.reported)
    }

    fn rate(&self) -> f64 {
        let gain = if self.tight.is_some() {
            1.0
        } else if self.window < self.threshold {
            2.0
        } else {
            1.25
        };
        let srtt = self.srtt.unwrap_or(self.first).as_secs_f64().max(1e-6);
        gain * self.window as f64 / srtt
    }
    /// Two timer ticks' worth, since timers rarely fire more than once per
    /// millisecond. On slower paths at least the initial window, or two packets
    /// where bursts are known to be dropped.
    fn burst(&self, rate: f64) -> f64 {
        let least = if self.tight.is_some() {
            2 * MTU
        } else {
            INITIAL_WINDOW
        };
        (least as f64).max((rate * TICKS).min(64.0 * MTU as f64))
    }
    /// Whether one more packet may be kept until it is acknowledged.
    pub fn has_room(&self) -> bool {
        self.sent.len() < MAX_TRACKED
    }
    #[cfg(test)]
    pub fn tracked(&self) -> usize {
        self.sent.len()
    }
    fn has_window(&self) -> bool {
        self.has_room() && self.in_flight + MTU <= self.window
    }
    /// Whether an ack-eliciting packet may leave now. Pacing applies only beyond an
    /// initial window in flight, so request and response traffic never waits for it,
    /// even after an RTT spike has lowered the pacing rate.
    pub fn can_send(&mut self, now: Instant) -> bool {
        if !self.has_window() {
            return false;
        }
        if self.in_flight + MTU <= INITIAL_WINDOW && self.tight.is_none() {
            return true;
        }
        if self.tokens < MTU as f64 {
            let rate = self.rate();
            let earned = rate * now.saturating_duration_since(self.refilled).as_secs_f64();
            self.tokens = (self.tokens + earned).min(self.burst(rate));
            self.refilled = now;
        }
        self.tokens >= MTU as f64
    }
    pub fn can_probe(&self) -> bool {
        self.probes > 0 && self.sent.len() < MAX_TRACKED + PROBE_SLOTS
    }
    /// When pacing alone holds data back, the time it lets go.
    pub fn pacing_deadline(&self) -> Option<Instant> {
        let short = MTU as f64 - self.tokens;
        (self.has_window() && short > 0.0)
            .then(|| self.refilled + Duration::from_secs_f64(short / self.rate()) + TICK)
    }

    #[inline(always)]
    pub fn on_sent(&mut self, now: Instant, pn: u64, bytes: usize, lazy: bool, segments: Segments) {
        let free = self.tight.is_none() && self.in_flight + MTU <= INITIAL_WINDOW;
        self.in_flight += bytes as u64;
        let idle = now.saturating_duration_since(self.recent_at).as_secs_f64();
        self.recent_bytes = self.recent_bytes / (1.0 + idle / 0.01) + bytes as f64;
        self.recent_at = now;
        self.round_peak = self.round_peak.max(self.in_flight);
        self.sent.push_back(Packet {
            pn,
            at: now,
            bytes: bytes as u16,
            status: Status::Flying,
            lazy,
            load: self.in_flight as u32,
            burst: self.recent_bytes as u32,
            segments,
            repeated: false,
        });
        self.tokens -= bytes as f64;
        if free && self.tokens < 0.0 {
            // Sent under the initial-window allowance: forfeit credit not yet claimed.
            self.tokens = 0.0;
            self.refilled = now;
        }
        self.probes = self.probes.saturating_sub(1);
    }

    #[inline(always)]
    pub fn on_ack(
        &mut self,
        now: Instant,
        next_pn: u64,
        ack: &Ack,
        mut fate: impl FnMut(Segment, Fate),
    ) -> Result<(), BogusAck> {
        let last = next_pn.checked_sub(1).ok_or(BogusAck)?;
        // Anything beyond `last` wraps to an impossibly old number.
        let behind = u64::from((last as u32).wrapping_sub(ack.largest));
        let largest = last.checked_sub(behind).ok_or(BogusAck)?;
        let covers = |pn: u64| {
            largest.checked_sub(pn).is_some_and(|d| {
                d < 64 * ACK_WORDS as u64 && ack.words[d as usize / 64] >> (d % 64) & 1 == 1
            })
        };
        if self.skipped.is_some_and(covers) {
            return Err(BogusAck);
        }
        let limited = self.in_flight * 2 >= self.window;
        self.why[7] += u64::from(!limited);
        let already = self.largest_acked;
        let (mut bytes, mut newest, mut late, mut first) = (0, None, 0, None);
        // It says nothing of older ones, and there can be many of those.
        let oldest = largest.saturating_sub(64 * ACK_WORDS as u64 - 1);
        let start = self.sent.partition_point(|p| p.pn < oldest);
        for p in self.sent.range_mut(start..) {
            if p.pn > largest {
                break;
            }
            if p.status == Status::Acked || !covers(p.pn) {
                continue;
            }
            self.round_bytes += u64::from(p.bytes);
            self.lately.1 += u64::from(p.bytes);
            if p.status == Status::Flying {
                self.in_flight -= u64::from(p.bytes);
                if self.recovering_since.is_none_or(|t| p.at > t) {
                    bytes += u64::from(p.bytes);
                }
            } else {
                // It was only late.
                self.lost -= 1;
                late += 1;
            }
            if already.is_some_and(|a| p.pn < a) {
                // A later packet was acknowledged first, so the path reorders.
                let took = now.saturating_duration_since(p.at);
                let extra = took.saturating_sub(self.delivered);
                let limit = self.srtt.unwrap_or(self.first);
                self.reorder = self.reorder.max(extra * 9 / 8).min(limit);
                self.reordered_at = now;
            }
            p.status = Status::Acked;
            if usize::from(p.bytes) > BASE_DATAGRAM {
                self.larger.arrived(p.pn);
            }
            newest = Some((p.pn, p.at, p.lazy));
            if first.is_none() && !p.lazy && already.is_none_or(|a| p.pn > a) {
                first = Some(p.at);
            }
            p.segments.iter().for_each(|s| fate(s, Fate::Acked));
        }
        let Some((pn, at, lazy)) = newest else {
            return Ok(());
        };
        if late > 0 && let Some(s) = self.trace { eprintln!("{:.3} was only late, undo {:?}", (now - s).as_secs_f64(), self.undo); }
        if late > 0 && let Some(b) = &mut self.before {
            b.open = b.open.saturating_sub(late);
            if b.open == 0 {
                let b = *b;
                self.before = None;
                self.window = self.window.max(b.window);
                self.threshold = self.threshold.max(b.threshold);
                (self.climb, self.cubic, self.congested_at) = (b.climb, b.cubic, b.congested_at);
                if let Some((d, window)) = self.drain.as_mut().zip(b.drain) {
                    d.window = d.window.max(window);
                }
            }
        }
        if let Some(first) = first {
            let last = newest.map_or(first, |n| n.1);
            self.gather(now, first, last);
        }
        if late > 0 && let Some((window, threshold)) = self.undo.take() {
            self.window = self.window.max(window);
            self.threshold = self.threshold.max(threshold);
        }
        let mut took = now.saturating_duration_since(at);
        // Not after a late timer: the time that the answer waited for us says nothing of
        // the path.
        if pn == largest && !self.excused {
            let meant = match lazy {
                true => LAZY_ACK_DELAY + MAX_ACK_DELAY,
                false => MAX_ACK_DELAY,
            };
            // A late timer is no part of the round trip.
            let delay = Duration::from_micros(ack.delay_us.into()).min(meant + PEER_TIMER);
            self.sample(now, took, delay);
            if lazy {
                // An earlier packet did not have to wait for this acknowledgement.
                took = took.saturating_sub(delay);
            }
            if already.is_none_or(|a| pn > a) {
                let newest = self.recent[self.samples.wrapping_sub(1) % 8];
                let packets = pn - already.unwrap_or(0);
                self.fullness.sample(newest, packets, self.peak / MTU);
            }
        }
        if already.is_none_or(|a| pn > a) {
            self.largest_acked = Some(pn);
            self.delivered = took;
        }
        self.timeouts = 0;
        self.excused = false;
        self.probes = 0;
        if pn >= self.round_end && now >= self.round_due {
            self.end_round(now, next_pn);
        }
        self.follow_a_slower_line(now, next_pn);
        if self.sent.len() == 1 && self.in_flight == 0 && !self.last_lost && self.trend.y <= 0.01 {
            // Request and response traffic: nothing left that could be lost.
            self.loss_time = None;
            self.sent.clear();
            self.slow.add(false);
            self.fast *= 31.0 / 32.0;
        } else {
            self.detect(now, |s| fate(s, Fate::Lost));
        }
        if self.larger.any() {
            let settled = self.sent.iter().filter(|p| p.status != Status::Flying);
            self.larger.examine(
                next_pn,
                settled.map(|p| {
                    let large = usize::from(p.bytes) > BASE_DATAGRAM;
                    (p.pn, large, p.status == Status::Lost)
                }),
            );
        }
        let reduced = self.recovering_since == Some(now);
        if limited && !reduced {
            self.grow(now, bytes);
            self.compete(now, bytes);
        }
        Ok(())
    }

    /// Packets arrive, the oldest and the newest of which left at `first` and `last`.
    fn gather(&mut self, now: Instant, first: Instant, last: Instant) {
        let (at, wait, from, to) = self.bunch;
        let since = now.saturating_duration_since(at);
        if since < GRANULARITY {
            self.bunch = (now, wait, from, last.max(to));
            return;
        }
        // A queue lets packets out as far apart as they went in, or further. Together after a
        // wait come those that were kept back. The peer does so as well, but only for so long.
        let held = to.saturating_duration_since(from).min(wait).saturating_sub(MAX_ACK_DELAY);
        self.held = (self.held * 15 + held) / 16;
        self.bunch = (now, since, first, last);
    }
    /// Half of what the delay varies by without a queue.
    fn slack(&self) -> Duration {
        (self.reorder / 2).max(Duration::from_secs_f64(self.held.as_secs_f64() * x("HELD")))
    }
    fn end_round(&mut self, now: Instant, next_pn: u64) {
        self.why[0] += 1;
        self.round_end = next_pn;
        self.round_due = now + MIN_ROUND;
        self.path_moved = true;
        if self
            .tight
            .is_some_and(|t| now.saturating_duration_since(t) >= CONTENDED)
        {
            self.tight = None;
        }
        if !self.contended(now) {
            self.contended = None;
            self.cubic = None;
        }
        let took = now.saturating_duration_since(self.round_start);
        self.earlier = self.arrival;
        self.arrival = self.round_bytes as f64 / took.as_secs_f64().max(1e-6);
        (self.round_start, self.round_bytes) = (now, 0);
        self.look_for_room(self.round_rtt[0]);
        self.steer(now, self.round_rtt[0]);
        self.round_rtt = [Duration::MAX, self.round_rtt[0]];

        self.peak = self.round_peak.max(self.peak - self.peak / 16);
        self.round_peak = self.in_flight;
        if !self.reorder.is_zero()
            && now.saturating_duration_since(self.reordered_at) >= MIN_RTT_WINDOW
        {
            self.reorder /= 2;
            self.reordered_at = now;
        }
    }
    /// A round lasts as long as the queue, too long to wait for its end when the line itself
    /// became much slower. What arrives says at once how much it holds now. If it was a rival
    /// after all, the queue stays, and `steer` goes back.
    fn follow_a_slower_line(&mut self, now: Instant, next_pn: u64) {
        let (since, bytes) = self.lately;
        let took = now.saturating_duration_since(since);
        let quick = self.quick(now);
        let every = if quick { GLANCE } else { COLLAPSE };
        if took < every || bytes < 8 * MTU {
            return;
        }
        self.lately = (now, 0);
        let rate = bytes as f64 / took.as_secs_f64();
        let least = self.recent.iter().min().copied().unwrap_or_default();
        let grew = least.saturating_sub(std::mem::replace(&mut self.glanced, least));
        // How much queue it takes, how much to leave, whether the line got slower, and by what
        // factor the window has to shrink at least.
        let (queue, spare, slower, factor) = match quick {
            true => (
                NOTICED,
                SPARE,
                grew.as_secs_f64() >= took.as_secs_f64() * RISE,
                1.2,
            ),
            false => {
                let usual = self.arrival.max(self.earlier);
                (COLLAPSE, DEEP, rate <= usual * SLOWER, 2.0)
            }
        };
        let holds = self.holds(rate, spare).max(INITIAL_WINDOW);
        if self.samples < 8
            || least <= self.min_rtt.0 + self.reorder.max(self.slack()) + queue
            || !slower
            || holds as f64 * factor > self.window as f64
            || self.contended(now)
            || self.largest_acked.is_none_or(|pn| pn < self.followed)
        {
            return;
        }
        self.drain = Some(Drain {
            refresh: false,
            queue: least.saturating_sub(self.min_rtt.0),
            window: self.window,
            ours: (
                Duration::from_secs_f64(least.as_secs_f64() / 2.0),
                rate / 2.0,
            ),
            floor: Duration::MAX,
            rounds: 0,
            again: false,
        });
        (self.window, self.threshold) = (holds, holds);
        self.climb = None;
        // This queue was noticed before anything got lost, so the next one will be as well.
        self.deep |= quick;
        self.recovering_since = Some(now);
        (self.arrival, self.earlier) = (rate, rate);
        // What is under way says nothing of the new window.
        if let Some(s) = self.trace { eprintln!("{:.3} follow: least {least:?} min {:?} window {} -> {holds}", (now - s).as_secs_f64(), self.min_rtt.0, self.window); }
        self.why[3] += 1;
        (self.followed, self.round_end) = (next_pn, next_pn);
        self.round_rtt[0] = Duration::MAX;
        (self.round_start, self.round_bytes) = (now, 0);
    }
    /// What the path holds at this rate, with so much of a queue.
    fn holds(&self, rate: f64, spare: Duration) -> u64 {
        (rate * (self.min_rtt.0 + spare).as_secs_f64()) as u64
    }

    fn look_for_room(&mut self, round_rtt: Duration) {
        let queue = round_rtt.saturating_sub(self.min_rtt.0);
        self.deep |= round_rtt != Duration::MAX && queue >= DEEP + self.slack();
        let full = self.round_peak * 4 >= self.window * 3;
        if self.deep && full && queue <= QUEUE_EVIDENCE && self.drain.is_none() {
            self.empty += 1;
        } else {
            self.empty = 0;
        }
    }

    fn sample(&mut self, now: Instant, rtt: Duration, ack_delay: Duration) {
        let mut least = rtt;
        let mut ack_delay = ack_delay;
        if ack_delay > MAX_ACK_DELAY {
            // Some paths only ever see late acknowledgements. A peer that lies about the
            // delay makes the path look full and slows down what it receives itself.
            least = rtt.saturating_sub(ack_delay);
            ack_delay = rtt - least;
        }
        self.latest = rtt;
        if least <= self.min_rtt.0 {
            self.min_rtt = (least, now);
        } else if least - self.min_rtt.0 <= GRANULARITY.max(self.min_rtt.0 / 32) + self.slack()
        {
            // Close enough to confirm it.
            self.min_rtt.1 = now;
        }
        let adjusted = if rtt >= self.min_rtt.0 + ack_delay {
            rtt - ack_delay
        } else {
            rtt
        };
        self.round_rtt[0] = self.round_rtt[0].min(adjusted);
        self.recent[self.samples % 8] = adjusted;
        self.samples += 1;
        self.srtt = Some(match self.srtt {
            None => {
                self.rttvar = adjusted / 2;
                adjusted
            }
            Some(s) => {
                self.rttvar = (self.rttvar * 3 + s.abs_diff(adjusted)) / 4;
                (s * 7 + adjusted) / 8
            }
        });
    }

    /// Delay that every recent packet suffered. Jitter does not count, because
    /// some packets escape it.
    fn standing_queue(&self) -> Duration {
        let recent = self.round_rtt[0].min(self.round_rtt[1]);
        if recent == Duration::MAX {
            return Duration::ZERO;
        }
        recent.saturating_sub(self.min_rtt.0)
    }

    /// A message overtook less important data. It cannot overtake what is in the network, so
    /// keep that short.
    pub fn hurry(&mut self, now: Instant) {
        self.hurried = Some(now);
    }
    /// Somebody else filled the queue not long ago.
    fn beside_a_rival(&self, now: Instant) -> bool {
        let recent = |t: Instant| now.saturating_duration_since(t) < RIVALS;
        self.rival.is_some_and(recent)
    }
    /// Messages wait behind the queue, and it is ours.
    fn quick(&self, now: Instant) -> bool {
        self.target(now) < DELAY_TARGET && !self.beside_a_rival(now)
    }
    /// Whether a small message may leave although the window is full, because it overtakes
    /// less important data. Behind the queue of somebody else it would only get lost.
    pub fn can_overtake(&self, now: Instant) -> bool {
        self.timeouts == 0
            && self.tight.is_none()
            && self.has_room()
            && self.in_flight + MTU <= self.window + AHEAD
            && !self.beside_a_rival(now)
    }
    /// How much queue of our own is fine.
    fn target(&self, now: Instant) -> Duration {
        let recent = |t: Instant| now.saturating_duration_since(t) < HURRY;
        match self.hurried.is_some_and(recent) {
            true => HURRIED_TARGET,
            false => DELAY_TARGET,
        }
    }

    pub fn largest_acked(&self) -> Option<u64> {
        self.largest_acked
    }

    fn grow(&mut self, now: Instant, bytes: u64) {
        let least = self.recent.iter().min().copied().unwrap_or_default();
        let queue = least.saturating_sub(self.min_rtt.0);
        // Few packets show the jitter rather than the queue. More of them also see the least
        // delay, and with this allowance they would fill the queue.
        let noise = match self.window < 2 * MIN_WINDOW {
            true => self.slack(),
            false => Duration::from_secs_f64(self.held.as_secs_f64() * x("HELD")),
        };
        self.why[if queue <= self.target(now) + noise { 5 } else { 6 }] += 1;
        if self.window < self.threshold {
            // Doubling overshoots, so leave slow start at the first sign of a queue.
            let hint = QUEUE_EVIDENCE.max(self.min_rtt.0 / 8);
            // Unless others are known to fill it.
            if queue > hint.min(self.target(now)) + self.slack() && self.contended.is_none() {
                self.threshold = self.window;
                self.why[9] += 1;
                self.slowed = Some(now);
            }
            self.window += bytes;
        } else if queue <= self.target(now) + noise || self.contended.is_some() {
            // Matches the average rate of a sender that halves and adds one packet.
            let (earned, price) = (MTU * bytes * 53 + self.unspent, 100 * self.window);
            self.window += earned / price;
            self.unspent = earned % price;
            // Only over an empty queue and up to what the path held. Beyond, it would fill it.
            let empty = queue <= QUEUE_EVIDENCE && self.contended.is_none();
            if let Some(climb) = self.climb.filter(|c| empty && self.window < c.top()) {
                self.follow(climb, now, bytes);
            }
            if empty {
                self.window += self.room(now) * bytes / self.window;
            }
        }
        self.window = self.window.min(MAX_WINDOW);
    }

    /// How much to add in this round trip because the path seems to carry more, such as after
    /// its rate went up or somebody else stopped. Twice as much each time.
    fn room(&self, now: Instant) -> u64 {
        // Small messages do not wait for long behind a queue that is noticed so soon.
        let (rounds, first) = match self.quick(now) {
            true => (1, MTU.max(self.window / 32)),
            false => (ROOM, MTU),
        };
        let Some(doubled) = self.empty.checked_sub(rounds) else {
            return 0;
        };
        let more = (first << doubled.min(20)).min(self.window / 8);
        let settling = self
            .congested_at
            .is_some_and(|t| now.saturating_duration_since(t) < self.min_rtt.0 * SETTLED);
        match self.climb.filter(|_| settling) {
            // Random losses in a queue look like an overflow, so do not hurry into one again.
            Some(c) => more.min(c.top().saturating_sub(self.window)),
            None => more,
        }
    }

    /// Take a share of a queue that others keep full. Without this it takes minutes.
    fn compete(&mut self, now: Instant, bytes: u64) {
        let Some(cubic) = self.cubic.filter(|_| self.drain.is_none()) else {
            return;
        };
        self.follow(cubic, now, bytes);
    }
    /// Grow towards where the curve is a round trip later.
    fn follow(&mut self, cubic: Cubic, now: Instant, bytes: u64) {
        // Spread over the round trip in which the acknowledgements come.
        let target = cubic.target(now + self.srtt.unwrap_or(self.first));
        let missing = target.min(self.window * 3 / 2).saturating_sub(self.window);
        self.window = (self.window + missing * bytes / self.window).min(MAX_WINDOW);
    }

    /// Judge losses that came without a queue.
    fn verdict(&mut self, now: Instant) -> Verdict {
        let loss = self.trend.loss();
        let again = self.again(loss);
        if self.bursts.verdict(again) == Verdict::Congestion {
            // Bursts do not fit through the bottleneck.
            self.tight = Some(now);
            return Verdict::Congestion;
        }
        match self.trend.verdict(again) {
            // Stand by the last finding while the loss is no worse than then.
            Verdict::Unknown if self.trusted > 0.0 && loss <= self.trusted => Verdict::Random,
            Verdict::Random => {
                self.trusted = loss * 1.3 + 0.01;
                Verdict::Random
            }
            Verdict::Congestion => {
                self.trusted = 0.0;
                Verdict::Congestion
            }
            Verdict::Unknown => Verdict::Unknown,
        }
    }
    /// Chance of another loss right after one. Few observations say little, so the
    /// overall rate counts as some more of them.
    fn again(&self, loss: f64) -> f64 {
        let loss = loss.min(0.95);
        ((self.again.lost + 4.0 * loss) / (self.again.total + 4.0)).clamp(loss, 0.95)
    }

    /// Decide what new losses mean, at most once per round trip.
    fn on_loss(&mut self, now: Instant) {
        self.judged_at = Some(now);
        self.before = None;
        let newest = self.recent[self.samples.wrapping_sub(1) % 8];
        let queue = self.fullness.overflowed(newest) || self.standing_queue() > self.evidence();
        if !queue && self.slow.rate().max(self.trend.loss()) < TOLERATED && self.fast < 0.1 {
            return;
        }
        let verdict = if queue {
            Verdict::Congestion
        } else {
            self.verdict(now)
        };
        if let Some(d) = &mut self.drain
            && verdict == Verdict::Congestion
        {
            // Lost before there was less in flight. That is where to go back to, a little
            // lower, if the queue turns out to be somebody else's.
            d.window = (d.window * 7 / 10).max(MIN_WINDOW);
            self.undo = None;
            self.congested_at = Some(now);
            self.recovering_since = Some(now);
            return;
        }
        if let Some(s) = self.trace { eprintln!("{:.3} loss {verdict:?} timeouts {} fuller {} standing {:?} evidence {:?} reorder {:?} slow {:.4} fast {:.3} trend {:.4} window {} srtt {:?} var {:?}", (now - s).as_secs_f64(), self.timeouts, queue, self.standing_queue(), self.evidence(), self.reorder, self.slow.rate(), self.fast, self.trend.loss(), self.window, self.srtt.unwrap(), self.rttvar); }
        let mut floor = MIN_WINDOW;
        match verdict {
            Verdict::Random => return self.restore(),
            Verdict::Congestion => {
                self.undo = None;
                self.congested_at = Some(now);
            }
            // Reduce once and see whether that makes a difference. Heavy loss does not
            // get the benefit of the doubt.
            Verdict::Unknown if self.undo.is_some() && self.trend.loss() < 0.1 => return,
            Verdict::Unknown => {
                self.undo = self.undo.or(Some((self.window, self.threshold)));
                // What a new connection may send blindly is no risk here either.
                floor = INITIAL_WINDOW.min(self.window);
            }
        }
        self.recovering_since = Some(now);
        let before = self.used();
        self.why[4] += 1;
        self.window = (before * 7 / 10).max(floor);
        self.threshold = self.window;
        self.drain = None;
        // What the path itself held: the rest was in the queue.
        let share = self.min_rtt.0.as_secs_f64() / self.latest.max(self.min_rtt.0).as_secs_f64();
        let held = (before as f64 * share) as u64;
        // On a path that holds little, one packet for each round trip is quick enough.
        self.climb =
            (held > INITIAL_WINDOW).then(|| Cubic::new(now, held, self.window, Duration::ZERO));
        if let Some(cubic) = &mut self.cubic {
            *cubic = Cubic::new(now, before, self.window, cubic.level);
        }
    }
    /// The part of the window that was really used lately. Reducing an idle window
    /// would change nothing.
    fn used(&self) -> u64 {
        self.window.min(self.round_peak.max(self.peak))
    }
    /// The last reduction was a mistake.
    fn restore(&mut self) {
        if let Some((window, threshold)) = self.undo.take() {
            self.window = self.window.max(window);
            self.threshold = self.threshold.max(threshold);
        }
    }
    /// Standing delay that proves a queue rather than jitter. A queue keeps order,
    /// so an overtaking path needs more proof.
    fn evidence(&self) -> Duration {
        QUEUE_EVIDENCE.max(self.min_rtt.0 / 16) + self.slack()
    }

    /// Once per round trip: measure the path without our own queue now and then,
    /// and drain a queue that keeps standing.
    fn steer(&mut self, now: Instant, round_rtt: Duration) {
        if round_rtt == Duration::MAX {
            return;
        }
        if let Some(d) = &mut self.drain {
            d.floor = d.floor.min(round_rtt);
            d.rounds += 1;
            if d.rounds < 3 {
                return;
            }
            let (d, queue) = (*d, d.floor.saturating_sub(self.min_rtt.0));
            if let Some(s) = self.trace { eprintln!("{:.3} drained: queue was {:?}, now {queue:?}, refresh {}, window {} -> {}", (now - s).as_secs_f64(), d.queue, d.refresh, self.window, d.window); }
            self.drain = None;
            if d.refresh {
                self.min_rtt = (d.floor, now);
                self.window = self.window.max(d.window);
            } else if d.floor < d.ours.0 && self.arrival > d.ours.1 {
                // It is ours, whatever it looked like before.
                self.contended = None;
                self.cubic = None;
            } else if queue > (d.queue / 2).max(DELAY_TARGET / 2) {
                if !d.again && self.cubic.is_none() && self.quick(now) {
                    // Or the line got slower only now. Look once more before giving up on
                    // short queues for so long.
                    let holds = self.holds(self.arrival, SPARE).max(MIN_WINDOW);
                    self.window = self.window.min(holds);
                    self.threshold = self.threshold.min(self.window);
                    self.drain = Some(Drain {
                        queue,
                        ours: (d.floor * 3 / 4, self.arrival * 0.75),
                        floor: Duration::MAX,
                        rounds: 0,
                        again: true,
                        ..d
                    });
                    return;
                }
                // It is not our queue. Holding back would only starve us.
                // Less than that may also be what a line that got slower has left of ours.
                self.contended = Some(now);
                self.why[8] += 1;
                self.rival = Some(now);
                if self.cubic.is_some() && queue + DELAY_TARGET < d.queue {
                    // But what came on top of it was. Or the path only became longer.
                    self.cubic = None;
                    self.window = self.window.max(d.window * 7 / 10);
                    return;
                }
                self.window = self.window.max(d.window);
                // So it was theirs as well that ended slow start, unless that is long ago.
                // Go on once, as anybody would who only looks at losses. The usual growth
                // takes minutes from there.
                let recent = |t: Instant| now.saturating_duration_since(t) < CONTENDED;
                // Not while messages wait behind it: a line that got slower may look the same.
                let hurried = self.target(now) < DELAY_TARGET;
                if self.slowed.take().is_some_and(recent) && !hurried {
                    self.threshold = u64::MAX;
                }
                let start = Cubic::new(now, self.window, self.window, queue);
                self.cubic.get_or_insert(start).level = queue;
            }
            return;
        }
        let queue = round_rtt.saturating_sub(self.min_rtt.0);
        let refresh = now.saturating_duration_since(self.min_rtt.1) >= MIN_RTT_WINDOW;
        if refresh && queue <= QUEUE_EVIDENCE {
            // The path itself changed a little. No need to look closer.
            self.min_rtt = (round_rtt, now);
            return;
        }
        let used = self.used();
        let target = if refresh {
            used / 2
        } else if queue > self.target(now) + self.slack()
            && (!self.contended(now)
                || self
                    .cubic
                    .is_some_and(|c| queue > c.level + DELAY_TARGET * 2))
        {
            let share = (self.min_rtt.0 + QUEUE_EVIDENCE).as_secs_f64() / round_rtt.as_secs_f64();
            (used as f64 * share.max(0.4)) as u64
        } else {
            return;
        };
        self.why[if refresh { 2 } else { 1 }] += 1;
        let target = target.max(MIN_WINDOW).min(self.window);
        // Half of what would be missing if it all depended on us.
        let half = (1.0 + (target as f64 / used as f64).min(1.0)) / 2.0;
        self.drain = Some(Drain {
            refresh,
            queue,
            window: self.window,
            ours: (
                Duration::from_secs_f64(self.latest.as_secs_f64() * half),
                self.arrival * half,
            ),
            floor: Duration::MAX,
            rounds: 0,
            again: false,
        });
        self.window = target;
        self.threshold = self.threshold.min(self.window);
    }
    /// Another sender keeps the queue full, so delay says nothing about our share.
    fn contended(&self, now: Instant) -> bool {
        self.contended
            .is_some_and(|t| now.saturating_duration_since(t) < CONTENDED)
    }

    fn detect(&mut self, now: Instant, mut lost: impl FnMut(Segment)) {
        self.loss_time = None;
        let Some(largest) = self.largest_acked else {
            return;
        };
        let margin = if self.reorder.is_zero() {
            (self.min_rtt.0 / 8).clamp(GRANULARITY, 4 * GRANULARITY)
        } else {
            self.reorder
        };
        let wait = self.delivered + margin;
        let mut newest = None;
        for p in &mut self.sent {
            if p.pn >= largest {
                break;
            }
            if p.status != Status::Flying {
                continue;
            }
            let surely = self.reorder.is_zero() && p.pn + REORDER <= largest;
            if surely || now.saturating_duration_since(p.at) >= wait {
                p.status = Status::Lost;
                self.in_flight -= u64::from(p.bytes);
                self.lost += 1;
                if usize::from(p.bytes) > BASE_DATAGRAM {
                    self.larger.lost(p.pn);
                }
                newest = Some(p.at);
                self.fast = self.fast * (31.0 / 32.0) + 1.0 / 32.0;
                self.path_moved = true;
                p.repeat(&mut lost);
            } else {
                // Those sent later have more time left.
                self.loss_time = Some(p.at + wait);
                break;
            }
        }
        self.forget(now, LONGEST_RTT);
        if let Some(at) = newest
            && self.judged_at.is_none_or(|t| at > t)
        {
            self.on_loss(now);
        }
    }

    /// The small frames of a packet that got lost but which the peer rebuilt. For congestion
    /// control it stays lost.
    pub fn rebuilt(&self, pn: u64, mut settled: impl FnMut(Segment)) {
        let i = self.sent.partition_point(|p| p.pn < pn);
        if let Some(p) = self.sent.get(i).filter(|p| p.pn == pn) {
            let covered = |i: &usize| p.segments.covered >> i & 1 == 1;
            let all = p.segments.iter().enumerate();
            all.filter(|(i, _)| covered(i))
                .for_each(|(_, s)| settled(s));
        }
    }

    /// Drop settled packets in sending order and learn from them. A lost one is kept for a
    /// while, since it may only be late, and for `unheard` if no later one is acknowledged.
    fn forget(&mut self, now: Instant, unheard: Duration) {
        let patience = self.srtt.unwrap_or(self.first) + self.reorder + self.delivered;
        while let Some(p) = self.sent.front() {
            let lost = match p.status {
                Status::Flying => break,
                Status::Acked => false,
                Status::Lost => {
                    let patience = match self.largest_acked {
                        Some(a) if p.pn < a => patience,
                        _ => patience.max(unheard),
                    };
                    if now.saturating_duration_since(p.at) < patience
                        && self.sent.len() < MAX_TRACKED / 2
                    {
                        break;
                    }
                    true
                }
            };
            self.slow.add(lost);
            let large = usize::from(p.bytes) > BASE_DATAGRAM;
            self.larger.forget(p.pn, large, lost);
            if !lost {
                self.fast *= 31.0 / 32.0;
            }
            if self.last_lost {
                self.again.add(lost);
            }
            // Without any loss there is nothing to explain.
            if lost || self.trend.y > 0.01 {
                self.trend.add(f64::from(p.load), lost);
                self.bursts.add(f64::from(p.burst), lost);
            }
            if lost {
                let from = *self.burst_from.get_or_insert(p.at);
                self.burst = self.burst.max(p.at.saturating_duration_since(from));
            } else if self.burst_from.take().is_some() {
                self.burst = self.burst * 15 / 16;
            }
            self.last_lost = lost;
            self.sent.pop_front();
        }
    }

    fn base_timeout(&self, lazy: bool) -> Duration {
        let delay = if lazy { LAZY_ACK_DELAY } else { MAX_ACK_DELAY };
        self.srtt.unwrap_or(self.first) + (self.rttvar * 4).max(GRANULARITY) + delay
    }
    /// The wait before silence counts against a packet. On a path that jitters less than a
    /// peer's timer, that is more than the wait before asking again. Elsewhere they are one.
    fn patience(&self, lazy: bool) -> Duration {
        let delay = if lazy { LAZY_ACK_DELAY } else { MAX_ACK_DELAY };
        let late = self.srtt.unwrap_or(self.first) + delay + PEER_TIMER;
        self.base_timeout(lazy).max(late)
    }
    fn timeout(&self, lazy: bool) -> Duration {
        let base = self.base_timeout(lazy);
        // The first probes repair a lost tail. Later ones back off.
        let most = match self.timeouts < SOON {
            true => SOON_WAIT,
            false => MAX_PROBE_WAIT,
        };
        (base * (1 << self.timeouts.saturating_sub(2).min(6))).min(most.max(base))
    }
    pub fn deadline(&self) -> Option<Instant> {
        if self.in_flight == 0 {
            return None;
        }
        self.loss_time.or_else(|| {
            let mut flying = self.sent.iter().filter(|p| p.status == Status::Flying);
            let due =
                |p: &Packet| self.probed_at.map_or(p.at, |t| t.max(p.at)) + self.timeout(p.lazy);
            let oldest = flying.next()?;
            // A later one can be due sooner only if this one is in no hurry.
            let hasty = match oldest.lazy {
                true => flying.find(|p| !p.lazy),
                false => None,
            };
            Some(hasty.map_or(due(oldest), |p| due(p).min(due(oldest))))
        })
    }
    /// While nothing is heard, whatever leaves may be the first packet that arrives again. Hand
    /// over what a few small packets before it held, so that it goes along and need not wait for
    /// a probe or another round trip.
    pub fn go_along(&mut self, now: Instant, mut lost: impl FnMut(Segment)) {
        if self.timeouts == 0 || self.in_flight > MTU {
            return;
        }
        let old = |p: &&mut Packet| {
            // Not what left in this very moment.
            p.status == Status::Flying && now.saturating_duration_since(p.at) >= APART
        };
        let sent = self.sent.iter_mut().filter(old);
        sent.for_each(|p| p.repeat(&mut lost));
    }
    /// Run expired timers. `lost` receives frames to retransmit.
    pub fn on_timeout(&mut self, now: Instant, mut lost: impl FnMut(Segment)) {
        let Some(due) = self.deadline().filter(|&t| t <= now) else {
            return;
        };
        let stalled = now.saturating_duration_since(due) >= STALL;
        if stalled && !self.excused {
            // We did not run for a while, so the answers may be waiting in the socket.
            // Calling it all lost would collapse the window and fill the path with repeats
            // just when there is the most to catch up on. So ask again from now.
            self.excused = true;
            self.probed_at = Some(now);
            self.loss_time = None;
            return;
        }
        if self.loss_time.is_some() {
            return self.detect(now, lost);
        }
        self.probes = 2;
        let due_a_verdict = |p: &Packet| {
            p.status == Status::Flying
                && now.saturating_duration_since(p.at) >= self.patience(p.lazy)
        };
        if self.timeouts == 0 && !self.sent.iter().any(due_a_verdict) {
            // The peer may only be waiting for its timer, so this is no verdict. But if the
            // packet is gone, a question without its data would cost one more round trip.
            let old = [false, true].map(|lazy| self.base_timeout(lazy));
            let due = |p: &&mut Packet| {
                let age = now.saturating_duration_since(p.at);
                p.status == Status::Flying && !p.repeated && age >= old[usize::from(p.lazy)]
            };
            let probes = self.probes.into();
            let sent = self.sent.iter_mut().filter(due).take(probes);
            sent.for_each(|p| p.repeat(&mut lost));
            self.probed_at = Some(now);
            return;
        }
        self.timeouts += 1;
        // Only earlier losses. Those of now are old as well, but their acknowledgement may
        // still be on its way.
        // We may have slept. Then an answer that waited for us says nothing about the path.
        let unheard = match stalled {
            true => Duration::ZERO,
            false => LONGEST_RTT,
        };
        self.forget(now, unheard);
        // Everything this old counts as lost, so that it no longer blocks newer
        // data. A late acknowledgement takes that back.
        let old = [false, true].map(|lazy| self.base_timeout(lazy));
        let mut any = 0;
        for p in &mut self.sent {
            let old = old[usize::from(p.lazy)];
            if p.status != Status::Flying || now.saturating_duration_since(p.at) < old {
                continue;
            }
            p.status = Status::Lost;
            self.in_flight -= u64::from(p.bytes);
            self.lost += 1;
            if usize::from(p.bytes) > BASE_DATAGRAM {
                self.larger.lost(p.pn);
            }
            any += 1;
            p.repeat(&mut lost);
        }
        self.probed_at = Some(now);
        if stalled {
            self.forget(now, unheard);
        }
        if self.timeouts == 1 {
            // One silent round trip is no worse than any other loss.
            if any > 0 {
                let before = Before {
                    window: self.window,
                    threshold: self.threshold,
                    drain: self.drain.map(|d| d.window),
                    climb: self.climb,
                    cubic: self.cubic,
                    congested_at: self.congested_at,
                    open: any,
                };
                self.on_loss(now);
                self.before = (x("UNDO") > 0.0).then_some(before);
            }
        } else if self.timeouts <= 3 {
            // Nothing gets through. Slow down, but aim for what worked before.
            self.undo = self.undo.or(Some((self.window, self.threshold)));
            self.threshold = (self.used() / 2).max(MIN_WINDOW);
            self.window = if self.timeouts == 2 {
                self.threshold
            } else {
                MIN_WINDOW
            };
            self.recovering_since = Some(now);
            self.drain = None;
        }
    }
}

impl Recovery {
    /// The path to the peer changed. Whatever was in flight cannot be counted on,
    /// which says nothing about congestion. `lost` receives segments to send again.
    /// A different network also needs fresh RTT and window estimates.
    pub fn on_path_change(
        &mut self,
        now: Instant,
        new_network: bool,
        mut lost: impl FnMut(Segment),
    ) {
        for mut p in self.sent.drain(..).filter(|p| p.status == Status::Flying) {
            p.repeat(&mut lost);
        }
        self.in_flight = 0;
        self.loss_time = None;
        self.timeouts = 0;
        self.probes = 0;
        if new_network {
            *self = Self {
                sent: std::mem::take(&mut self.sent),
                largest_acked: self.largest_acked,
                skipped: self.skipped,
                lost: self.lost,
                ..Self::new(now)
            };
        }
    }
}

#[cfg(test)]
impl Recovery {
    pub fn check(&self) {
        let flying = self.sent.iter().filter(|p| p.status == Status::Flying);
        let bytes: u64 = flying.map(|p| u64::from(p.bytes)).sum();
        assert_eq!(self.in_flight, bytes, "bytes in flight");
        assert!(
            self.sent.len() <= MAX_TRACKED + PROBE_SLOTS,
            "{}",
            self.sent.len()
        );
        assert!(self.window >= MTU && self.window <= MAX_WINDOW);
        assert!(self.tokens.is_finite());
    }
}

/// Seconds of traffic that pacing releases at once.
const TICKS: f64 = 0.002;
/// Avoids a zero-length wait when rounding pacing deadlines.
const TICK: Duration = Duration::from_micros(1);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_losses_near_the_top_of_the_delay_range_mean_a_full_queue() {
        let delay = |i: u64| Duration::from_micros(20_000 + i * 7919 % 5000);
        let run = |lossy: &dyn Fn(u64, Duration) -> bool| {
            let mut f = Fullness::new();
            let mut found = 0;
            for i in 0..20_000 {
                f.sample(delay(i), 1, 4);
                if lossy(i, delay(i)) {
                    found += u32::from(f.overflowed(delay(i)));
                }
            }
            found
        };
        // The queue drops what would wait longest.
        assert!(run(&|_, d| d > Duration::from_micros(24_900)) > 300);
        // Every 97th packet is lost, whatever its delay.
        assert_eq!(run(&|i, _| i % 97 == 0), 0);
        // Losses at low delay do not come from our queue either.
        assert_eq!(run(&|_, d| d < Duration::from_micros(20_100)), 0);
    }
    #[test]
    fn a_constant_delay_says_nothing_about_the_queue() {
        let mut f = Fullness::new();
        for _ in 0..1000 {
            f.sample(Duration::from_millis(20), 1, 4);
            assert!(!f.overflowed(Duration::from_millis(20)));
        }
    }

    #[test]
    fn pacing_keeps_its_rate_with_millisecond_timers() {
        for tight in [false, true] {
            let mut now = Instant::now();
            let mut r = Recovery::new(now);
            r.srtt = Some(Duration::from_millis(4));
            r.window = 160 * MTU;
            r.threshold = r.window;
            r.tight = tight.then_some(now);
            let expected = r.rate() * 0.2;
            let mut sent = 0;
            for _ in 0..200 {
                now += Duration::from_millis(1);
                // Everything arrived meanwhile, so only pacing holds data back.
                r.in_flight = INITIAL_WINDOW;
                r.sent.clear();
                while r.can_send(now) {
                    send(&mut r, now, sent);
                    sent += 1;
                }
            }
            let share = (sent * MTU) as f64 / expected;
            assert!((0.7..1.1).contains(&share), "{share}, tight: {tight}");
        }
    }

    #[test]
    fn an_rtt_spike_does_not_pace_request_response_traffic() {
        let mut now = Instant::now();
        let mut r = Recovery::new(now);
        for pn in 0..200 {
            assert!(r.can_send(now), "packet {pn}");
            send(&mut r, now, pn);
            now += Duration::from_micros(if pn == 0 { 200_000 } else { 40 });
            r.on_ack(now, pn + 1, &ack(pn as u32, 1), |_, _| {})
                .unwrap();
        }
    }

    /// Send one packet and acknowledge it `after` later, held for `held` of that.
    fn answered(r: &mut Recovery, now: &mut Instant, pn: u64, after: Duration, held: Duration) {
        send(r, *now, pn);
        *now += after;
        let ack = Ack {
            delay_us: held.as_micros() as u32,
            ..ack(pn as u32, 1)
        };
        r.on_ack(*now, pn + 1, &ack, |_, _| {}).unwrap();
    }

    #[test]
    fn a_peer_whose_timer_runs_late_is_asked_again_and_nothing_is_called_lost() {
        let ms = Duration::from_millis;
        let mut now = Instant::now();
        let mut r = Recovery::new(now);
        for pn in 0..50 {
            answered(&mut r, &mut now, pn, ms(1), ms(0));
        }
        let (window, sent) = (r.window(), now);
        let mut again = vec![];
        send(&mut r, now, 50);
        // Silent until the peer's next tick of 15.6 ms.
        while r.deadline().unwrap() < sent + ms(16) {
            now = r.deadline().unwrap();
            r.on_timeout(now, |s| again.push(s.number));
            assert!(r.can_probe());
        }
        now = sent + ms(16);
        let ack = Ack {
            delay_us: 15_000,
            ..ack(50, 1)
        };
        r.on_ack(now, 51, &ack, |_, _| {}).unwrap();
        assert_eq!((r.lost, r.window() >= window), (0, true));
        assert_eq!(again, [50], "its data goes along, once");
        assert!(r.rtt().unwrap() < ms(2), "{:?}", r.rtt());
        // Silence beyond that is loss.
        send(&mut r, now, 51);
        while r.lost == 0 {
            now = r.deadline().unwrap();
            r.on_timeout(now, |s| again.push(s.number));
            assert!(now < sent + ms(100));
        }
        assert_eq!(again, [50, 51], "the verdict sends nothing twice");
    }

    #[test]
    fn a_timer_that_ran_late_loses_nothing_until_the_socket_was_read() {
        let ms = Duration::from_millis;
        let mut now = Instant::now();
        let mut r = Recovery::new(now);
        for pn in 0..20 {
            answered(&mut r, &mut now, pn, ms(1), ms(0));
        }
        let window = r.window();
        for pn in 20..24 {
            send(&mut r, now, pn);
        }
        // The program hung for a second, with the answers already in its socket.
        now += ms(1000);
        r.on_timeout(now, |_| panic!("lost"));
        assert!(r.deadline().unwrap() > now);
        r.on_ack(now, 24, &ack(23, 0b1111), |_, _| {}).unwrap();
        assert_eq!((r.lost, r.in_flight), (0, 0));
        assert!(r.window() >= window);
        assert!(r.rtt().unwrap() < ms(2), "{:?}", r.rtt());
        // Silence after all is still loss, however late the timer.
        send(&mut r, now, 24);
        for _ in 0..2 {
            now += ms(1000);
            r.on_timeout(now, |_| {});
        }
        assert_eq!(r.lost, 1);
    }

    fn ack(largest: u32, bits: u64) -> Ack {
        Ack {
            largest,
            short: false,
            delay_us: 0,
            words: [bits, 0, 0, 0],
            len: 1,
        }
    }
    fn send(r: &mut Recovery, now: Instant, pn: u64) {
        let mut s = Segments::default();
        s.push(Segment {
            channel: 0,
            unit: 0,
            number: pn as u32,
        });
        r.on_sent(now, pn, BASE_DATAGRAM, false, s);
    }

    /// Feed a trend with loads around 50 and the given chance of loss for each.
    fn trend(chance: impl Fn(f64) -> f64) -> Verdict {
        let mut rng = crate::sim::net::Rng(77);
        let mut trend = Trend::default();
        for _ in 0..600 {
            let load = 30.0 + 40.0 * rng.unit();
            trend.add(load, rng.unit() < chance(load));
        }
        trend.verdict(trend.loss())
    }
    #[test]
    fn loss_that_grows_with_load_is_told_from_loss_that_does_not() {
        for loss in [0.01, 0.05, 0.2, 0.3] {
            assert_eq!(trend(|_| loss), Verdict::Random, "{loss}");
        }
        for capacity in [35.0, 45.0, 55.0] {
            let overload = |load: f64| (1.0 - capacity / load).max(0.0);
            assert_eq!(trend(overload), Verdict::Congestion, "{capacity}");
            let both = |load: f64| 0.05 + 0.95 * overload(load);
            assert_eq!(trend(both), Verdict::Congestion, "{capacity} and random");
        }
        // Extreme overload is noisy. It may stay undecided but must not pass as random.
        assert_ne!(trend(|load| 1.0 - 20.0 / load), Verdict::Random);
        let mut steady = Trend::default();
        (0..600).for_each(|i| steady.add(50.0, i % 10 == 0));
        assert_eq!(steady.verdict(0.1), Verdict::Unknown);
    }

    #[test]
    fn a_late_acknowledgement_takes_a_loss_back() {
        let t = Instant::now();
        let ms = Duration::from_millis(1);
        let mut r = Recovery::new(t);
        (0..8).for_each(|pn| send(&mut r, t, pn));
        r.on_ack(t + 50 * ms, 8, &ack(7, 0b11), |_, _| {}).unwrap();
        assert_eq!(r.lost, 5);
        // They were only 20 ms late.
        let mut back = 0;
        r.on_ack(t + 70 * ms, 8, &ack(7, 0xff), |_, fate| {
            assert_eq!(fate, Fate::Acked);
            back += 1;
        })
        .unwrap();
        assert_eq!((r.lost, back, r.in_flight()), (0, 6, 0));
        assert!(r.reorder >= 20 * ms);
        // The same reordering is tolerated from now on.
        let t = t + 100 * ms;
        (8..16).for_each(|pn| send(&mut r, t, pn));
        r.on_ack(t + 50 * ms, 16, &ack(15, 0b11), |_, _| {})
            .unwrap();
        assert_eq!(r.lost, 0);
        r.on_timeout(t + 71 * ms, |_| panic!("too early"));
        r.on_timeout(t + 80 * ms, |_| {});
        assert_eq!(r.lost, 6);
    }

    #[test]
    fn detects_loss_by_reordering_and_halves_once() {
        let t = Instant::now();
        let mut r = Recovery::new(t);
        (0..8).for_each(|pn| send(&mut r, t, pn));
        let (mut a, mut l) = (vec![], vec![]);
        let later = t + Duration::from_millis(50);
        r.on_ack(later, 8, &ack(7, 0b11), |s, fate| match fate {
            Fate::Acked => a.push(s.number),
            Fate::Lost => l.push(s.number),
        })
        .unwrap();
        assert_eq!((a, l), (vec![6, 7], vec![0, 1, 2, 3, 4]));
        assert_eq!(r.window, INITIAL_WINDOW);
        assert_eq!(r.rtt(), Some(Duration::from_millis(50)));
        // Packet 5 is within the reordering threshold and waits for the timer.
        let at = r.deadline().unwrap();
        let mut l = vec![];
        r.on_timeout(at, |s| {
            l.push(s.number);
        });
        assert_eq!((l, r.in_flight()), (vec![5], 0));
        assert_eq!(r.window, INITIAL_WINDOW);
        assert!(r.deadline().is_none());
    }

    /// Timers on Windows usually have steps of 15.6 ms, so acknowledgements come late.
    #[test]
    fn a_late_acknowledgement_takes_a_timeout_back() {
        let t = Instant::now();
        let mut r = Recovery::new(t);
        let ms = Duration::from_millis;
        for pn in 0..20 {
            send(&mut r, t + ms(pn), pn);
            r.on_ack(t + ms(pn + 1), pn + 1, &ack(pn as u32, 1), |_, _| {})
                .unwrap();
        }
        let before = r.window;
        let sent = t + ms(100);
        (20..24).for_each(|pn| send(&mut r, sent, pn));
        let mut at = sent;
        while r.lost == 0 {
            at = r.deadline().unwrap();
            r.on_timeout(at, |_| {});
        }
        assert_eq!((r.lost, r.in_flight()), (4, 0));
        r.on_ack(
            at + Duration::from_micros(500),
            24,
            &ack(23, 0b1111),
            |_, _| {},
        )
        .unwrap();
        assert_eq!((r.lost, r.window), (0, before));
    }

    /// As when the peer has more to read than it keeps up with, and drops what we need to hear.
    #[test]
    fn lost_acknowledgements_do_not_count_as_lost_packets() {
        let ms = Duration::from_millis;
        let mut t = Instant::now();
        let mut r = Recovery::new(t);
        let mut lost = 0;
        for pn in 0..600 {
            send(&mut r, t, pn);
            // Everything arrives, but of 12 acknowledgements one gets through.
            let next = t + ms(10);
            while let Some(at) = r.deadline().filter(|at| *at < next) {
                r.on_timeout(at, |_| {});
                lost += usize::from(r.lost > 0);
            }
            t = next;
            if pn % 12 == 11 {
                r.on_ack(t, pn + 1, &ack(pn as u32, u64::MAX), |_, _| {})
                    .unwrap();
            }
        }
        assert!(lost > 0, "nothing was in doubt");
        assert_eq!((r.loss(), r.lost), (0.0, 0));
        // But one that is missing when a later one is acknowledged is lost.
        (600..620).for_each(|pn| send(&mut r, t, pn));
        t += ms(10);
        r.on_ack(t, 620, &ack(619, !(1 << 10)), |_, _| {}).unwrap();
        send(&mut r, t + ms(500), 620);
        r.on_ack(t + ms(510), 621, &ack(620, 1), |_, _| {}).unwrap();
        assert!(r.loss() > 0.0);
    }

    #[test]
    fn rejects_acks_for_unsent_packets() {
        let t = Instant::now();
        let mut r = Recovery::new(t);
        assert!(r.on_ack(t, 0, &ack(0, 1), |_, _| {}).is_err());
        send(&mut r, t, 0);
        r.skipped = Some(1);
        send(&mut r, t, 2);
        assert!(r.on_ack(t, 3, &ack(3, 1), |_, _| {}).is_err());
        assert!(r.on_ack(t, 3, &ack(2, 0b111), |_, _| {}).is_err());
        assert_eq!(r.in_flight(), 2 * MTU);
        assert!(r.on_ack(t, 3, &ack(2, 0b101), |_, _| {}).is_ok());
        assert_eq!(r.in_flight(), 0);
    }

    #[test]
    fn window_and_pacing_limit_a_bulk_sender() {
        let t = Instant::now();
        let mut r = Recovery::new(t);
        let mut pn = 0;
        while r.can_send(t) {
            send(&mut r, t, pn);
            pn += 1;
        }
        assert_eq!(pn, 10);
        let later = t + Duration::from_millis(100);
        r.on_ack(later, 10, &ack(9, 0x3ff), |_, _| {}).unwrap();
        assert_eq!(r.window(), 2 * INITIAL_WINDOW);
        while r.can_send(later) {
            send(&mut r, later, pn);
            pn += 1;
        }
        // Window allows 20 but pacing only releases one burst.
        assert_eq!(pn, 20);
        let next = r.pacing_deadline().unwrap();
        assert!(next > later && r.can_send(next));
    }

    /// Where packets take now 40 and now 200 ms, 120 ms are no sign of a queue. The window
    /// neither shrank nor grew, for minutes after the loss that had made it small.
    #[test]
    fn a_small_window_grows_on_a_path_with_jitter() {
        let mut now = Instant::now();
        let mut r = Recovery::new(now);
        (r.window, r.threshold) = (MIN_WINDOW, MIN_WINDOW);
        r.min_rtt = (Duration::from_millis(40), now);
        r.reorder = Duration::from_millis(200);
        r.reordered_at = now;
        for pn in 0..160 {
            send(&mut r, now, pn);
            if pn % 4 == 3 {
                now += Duration::from_millis(120);
                r.on_ack(now, pn + 1, &ack(pn as u32, 0b1111), |_, _| {})
                    .unwrap();
            }
        }
        assert!(r.window >= 2 * MIN_WINDOW, "{}", r.window);
    }

    #[test]
    fn growth_does_not_depend_on_how_many_packets_an_ack_covers() {
        for (size, window) in [(1200, 200_000), (1200, 800_000), (100, 70_000)] {
            let grown = |packets: u64| {
                let t = Instant::now();
                let mut r = Recovery::new(t);
                (r.window, r.threshold) = (window, 1);
                (0..8000 / packets).for_each(|_| r.grow(t, size * packets));
                (r.window - window) as f64
            };
            let ratio = grown(1) / grown(100);
            assert!((0.95..1.05).contains(&ratio), "{size}, {window}: {ratio}");
        }
    }

    #[test]
    fn a_silent_peer_is_asked_often_only_at_first() {
        let t = Instant::now();
        let mut r = Recovery::new(t);
        r.srtt = Some(Duration::from_millis(10));
        r.rttvar = Duration::ZERO;
        let (mut now, mut gaps) = (t, vec![]);
        for pn in 0..60 {
            send(&mut r, now, pn);
            let at = r.deadline().unwrap();
            gaps.push(at - now);
            now = at;
            r.on_timeout(now, |_| {});
        }
        let first = gaps.iter().take(15).max().unwrap();
        assert!(*first <= SOON_WAIT, "{gaps:?}");
        assert_eq!(gaps[59], MAX_PROBE_WAIT, "{gaps:?}");
        // Quick questions end after about a second.
        let quick: Duration = gaps
            .iter()
            .filter(|g| **g <= SOON_WAIT)
            .copied()
            .fold(Duration::ZERO, |sum, gap| sum + gap);
        assert!(quick < Duration::from_millis(1200), "{quick:?}");
    }

    #[test]
    fn repeated_timeouts_probe_with_backoff_and_collapse() {
        let t = Instant::now();
        let mut r = Recovery::new(t);
        send(&mut r, t, 0);
        let mut gap = Duration::ZERO;
        let mut now = t;
        for pn in 1..4 {
            let at = r.deadline().unwrap();
            assert!(at - now >= gap);
            gap = at - now;
            now = at;
            let mut offered = 0;
            r.on_timeout(now, |_| {
                offered += 1;
            });
            assert_eq!(offered, 1);
            assert!(r.can_probe());
            assert_eq!(r.in_flight(), 0);
            send(&mut r, now, pn);
        }
        assert_eq!(r.window(), MIN_WINDOW);
    }

    #[test]
    fn pacing_counts_large_datagrams_in_full() {
        for tight in [false, true] {
            for size in [BASE_DATAGRAM, 1452, 8952] {
                let start = Instant::now();
                let mut r = Recovery::new(start);
                r.srtt = Some(Duration::from_millis(100));
                (r.window, r.threshold) = (1_200_000, 1);
                r.tight = tight.then_some(start);
                let (allowed, mut sent, mut now) = (r.rate(), 0, start);
                while now - start < Duration::from_secs(1) {
                    // Enough in flight for pacing to apply, and never a full window.
                    r.in_flight = 600_000;
                    while r.can_send(now) {
                        r.on_sent(now, 0, size, false, Segments::default());
                        r.sent.clear();
                        r.in_flight = 600_000;
                        sent += size;
                    }
                    now += Duration::from_micros(100);
                }
                let ratio = sent as f64 / allowed;
                assert!((0.9..1.1).contains(&ratio), "{size}, {tight}: {ratio}");
            }
        }
    }
}
