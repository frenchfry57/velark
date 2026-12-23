//! A simulated bottleneck, then hand-written observations.
use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};
use velark::{metrics::Path, rate::*};

// A deterministic bottleneck link. Time is in microseconds, one step per
// millisecond. Packets wait in a sender queue for the congestion window, then
// in a drop-tail queue served at `capacity`. The window is a crude stand-in for
// QUIC: slow start, additive increase and a 0.7 cut once per round trip.
const PACKET: u64 = 1200;
const INTERVAL_US: u64 = 200_000;
const EXPIRY_US: u64 = 100_000;

struct Link {
    capacity: u64,
    rtt_us: u64,
    buffer: u64,
    loss_permille: u64,
    /// None runs the window model. Some holds the window, to isolate the controller.
    window: Option<u64>,
    /// Most the application ever produces, in bytes per second.
    demand: u64,
}
impl Link {
    fn new(capacity: u64) -> Self {
        Self {
            capacity,
            rtt_us: 40_000,
            buffer: capacity / 4,
            loss_permille: 0,
            window: None,
            demand: u64::MAX,
        }
    }
}

#[derive(Clone, Copy)]
struct Row {
    target: u64,
    reason: Reason,
    /// Mean wait in the bottleneck queue of packets admitted this interval.
    queue_us: u64,
    delivered: u64,
    window_rate: u64,
}

struct Sim {
    link: Link,
    controller: Controller,
    start: Instant,
    now_us: u64,
    credit: u64,
    queue: VecDeque<u64>,
    free_at: u64,
    /// Arrival time of an acknowledgment or loss notice, to (send time, lost).
    events: BTreeMap<(u64, u64), (u64, bool)>,
    next_id: u64,
    inflight: u64,
    cwnd: u64,
    threshold: u64,
    recovery: u64,
    srtt: u64,
    path: Path,
    signals: Signals,
    waits: (u64, u64),
    delivered: u64,
    random: u64,
}
impl Sim {
    fn new(link: Link, config: Config) -> Self {
        Self {
            controller: Controller::new(config).unwrap(),
            start: Instant::now(),
            now_us: 0,
            credit: 0,
            queue: VecDeque::new(),
            free_at: 0,
            events: BTreeMap::new(),
            next_id: 0,
            inflight: 0,
            cwnd: link.window.unwrap_or(10 * PACKET),
            threshold: u64::MAX,
            recovery: 0,
            srtt: link.rtt_us,
            path: Path::default(),
            signals: Signals {
                sent_bytes: Some(0),
                ..Signals::default()
            },
            waits: (0, 0),
            delivered: 0,
            random: 0x9e37_79b9_7f4a_7c15,
            link,
        }
    }
    fn random(&mut self) -> u64 {
        self.random ^= self.random << 13;
        self.random ^= self.random >> 7;
        self.random ^= self.random << 17;
        self.random
    }
    fn step(&mut self) {
        let now = self.now_us;
        while let Some(entry) = self.events.first_entry() {
            if entry.key().0 > now {
                break;
            }
            let ((at, _), (sent_at, lost)) = entry.remove_entry();
            self.inflight -= PACKET;
            if lost {
                self.path.lost_packets += 1;
                if self.link.window.is_none() && sent_at >= self.recovery {
                    self.recovery = now;
                    self.cwnd = (self.cwnd * 7 / 10).max(2 * PACKET);
                    self.threshold = self.cwnd;
                }
            } else {
                self.srtt = (self.srtt * 7 + (at - sent_at)) / 8;
                // Grow only while the window is actually in use.
                if self.link.window.is_none() && self.inflight + 2 * PACKET >= self.cwnd {
                    self.cwnd += if self.cwnd < self.threshold {
                        PACKET
                    } else {
                        PACKET * PACKET / self.cwnd
                    };
                }
            }
        }
        let rate = self.controller.decision().target.min(self.link.demand);
        self.credit += rate / 1000;
        while self.credit >= PACKET {
            self.credit -= PACKET;
            self.queue.push_back(now);
        }
        while self.queue.front().is_some_and(|&at| at + EXPIRY_US <= now) {
            self.queue.pop_front();
            self.signals.expired += 1;
        }
        while !self.queue.is_empty() && self.inflight + PACKET <= self.cwnd {
            self.queue.pop_front();
            self.transmit();
        }
        self.now_us += 1000;
        if self.now_us.is_multiple_of(INTERVAL_US) {
            self.path.rtt = Duration::from_micros(self.srtt);
            self.path.congestion_window = self.cwnd;
            let at = self.start + Duration::from_micros(self.now_us);
            self.controller.observe(self.path, self.signals, at);
            self.signals = Signals {
                sent_bytes: Some(0),
                ..Signals::default()
            };
        }
    }
    fn transmit(&mut self) {
        let now = self.now_us;
        self.inflight += PACKET;
        self.path.sent_packets += 1;
        self.path.udp_sent_bytes += PACKET;
        *self.signals.sent_bytes.as_mut().unwrap() += PACKET;
        let backlog = self.free_at.saturating_sub(now);
        let full = backlog * self.link.capacity / 1_000_000 + PACKET > self.link.buffer;
        let random = self.random() % 1000 < self.link.loss_permille;
        let lost = full || random;
        let arrival = if lost {
            now + backlog + self.link.rtt_us
        } else {
            self.free_at = self.free_at.max(now) + PACKET * 1_000_000 / self.link.capacity;
            self.waits = (self.waits.0 + backlog, self.waits.1 + 1);
            self.delivered += PACKET;
            self.free_at + self.link.rtt_us
        };
        self.next_id += 1;
        self.events.insert((arrival, self.next_id), (now, lost));
    }
    /// Runs for whole seconds and returns one row per observation.
    fn run(&mut self, seconds: u64) -> Vec<Row> {
        let mut rows = Vec::new();
        for _ in 0..seconds * 1_000_000 / INTERVAL_US {
            for _ in 0..INTERVAL_US / 1000 {
                self.step();
            }
            let decision = self.controller.decision();
            rows.push(Row {
                target: decision.target,
                reason: decision.reason,
                queue_us: self.waits.0.checked_div(self.waits.1).unwrap_or(0),
                delivered: std::mem::take(&mut self.delivered),
                window_rate: self.cwnd * 1_000_000 / self.srtt,
            });
            self.waits = (0, 0);
        }
        rows
    }
}

const CAPACITY: u64 = 1_000_000;

fn config(start: u64) -> Config {
    Config {
        start,
        ..Config::new(20_000, 4_000_000)
    }
}
fn mean(rows: &[Row], field: impl Fn(&Row) -> u64) -> u64 {
    rows.iter().map(field).sum::<u64>() / rows.len() as u64
}
/// Delivered bytes per second.
fn goodput(rows: &[Row]) -> u64 {
    mean(rows, |r| r.delivered) * (1_000_000 / INTERVAL_US)
}
fn backed_off(row: &Row) -> bool {
    matches!(row.reason, Reason::Loss | Reason::Delay | Reason::Local)
}

#[test]
fn converges_near_capacity_without_a_standing_queue() {
    let mut sim = Sim::new(Link::new(CAPACITY), config(100_000));
    let warm = sim.run(45);
    let lost = sim.path.lost_packets;
    let rows = sim.run(120);
    for row in warm.iter().chain(&rows) {
        assert!(row.target <= row.window_rate, "above cwnd/rtt");
    }
    assert!(goodput(&rows) >= CAPACITY * 90 / 100, "{}", goodput(&rows));
    assert!(rows.iter().all(|r| r.target <= CAPACITY * 115 / 100));
    // The buffer holds 250 ms. The controller keeps it close to empty.
    assert!(mean(&rows, |r| r.queue_us) < 10_000);
    assert!(rows.iter().all(|r| r.queue_us < 60_000));
    assert_eq!(sim.path.lost_packets, lost);
}

#[test]
fn backs_off_after_a_capacity_drop_and_recovers() {
    let mut sim = Sim::new(Link::new(CAPACITY), config(250_000));
    assert!(sim.run(45).last().unwrap().target > CAPACITY * 80 / 100);
    sim.link.capacity = CAPACITY / 4;
    let rows = sim.run(20);
    let reached = rows.iter().position(|r| r.target <= CAPACITY / 4).unwrap();
    assert!(reached < 25, "took {reached} intervals");
    assert!(rows[..=reached].iter().any(backed_off));
    assert!(
        rows[reached..]
            .iter()
            .all(|r| r.target <= CAPACITY * 28 / 100)
    );
    let drained = rows[reached..].iter().position(|r| r.queue_us < 25_000);
    let drained = reached + drained.unwrap();
    assert!(drained < 75, "queue took {drained} intervals");

    sim.link.capacity = CAPACITY;
    let rows = sim.run(40);
    let back = rows.iter().position(|r| r.target >= CAPACITY * 80 / 100);
    let back = back.unwrap();
    assert!(back < 100, "took {back} intervals");
    assert!(goodput(&rows[150..]) >= CAPACITY * 85 / 100);
}

#[test]
fn random_loss_below_the_threshold_does_not_cause_a_retreat() {
    for permille in [10, 20, 30] {
        let mut link = Link::new(CAPACITY);
        link.loss_permille = permille;
        // Hold the window open, so only the controller reacts to loss.
        link.window = Some(160_000);
        let mut sim = Sim::new(link, config(250_000));
        sim.run(45);
        let rows = sim.run(120);
        assert!(rows.iter().all(|r| r.reason != Reason::Loss), "{permille}");
        assert!(goodput(&rows) >= CAPACITY * 85 / 100, "{}", goodput(&rows));
    }
}

#[test]
fn follows_the_window_when_loss_shrinks_it() {
    let mut link = Link::new(CAPACITY);
    link.loss_permille = 20;
    let rows = Sim::new(link, config(250_000)).run(120);
    assert!(rows.iter().all(|r| r.target <= r.window_rate.max(20_000)));
    assert!(rows.iter().any(|r| r.reason == Reason::CwndLimited));
    assert!(rows.iter().all(|r| r.reason != Reason::Loss));
}

#[test]
fn does_not_raise_an_unused_target() {
    let mut link = Link::new(CAPACITY);
    link.demand = 100_000;
    let mut sim = Sim::new(link, config(250_000));
    let rows = sim.run(30);
    assert!(rows.iter().all(|r| r.target <= 250_000));
    assert_eq!(rows.last().unwrap().reason, Reason::AppLimited);
    sim.link.demand = u64::MAX;
    assert!(sim.run(10).last().unwrap().target > 300_000);
}

#[test]
fn forgets_the_old_base_rtt_after_a_route_change() {
    let mut link = Link::new(CAPACITY);
    link.window = Some(400_000);
    let mut sim = Sim::new(link, config(250_000));
    sim.run(45);
    sim.link.rtt_us = 140_000;
    let rows = sim.run(20);
    // The longer path looks like a queue until it fails to respond to two cuts.
    let early = rows[..25].iter().filter(|r| r.reason == Reason::Delay);
    assert_eq!(early.count(), 2);
    assert!(rows.iter().all(|r| r.target > CAPACITY * 60 / 100));
    assert!(rows.last().unwrap().target > CAPACITY * 80 / 100);
}

/// Prints the figures quoted in docs/rate.md.
#[test]
#[ignore = "a report, not a check"]
fn report() {
    let span = |index: Option<usize>| index.map(|i| (i + 1) as u64 * INTERVAL_US / 1000);
    let queue = |rows: &[Row]| {
        let worst = rows.iter().map(|r| r.queue_us).max().unwrap();
        (mean(rows, |r| r.queue_us) / 1000, worst / 1000)
    };

    let mut sim = Sim::new(Link::new(CAPACITY), config(100_000));
    let warm = sim.run(45);
    let reached = warm.iter().position(|r| r.target >= CAPACITY * 80 / 100);
    println!("start: 80% of capacity after {:?} ms", span(reached));
    let lost = sim.path.lost_packets;
    let rows = sim.run(120);
    println!(
        "steady: goodput {} B/s, queue mean/max {:?} ms, lost {}",
        goodput(&rows),
        queue(&rows),
        sim.path.lost_packets - lost
    );
    sim.link.capacity = CAPACITY / 4;
    let rows = sim.run(20);
    let reached = rows.iter().position(|r| r.target <= CAPACITY / 4).unwrap();
    let drained = rows[reached..].iter().position(|r| r.queue_us < 25_000);
    println!(
        "drop: target under capacity after {:?} ms, queue under 25 ms after {:?} ms",
        span(Some(reached)),
        span(drained.map(|i| reached + i))
    );
    sim.link.capacity = CAPACITY;
    let rows = sim.run(40);
    let back = rows.iter().position(|r| r.target >= CAPACITY * 80 / 100);
    println!("recovery: 80% of capacity after {:?} ms", span(back));

    for permille in [10, 20, 30, 50, 80] {
        let mut link = Link::new(CAPACITY);
        link.loss_permille = permille;
        link.window = Some(160_000);
        let mut sim = Sim::new(link, config(250_000));
        sim.run(45);
        let rows = sim.run(120);
        let cuts = rows.iter().filter(|r| r.reason == Reason::Loss).count();
        println!(
            "loss {permille} permille: goodput {} B/s, {cuts} loss back-offs",
            goodput(&rows)
        );
    }

    let mut link = Link::new(CAPACITY);
    link.loss_permille = 20;
    let mut sim = Sim::new(link, config(250_000));
    sim.run(45);
    println!(
        "loss 20 permille, window model: goodput {} B/s",
        goodput(&sim.run(120))
    );

    let mut link = Link::new(CAPACITY);
    link.buffer = CAPACITY / 50;
    link.window = Some(160_000);
    let mut sim = Sim::new(link, config(250_000));
    sim.run(45);
    let (sent, lost) = (sim.path.sent_packets, sim.path.lost_packets);
    let rows = sim.run(120);
    let share = (sim.path.lost_packets - lost) * 1000 / (sim.path.sent_packets - sent);
    println!(
        "20 ms buffer, window held: goodput {} B/s, lost {share} permille",
        goodput(&rows)
    );

    let mut link = Link::new(CAPACITY);
    link.window = Some(400_000);
    let mut sim = Sim::new(link, config(250_000));
    sim.run(45);
    sim.link.rtt_us = 140_000;
    let rows = sim.run(20);
    let low = rows[..25].iter().map(|r| r.target).min().unwrap();
    let back = rows
        .iter()
        .skip(10)
        .position(|r| r.target >= CAPACITY * 90 / 100);
    println!(
        "route +100 ms: lowest target {low} B/s, back over 90% after {:?} ms",
        span(back.map(|i| i + 10))
    );
}

/// Feeds hand-written snapshots 200 ms apart.
struct Feed {
    controller: Controller,
    path: Path,
    now: Instant,
}
impl Feed {
    fn new(config: Config) -> Self {
        let mut feed = Self {
            controller: Controller::new(config).unwrap(),
            path: Path {
                rtt: Duration::from_millis(40),
                congestion_window: 1 << 30,
                ..Path::default()
            },
            now: Instant::now(),
        };
        assert_eq!(feed.observe(Signals::default()).reason, Reason::Starting);
        feed
    }
    fn observe(&mut self, signals: Signals) -> Decision {
        self.controller.observe(self.path, signals, self.now)
    }
    fn after(&mut self, millis: u64, signals: Signals) -> Decision {
        self.now += Duration::from_millis(millis);
        self.observe(signals)
    }
    /// One interval in which the application used its whole target.
    fn step(&mut self, sent: u64, lost: u64) -> Decision {
        self.path.sent_packets += sent;
        self.path.lost_packets += lost;
        let used = self.controller.decision().target / 5;
        self.after(200, sent_bytes(used))
    }
}
fn sent_bytes(n: u64) -> Signals {
    Signals {
        sent_bytes: Some(n),
        ..Signals::default()
    }
}

#[test]
fn rejects_unusable_limits() {
    let good = Config::new(1000, 2000);
    assert!(Controller::new(good).is_some());
    assert!(Controller::new(Config::new(1000, 1000)).is_some());
    let broken: [fn(&mut Config); 13] = [
        |c| c.floor = 0,
        |c| c.ceiling = 999,
        |c| c.start = 999,
        |c| c.start = 2001,
        |c| c.delay = Duration::ZERO,
        |c| c.rtt_window = Duration::ZERO,
        |c| c.increase_percent = 0,
        |c| c.increase_percent = 101,
        |c| c.backoff_percent = 0,
        |c| c.backoff_percent = 100,
        |c| c.loss_percent = 0,
        |c| c.loss_percent = 101,
        |c| c.min_packets = 0,
    ];
    for (i, spoil) in broken.iter().enumerate() {
        let mut bad = good;
        spoil(&mut bad);
        assert!(Controller::new(bad).is_none(), "case {i}");
    }
}

#[test]
fn a_single_loss_in_a_small_sample_is_ignored() {
    let mut feed = Feed::new(config(100_000));
    // Five packets an interval, one lost: 20% of too few to judge.
    for _ in 0..9 {
        assert_eq!(feed.step(5, 1).reason, Reason::Increase);
    }
    // The tenth completes a sample of 50 with a single bad one behind it.
    assert_eq!(feed.step(5, 1).reason, Reason::Hold);
}

#[test]
fn backs_off_on_the_second_lossy_sample() {
    let mut feed = Feed::new(config(100_000));
    assert_eq!(feed.step(100, 10).reason, Reason::Hold);
    let d = feed.step(100, 10);
    assert_eq!((d.reason, d.target), (Reason::Loss, 85_000));
    // Just under the threshold never backs off. It pauses the increase.
    let mut feed = Feed::new(config(100_000));
    for _ in 0..20 {
        let d = feed.step(100, 9);
        assert_eq!((d.reason, d.target), (Reason::Hold, 100_000));
    }
    // One bad sample between good ones is not sustained.
    for lost in [50, 0, 50, 0] {
        assert_ne!(feed.step(100, lost).reason, Reason::Loss);
    }
}

#[test]
fn holds_after_a_back_off_then_climbs_gradually() {
    let mut feed = Feed::new(config(100_000));
    feed.step(100, 50);
    assert_eq!(feed.step(100, 50).target, 85_000);
    for _ in 0..4 {
        assert_eq!(feed.step(100, 0).reason, Reason::Hold);
    }
    let mut last = 85_000;
    for _ in 0..10 {
        let d = feed.step(100, 0);
        assert_eq!(d.reason, Reason::Increase);
        // 8% a second, five observations a second.
        assert_eq!(d.target, last + last * 8 * 200 / 100_000);
        last = d.target;
    }
}

#[test]
fn one_delay_spike_is_not_congestion() {
    let mut feed = Feed::new(config(100_000));
    let base = feed.path.rtt;
    for _ in 0..5 {
        feed.path.rtt = base + Duration::from_millis(100);
        assert_eq!(feed.step(100, 0).reason, Reason::Hold);
        feed.path.rtt = base;
        assert_ne!(feed.step(100, 0).reason, Reason::Delay);
    }
    feed.path.rtt = base + Duration::from_millis(100);
    feed.step(100, 0);
    let before = feed.controller.decision().target;
    let d = feed.step(100, 0);
    assert_eq!((d.reason, d.target), (Reason::Delay, before * 85 / 100));
}

#[test]
fn a_persistently_full_local_queue_backs_off() {
    let expired = Signals {
        expired: 1,
        ..sent_bytes(20_000)
    };
    let rejected = Signals {
        rejected: 1,
        ..sent_bytes(20_000)
    };
    for signals in [expired, rejected] {
        let mut feed = Feed::new(config(100_000));
        assert_eq!(feed.after(200, signals).reason, Reason::Hold);
        let d = feed.after(200, signals);
        assert_eq!((d.reason, d.target), (Reason::Local, 85_000));
    }
}

#[test]
fn calls_close_together_are_judged_as_one() {
    let mut feed = Feed::new(config(100_000));
    let expired = Signals {
        expired: 1,
        ..sent_bytes(5_000)
    };
    // Four calls in 100 ms make one interval, not four congested ones.
    for _ in 0..3 {
        assert_eq!(feed.after(25, expired).reason, Reason::Starting);
    }
    assert_eq!(feed.after(25, expired).reason, Reason::Hold);
    assert_eq!(feed.after(200, expired).reason, Reason::Local);
    // Bytes add up too: 4 x 2500 in 100 ms is the whole target.
    let mut feed = Feed::new(config(100_000));
    for _ in 0..3 {
        feed.after(25, sent_bytes(2_500));
    }
    assert_eq!(feed.after(25, sent_bytes(2_500)).reason, Reason::Increase);
}

#[test]
fn falls_back_to_udp_bytes_for_usage() {
    for (bytes, reason) in [(20_000, Reason::Increase), (2_000, Reason::AppLimited)] {
        let mut feed = Feed::new(config(100_000));
        feed.path.sent_packets = 20;
        feed.path.udp_sent_bytes = bytes;
        assert_eq!(feed.after(200, Signals::default()).reason, reason);
    }
}

#[test]
fn no_traffic_changes_nothing() {
    let mut feed = Feed::new(config(100_000));
    feed.path.rtt = Duration::from_secs(9);
    for _ in 0..100 {
        let d = feed.after(200, Signals::default());
        assert_eq!((d.reason, d.target), (Reason::Idle, 100_000));
    }
}

#[test]
fn counter_resets_and_old_clocks_are_harmless() {
    let mut feed = Feed::new(config(100_000));
    feed.step(1000, 0);
    let before = feed.controller.decision();
    // A clock that runs backwards is ignored entirely.
    let earlier = feed.now - Duration::from_millis(1);
    feed.path.congestion_window = 0;
    let stale = feed
        .controller
        .observe(feed.path, Signals::default(), earlier);
    assert_eq!(stale, before);
    feed.path.congestion_window = 1 << 30;
    // So is the same instant again.
    assert_eq!(feed.observe(Signals::default()), before);
    let resets: [fn(&mut Path); 3] = [
        |p| p.sent_packets = 0,
        |p| p.lost_packets = 0,
        |p| p.udp_sent_bytes = 0,
    ];
    for reset in resets {
        feed.path.sent_packets += 100;
        feed.path.lost_packets += 100;
        feed.path.udp_sent_bytes += 100;
        feed.after(200, Signals::default());
        let before = feed.controller.decision().target;
        reset(&mut feed.path);
        let d = feed.after(200, Signals::default());
        assert_eq!((d.reason, d.target), (Reason::Reset, before));
    }
}

#[test]
fn a_long_silence_breaks_a_run_of_congestion() {
    let mut feed = Feed::new(config(100_000));
    feed.step(100, 50);
    feed.path.sent_packets += 100;
    feed.path.lost_packets += 50;
    // The second bad sample arrives six seconds later, so it is the first again.
    assert_eq!(feed.after(6000, sent_bytes(600_000)).reason, Reason::Hold);
    assert_eq!(feed.step(100, 50).reason, Reason::Loss);
}

#[test]
fn never_exceeds_the_window_rate_or_leaves_its_limits() {
    let mut feed = Feed::new(config(1_000_000));
    // 8000 bytes per 40 ms is 200000 bytes a second.
    feed.path.congestion_window = 8000;
    let d = feed.step(100, 0);
    assert_eq!((d.reason, d.target), (Reason::CwndLimited, 200_000));
    feed.path.congestion_window = 0;
    assert_eq!(feed.step(100, 0).target, 20_000);
    // Without an RTT there is no window rate to apply.
    feed.path.rtt = Duration::ZERO;
    assert!(feed.step(100, 0).target > 20_000);

    let mut feed = Feed::new(config(3_999_999));
    let d = feed.step(100, 0);
    assert_eq!((d.reason, d.target), (Reason::Ceiling, 4_000_000));
}

#[test]
fn arbitrary_input_keeps_the_target_in_bounds() {
    let mut state = 0x2545_f491_4f6c_dd1d_u64;
    let mut random = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    // Mostly plausible steps, so that judging is reached, not only resets.
    let mut pick = move |last: u64| match random() % 16 {
        0 => 0,
        1 => u64::MAX,
        2 => u64::MAX - random() % 100,
        3 => random(),
        _ => last.saturating_add(random() % 2000),
    };
    for (floor, ceiling) in [(1, 1), (1, u64::MAX), (u64::MAX, u64::MAX), (1000, 50_000)] {
        for start in [floor, ceiling] {
            let limits = Config {
                start,
                ..Config::new(floor, ceiling)
            };
            let mut controller = Controller::new(limits).unwrap();
            let base = Instant::now() + Duration::from_secs(3600);
            let (mut path, mut millis, mut newest) = (Path::default(), 0u64, base);
            for _ in 0..5000 {
                path.rtt = match pick(40) {
                    u64::MAX => Duration::MAX,
                    n => Duration::from_micros(n),
                };
                path.congestion_window = pick(path.congestion_window);
                path.sent_packets = pick(path.sent_packets);
                path.lost_packets = pick(path.lost_packets);
                path.udp_sent_bytes = pick(path.udp_sent_bytes);
                let signals = Signals {
                    sent_bytes: pick(0).is_multiple_of(2).then(|| pick(0)),
                    expired: pick(0),
                    rejected: pick(0),
                };
                // Time jumps forwards, stands still and runs backwards.
                millis = match pick(0) % 8 {
                    0 => millis,
                    1 => millis.saturating_sub(500),
                    2 => millis + 3_600_000,
                    _ => millis + 200,
                };
                let now = base + Duration::from_millis(millis);
                let target = controller.observe(path, signals, now).target;
                assert!((floor..=ceiling).contains(&target), "{target}");
                if now >= newest && !path.rtt.is_zero() {
                    let window = u128::from(path.congestion_window) * 1_000_000_000;
                    let rate = window / path.rtt.as_nanos();
                    assert!(u128::from(target) <= rate.max(floor.into()));
                }
                newest = newest.max(now);
            }
        }
    }
}

#[test]
fn a_queue_that_ignores_the_rate_becomes_the_new_base() {
    let mut feed = Feed::new(config(100_000));
    feed.path.rtt += Duration::from_millis(100);
    let reasons: Vec<_> = (0..40).map(|_| feed.step(100, 0).reason).collect();
    let cuts = reasons.iter().filter(|&&r| r == Reason::Delay).count();
    assert_eq!(cuts, 2);
    assert_eq!(reasons.last(), Some(&Reason::Increase));
}

#[test]
fn a_growing_queue_keeps_being_cut() {
    let mut feed = Feed::new(config(1_000_000));
    let mut cuts = 0;
    for _ in 0..30 {
        feed.path.rtt += Duration::from_millis(20);
        cuts += usize::from(feed.step(100, 0).reason == Reason::Delay);
    }
    assert!(cuts >= 5, "{cuts}");
}

#[test]
fn a_draining_queue_is_not_cut_again() {
    let mut feed = Feed::new(config(100_000));
    let base = feed.path.rtt;
    for extra in [400, 370, 340, 310, 280, 250, 220, 190] {
        feed.path.rtt = base + Duration::from_millis(extra);
        assert_eq!(feed.step(100, 0).reason, Reason::Hold);
    }
    // Once it stops shrinking it counts again.
    feed.step(100, 0);
    assert_eq!(feed.step(100, 0).reason, Reason::Delay);
}

#[test]
fn a_cut_is_given_time_before_the_next_one() {
    // Settling takes 400 ms, or two round trips when that is longer.
    for (rtt, steps) in [(40, [2, 5]), (500, [2, 8])] {
        let mut feed = Feed::new(config(100_000));
        feed.path.rtt = Duration::from_millis(rtt);
        let cuts: Vec<_> = (1..=8)
            .filter(|_| feed.step(100, 50).reason == Reason::Loss)
            .collect();
        assert_eq!(cuts[..2], steps, "rtt {rtt}");
    }
}

#[test]
fn an_old_minimum_rtt_expires() {
    let mut feed = Feed::new(config(100_000));
    // Too small to cut for, large enough to stop the climb.
    feed.path.rtt += Duration::from_millis(20);
    for _ in 0..45 {
        assert_eq!(feed.step(100, 0).reason, Reason::Hold);
    }
    let reasons: Vec<_> = (0..60).map(|_| feed.step(100, 0).reason).collect();
    assert_eq!(reasons.last(), Some(&Reason::Increase));
}
