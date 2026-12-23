mod common;

use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    time::{Duration, Instant},
};
use velark::clock::{
    Clock, Config, Estimate, MAX_OUTSTANDING, MAX_TIMESTAMP, PAYLOAD, Payload, Prober, Refused,
};

fn us(n: u64) -> Duration {
    Duration::from_micros(n)
}

/// A reply built by hand from the layout in docs/clock.md.
fn wire_reply(id: u32, received: u64, sent: u64) -> [u8; PAYLOAD] {
    let mut out = [0; PAYLOAD];
    out[0] = 1;
    out[1] = 2;
    out[2..6].copy_from_slice(&id.to_be_bytes());
    out[6..14].copy_from_slice(&received.to_be_bytes());
    out[14..].copy_from_slice(&sent.to_be_bytes());
    out
}

fn id_of(probe: &[u8]) -> u32 {
    match Payload::parse(probe) {
        Some(Payload::Probe { id }) => id,
        other => panic!("not a probe: {other:?}"),
    }
}

fn exact() -> Config {
    Config {
        drift_ppm: 0,
        ..Config::default()
    }
}

fn prober(start: Instant, config: Config) -> Prober {
    Prober::new(Clock::new(start), config).unwrap()
}

/// One exchange against a peer whose clock reads local time plus `offset`.
/// All times are microseconds.
fn exchange(
    p: &mut Prober,
    start: Instant,
    at: u64,
    out: u64,
    turn: u64,
    back: u64,
    offset: i64,
) -> Result<Estimate, Refused> {
    let id = id_of(&p.probe(start + us(at)).unwrap());
    let received = (at + out).checked_add_signed(offset).unwrap();
    let reply = wire_reply(id, received, received + turn);
    p.accept(&reply, start + us(at + out + turn + back))
}

fn covers(e: Estimate, truth: i64) -> bool {
    u128::from(e.offset.abs_diff(truth)) <= e.uncertainty.as_micros()
}

#[test]
fn payload_bytes() {
    let start = Instant::now();
    let mut p = prober(start, Config::default());
    let probe = p.probe(start).unwrap();
    let mut expected = [0; PAYLOAD];
    expected[..2].copy_from_slice(&[1, 1]);
    assert_eq!(probe, expected);

    let peer = Clock::new(start);
    let (received, sent) = (0x0102_0304_0506_0708, 0x0102_0304_0506_0709);
    let mut probe = expected;
    probe[2..6].copy_from_slice(&[0xa1, 0xb2, 0xc3, 0xd4]);
    let reply = peer
        .reply(&probe, start + us(received), start + us(sent))
        .unwrap();
    assert_eq!(
        reply,
        [
            1, 2, 0xa1, 0xb2, 0xc3, 0xd4, 1, 2, 3, 4, 5, 6, 7, 8, 1, 2, 3, 4, 5, 6, 7, 9
        ]
    );
    assert_eq!(
        Payload::parse(&reply),
        Some(Payload::Reply {
            id: 0xa1b2_c3d4,
            received,
            sent
        })
    );
}

#[test]
fn strict_parsing() {
    let reply = wire_reply(7, MAX_TIMESTAMP, MAX_TIMESTAMP);
    assert!(Payload::parse(&reply).is_some());
    assert_eq!(Payload::parse(&reply[..PAYLOAD - 1]), None);
    assert_eq!(Payload::parse(&[&reply[..], &[0]].concat()), None);
    assert_eq!(Payload::parse(&[]), None);
    for (index, value) in [(0, 0), (0, 2), (1, 0), (1, 3)] {
        let mut bad = reply;
        bad[index] = value;
        assert_eq!(Payload::parse(&bad), None, "byte {index} = {value}");
    }
    assert_eq!(Payload::parse(&wire_reply(7, MAX_TIMESTAMP + 1, 0)), None);
    assert_eq!(Payload::parse(&wire_reply(7, 0, MAX_TIMESTAMP + 1)), None);
    assert_eq!(Payload::parse(&wire_reply(7, 0, u64::MAX)), None);

    let mut probe = [0; PAYLOAD];
    probe[..2].copy_from_slice(&[1, 1]);
    assert_eq!(Payload::parse(&probe), Some(Payload::Probe { id: 0 }));
    for index in 6..PAYLOAD {
        let mut bad = probe;
        bad[index] = 1;
        assert_eq!(Payload::parse(&bad), None, "padding byte {index}");
    }
}

#[test]
fn responder_limits() {
    let start = Instant::now() + Duration::from_secs(1);
    let clock = Clock::new(start);
    assert_eq!(clock.stamp(start - us(1)), None);
    assert_eq!(clock.stamp(start), Some(0));
    assert_eq!(clock.stamp(start + us(MAX_TIMESTAMP)), Some(MAX_TIMESTAMP));
    assert_eq!(clock.stamp(start + us(MAX_TIMESTAMP + 1)), None);

    let mut p = prober(start, Config::default());
    let probe = p.probe(start).unwrap();
    assert!(clock.reply(&probe, start, start).is_some());
    assert_eq!(clock.reply(&probe, start + us(1), start), None);
    assert_eq!(clock.reply(&probe, start - us(1), start), None);
    assert_eq!(clock.reply(&wire_reply(0, 0, 0), start, start), None);
    assert_eq!(clock.reply(&probe[1..], start, start), None);
    assert!(p.probe(start - us(1)).is_none());
}

#[test]
fn config_limits() {
    let start = Instant::now();
    let ok = |config| Prober::new(Clock::new(start), config).is_some();
    let base = Config::default();
    assert!(ok(base));
    for window in [1, 64] {
        assert!(ok(Config { window, ..base }));
    }
    for window in [0, 65] {
        assert!(!ok(Config { window, ..base }));
    }
    assert!(ok(Config {
        drift_ppm: 10_000,
        ..base
    }));
    assert!(!ok(Config {
        drift_ppm: 10_001,
        ..base
    }));
    let zero = Duration::from_nanos(999);
    assert!(!ok(Config {
        timeout: zero,
        ..base
    }));
    assert!(!ok(Config {
        max_age: zero,
        ..base
    }));
}

#[test]
fn one_exchange_bound() {
    let start = Instant::now();
    // Every split of a 10 ms path, including all delay in one direction.
    for out in [0, 1, 2_500, 5_000, 9_999, 10_000] {
        for offset in [-900_000, -1, 0, 1, 7_000_000_000] {
            let mut p = prober(start, exact());
            let e = exchange(&mut p, start, 1_000_000, out, 300, 10_000 - out, offset).unwrap();
            assert_eq!(e.delay, us(10_000));
            assert_eq!(e.uncertainty, us(5_001));
            assert!(covers(e, offset), "{out} {offset} {e:?}");
            // The midpoint is wrong by exactly half the asymmetry.
            assert_eq!(e.offset - offset, out as i64 - 5_000);
        }
    }
}

#[test]
fn odd_intervals_round_the_bound_up() {
    let start = Instant::now();
    let mut p = prober(start, exact());
    let id = id_of(&p.probe(start).unwrap());
    // All delay is on the way back, the truth sits at the upper edge.
    let e = p.accept(&wire_reply(id, 0, 0), start + us(1_001)).unwrap();
    assert_eq!((e.offset, e.uncertainty), (-501, us(502)));
    assert!(covers(e, 1) && covers(e, -1_002));
}

#[test]
fn unsolicited_duplicate_and_stale() {
    let start = Instant::now();
    let mut p = prober(start, Config::default());
    assert_eq!(
        p.accept(&wire_reply(0, 0, 0), start),
        Err(Refused::Unsolicited)
    );
    assert_eq!(p.accept(&[0; PAYLOAD], start), Err(Refused::Malformed));

    let first = p.probe(start).unwrap();
    assert_eq!(p.accept(&first, start), Err(Refused::Malformed));
    let second = p.probe(start).unwrap();
    assert_eq!(
        p.accept(&wire_reply(2, 0, 0), start),
        Err(Refused::Unsolicited)
    );
    // Replies match their own probe in either order.
    let second = wire_reply(id_of(&second), 500, 500);
    let e = p.accept(&second, start + us(1_000)).unwrap();
    assert_eq!(e.delay, us(1_000));
    assert_eq!(
        p.accept(&second, start + us(1_001)),
        Err(Refused::Unsolicited)
    );
    let first = wire_reply(id_of(&first), 500, 500);
    assert!(p.accept(&first, start + us(1_002)).is_ok());

    // The timeout is inclusive.
    let timeout = Config::default().timeout.as_micros() as u64;
    let id = id_of(&p.probe(start + us(5_000)).unwrap());
    let late = id_of(&p.probe(start + us(5_000)).unwrap());
    let reply = wire_reply(id, 6_000, 6_000);
    assert!(p.accept(&reply, start + us(5_000 + timeout)).is_ok());
    let reply = wire_reply(late, 6_000, 6_000);
    assert_eq!(
        p.accept(&reply, start + us(5_001 + timeout)),
        Err(Refused::Stale)
    );
    assert_eq!(
        p.accept(&reply, start + us(5_002 + timeout)),
        Err(Refused::Unsolicited)
    );
}

#[test]
fn impossible_timestamps() {
    let start = Instant::now();
    for (drift_ppm, slack) in [(0, 2), (200, 5)] {
        let mut p = prober(
            start,
            Config {
                drift_ppm,
                ..Config::default()
            },
        );
        let mut answer = |received: u64, sent: u64, at: u64| {
            let id = id_of(&p.probe(start + us(20_000)).unwrap());
            let reply = wire_reply(id, received, sent);
            let first = p.accept(&reply, start + us(at));
            assert_eq!(
                p.accept(&reply, start + us(at)),
                Err(Refused::Unsolicited),
                "a refused reply still consumes its probe"
            );
            first
        };
        assert_eq!(answer(100, 99, 30_000), Err(Refused::Reversed));
        assert_eq!(answer(MAX_TIMESTAMP, 0, 30_000), Err(Refused::Reversed));
        // Turnaround against a 10 ms round trip, allowing truncation and drift.
        assert!(answer(0, 10_000 + slack, 30_000).is_ok());
        assert_eq!(answer(0, 10_001 + slack, 30_000), Err(Refused::Impossible));
        assert_eq!(answer(0, MAX_TIMESTAMP, 30_000), Err(Refused::Impossible));
        // Local time running backwards.
        assert_eq!(answer(0, 0, 19_999), Err(Refused::Impossible));
    }
}

#[test]
fn outstanding_probes_are_bounded() {
    let start = Instant::now();
    let mut p = prober(start, Config::default());
    let first = id_of(&p.probe(start).unwrap());
    for _ in 1..MAX_OUTSTANDING {
        assert!(p.probe(start + us(1)).is_some());
    }
    assert!(p.probe(start + us(2)).is_none());
    // A refusal keeps the earlier probes answerable.
    assert!(p.accept(&wire_reply(first, 1, 1), start + us(3)).is_ok());
    assert!(p.probe(start + us(4)).is_some());
    assert!(p.probe(start + us(4)).is_none());
    let expired = start + Config::default().timeout + us(2);
    for _ in 0..MAX_OUTSTANDING - 1 {
        assert!(p.probe(expired).is_some());
    }
}

#[test]
fn prefers_low_delay_until_drift_outweighs_it() {
    let start = Instant::now();
    let config = Config {
        drift_ppm: 100,
        ..Config::default()
    };
    let mut p = prober(start, config);
    exchange(&mut p, start, 1_000, 1_000, 0, 1_000, 40).unwrap();
    exchange(&mut p, start, 10_000, 4_000, 0, 4_000, 40).unwrap();
    let e = p.estimate(start + us(20_000)).unwrap();
    assert_eq!(e.delay, us(2_000));
    assert!(covers(e, 40));
    // 100 ppm over 40 s adds 4 ms, more than the 3 ms delay advantage.
    exchange(&mut p, start, 40_000_000, 4_000, 0, 4_000, 40).unwrap();
    let e = p.estimate(start + us(40_010_000)).unwrap();
    assert_eq!(e.delay, us(8_000));
    assert!(e.age < Duration::from_millis(10));
}

#[test]
fn samples_age_out() {
    let start = Instant::now();
    let mut p = prober(start, Config::default());
    assert_eq!(p.estimate(start), None);
    assert_eq!(p.to_local(0, start), None);
    let fresh = exchange(&mut p, start, 0, 1_000, 0, 1_000, 40).unwrap();
    let edge = start + us(2_000) + Config::default().max_age;
    let old = p.estimate(edge).unwrap();
    assert_eq!(old.age, Config::default().max_age);
    // 200 ppm of 60 s.
    assert_eq!(old.uncertainty, fresh.uncertainty + us(12_000));
    assert!(p.to_local(0, edge).is_some());
    assert_eq!(p.estimate(edge + us(1)), None);
    assert_eq!(p.to_local(0, edge + us(1)), None);
}

#[test]
fn window_is_bounded() {
    let start = Instant::now();
    let mut p = prober(
        start,
        Config {
            window: 3,
            ..exact()
        },
    );
    exchange(&mut p, start, 0, 100, 0, 100, 0).unwrap();
    for i in 1..3 {
        exchange(&mut p, start, i * 10_000, 900, 0, 900, 0).unwrap();
        assert_eq!(p.estimate(start + us(50_000)).unwrap().delay, us(200));
    }
    exchange(&mut p, start, 30_000, 900, 0, 900, 0).unwrap();
    assert_eq!(p.estimate(start + us(50_000)).unwrap().delay, us(1_800));
}

#[test]
fn a_clock_step_discards_contradicting_samples() {
    let start = Instant::now();
    for step in [-5_000_000, 5_000_000] {
        let mut p = prober(start, Config::default());
        exchange(&mut p, start, 0, 100, 0, 100, 10_000_000).unwrap();
        exchange(&mut p, start, 10_000, 100, 0, 100, 10_000_000).unwrap();
        assert_eq!(p.contradictions(), 0);
        // The new sample is slower, yet the old ones can no longer be true.
        let offset = 10_000_000 + step;
        exchange(&mut p, start, 20_000, 900, 0, 900, offset).unwrap();
        assert_eq!(p.contradictions(), 2);
        assert!(covers(p.estimate(start + us(30_000)).unwrap(), offset));
    }
}

#[test]
fn drift_beyond_the_assumption_voids_the_bound() {
    let start = Instant::now();
    let mut p = prober(start, exact());
    exchange(&mut p, start, 0, 100, 0, 100, 0).unwrap();
    // The peer has since gained 15 ms at 500 ppm. Nothing can reveal that
    // without another exchange.
    let e = p.estimate(start + Duration::from_secs(30)).unwrap();
    assert!(!covers(e, 15_000));
}

#[test]
fn converts_peer_timestamps() {
    let start = Instant::now() + Duration::from_secs(100);
    let mut p = prober(start, exact());
    exchange(&mut p, start, 10_000, 1_000, 0, 1_000, -4_000).unwrap();
    let now = start + us(20_000);
    let local = p.to_local(50_000, now).unwrap();
    assert_eq!(local.at, start + us(54_000));
    assert_eq!(local.uncertainty, us(1_002));
    // Before the local epoch.
    let mut p = prober(start, exact());
    exchange(&mut p, start, 10_000, 1_000, 0, 1_000, 5_000_000).unwrap();
    assert_eq!(p.to_local(0, now).unwrap().at, start - us(5_000_000));
    assert_eq!(p.to_local(MAX_TIMESTAMP + 1, now), None);
    assert_eq!(p.to_local(u64::MAX, now), None);
}

#[test]
fn conversion_widens_with_distance_from_the_sample() {
    let start = Instant::now();
    let mut p = prober(
        start,
        Config {
            drift_ppm: 100,
            ..Config::default()
        },
    );
    exchange(&mut p, start, 10_000, 1_000, 0, 1_000, 0).unwrap();
    let now = start + us(12_000);
    let near = p.to_local(12_000, now).unwrap();
    assert_eq!(near.uncertainty, us(1_004));
    // Ten seconds away adds 1 ms of possible drift on either side of now.
    let far = p.to_local(10_012_000, now).unwrap();
    assert_eq!(far.at, start + us(10_012_000));
    assert_eq!(far.uncertainty, us(2_004));
}

#[test]
fn extreme_peer_timestamps_do_not_overflow() {
    let start = Instant::now();
    let config = Config {
        drift_ppm: 10_000,
        timeout: Duration::MAX,
        max_age: Duration::MAX,
        window: 64,
    };
    let mut p = prober(start, config);
    for (at, peer) in [(0, MAX_TIMESTAMP), (1, 0), (MAX_TIMESTAMP - 1, 0)] {
        let id = id_of(&p.probe(start + us(at)).unwrap());
        let reply = wire_reply(id, peer, peer);
        let e = p.accept(&reply, start + us(at + 1)).unwrap();
        assert!(covers(e, peer as i64 - at as i64));
        for stamp in [0, MAX_TIMESTAMP] {
            // Either answer is fine here. It must not panic.
            let _ = p.to_local(stamp, start + us(at + 1));
        }
    }
    assert_eq!(p.contradictions(), 2);

    // A full round trip across the whole clock range.
    let mut p = prober(start, config);
    let id = id_of(&p.probe(start).unwrap());
    let e = p
        .accept(&wire_reply(id, 0, 0), start + us(MAX_TIMESTAMP))
        .unwrap();
    assert_eq!(e.delay, us(MAX_TIMESTAMP));
    assert!(
        p.to_local(MAX_TIMESTAMP, start + us(MAX_TIMESTAMP))
            .is_some()
    );
}

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

#[test]
fn random_input_is_refused_without_panic() {
    let start = Instant::now();
    let mut p = prober(start, Config::default());
    let peer = Clock::new(start);
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    for i in 0..20_000 {
        let mut bytes = [0; PAYLOAD + 2];
        bytes.fill_with(|| rng.below(256) as u8);
        if rng.chance(70) {
            bytes[..2].copy_from_slice(&[1, 1 + rng.below(2) as u8]);
        }
        let len = if rng.chance(70) {
            PAYLOAD
        } else {
            rng.below(bytes.len() as u64 + 1) as usize
        };
        let now = start + us(i);
        let _ = p.probe(now);
        let _ = peer.reply(&bytes[..len], now, now);
        assert!(p.accept(&bytes[..len], now).is_err());
    }
    assert_eq!(p.estimate(start + us(20_000)), None);
}

/// Times are nanoseconds. The local clock reads true time and the peer reads
/// `t + offset + t * ppm / 1e6`.
struct Path {
    offset: i64,
    ppm: i64,
    out: u64,
    back: u64,
    jitter: u64,
    loss: u64,
    duplicate: u64,
    hostile: bool,
}
impl Path {
    fn truth(&self, t: u64) -> i64 {
        self.offset + (i128::from(t) * i128::from(self.ppm) / 1_000_000) as i64
    }
    fn peer(&self, t: u64) -> u64 {
        t.checked_add_signed(self.truth(t)).unwrap()
    }
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Step {
    Send,
    AtPeer(Vec<u8>),
    Answer(Vec<u8>, u64),
    AtLocal(Vec<u8>),
    Check,
}

#[derive(Default)]
struct Outcome {
    accepted: u32,
    refused: [u32; 5],
    checks: u32,
    conversions: u32,
    /// Largest observed error and reported uncertainty after warm-up, in µs.
    error: u64,
    uncertainty: u128,
    tightest: Option<u128>,
}

const START: u64 = 10_000_000_000_000;

/// Run for `seconds`, probing every 100 ms, and check the bound every 7 ms.
fn simulate(path: Path, config: Config, seconds: u64, seed: u64) -> Outcome {
    let base = Instant::now();
    let at = |t: u64| base + Duration::from_nanos(t);
    let mut p = prober(base, config);
    let peer = Clock::new(base);
    let mut rng = Rng(seed);
    let mut queue = BinaryHeap::new();
    let mut serial = 0u64;
    let mut push = |queue: &mut BinaryHeap<_>, t: u64, step: Step| {
        serial += 1;
        queue.push(Reverse((t, serial, step)));
    };
    push(&mut queue, START, Step::Send);
    push(&mut queue, START + 3_000_000, Step::Check);
    let end = START + seconds * 1_000_000_000;
    let mut out = Outcome::default();
    let mut old_replies: Vec<Vec<u8>> = Vec::new();
    while let Some(Reverse((t, _, step))) = queue.pop() {
        if t > end {
            break;
        }
        let mut transmit = |queue: &mut BinaryHeap<_>, rng: &mut Rng, base: u64, step: Step| {
            if rng.chance(path.loss) {
                return;
            }
            let delay = base + rng.below(path.jitter + 1);
            if rng.chance(path.duplicate) {
                let again = delay + rng.below(path.jitter + 1);
                let copy = match &step {
                    Step::AtPeer(b) => Step::AtPeer(b.clone()),
                    Step::AtLocal(b) => Step::AtLocal(b.clone()),
                    _ => unreachable!(),
                };
                push(queue, t + again, copy);
            }
            push(queue, t + delay, step);
        };
        match step {
            Step::Send => {
                if let Some(probe) = p.probe(at(t)) {
                    let id = id_of(&probe);
                    transmit(&mut queue, &mut rng, path.out, Step::AtPeer(probe.into()));
                    if path.hostile {
                        let now = path.peer(t) / 1_000;
                        let forged = match rng.below(6) {
                            // Never issued.
                            0 => Some(wire_reply(id.wrapping_add(1_000), now, now)),
                            // Reversed.
                            1 => Some(wire_reply(id, now + 1, now)),
                            // Longer at the peer than the whole round trip.
                            2 => Some(wire_reply(id, 0, MAX_TIMESTAMP)),
                            _ => None,
                        };
                        let junk = match rng.below(4) {
                            0 => Some(vec![1; PAYLOAD - 1]),
                            1 => old_replies.last().cloned(),
                            _ => None,
                        };
                        for bytes in forged.map(Vec::from).into_iter().chain(junk) {
                            let delay = rng.below(path.out + path.back);
                            push(&mut queue, t + delay, Step::AtLocal(bytes));
                        }
                    }
                }
                push(&mut queue, t + 100_000_000, Step::Send);
            }
            Step::AtPeer(probe) => {
                let turnaround = rng.below(2_000_000);
                push(&mut queue, t + turnaround, Step::Answer(probe, t));
            }
            Step::Answer(probe, arrived) => {
                let reply = peer
                    .reply(&probe, at(path.peer(arrived)), at(path.peer(t)))
                    .unwrap();
                transmit(&mut queue, &mut rng, path.back, Step::AtLocal(reply.into()));
            }
            Step::AtLocal(reply) => match p.accept(&reply, at(t)) {
                Ok(_) => {
                    out.accepted += 1;
                    old_replies.push(reply);
                }
                Err(why) => out.refused[why as usize] += 1,
            },
            Step::Check => {
                push(&mut queue, t + 7_000_000, Step::Check);
                let Some(e) = p.estimate(at(t)) else {
                    continue;
                };
                out.checks += 1;
                let truth = path.truth(t);
                let error = (i128::from(e.offset) * 1_000 - i128::from(truth)).unsigned_abs();
                assert!(
                    error <= e.uncertainty.as_nanos(),
                    "seed {seed} t {t}: off by {error} ns, {e:?}"
                );
                if t > START + 5_000_000_000 {
                    out.error = out.error.max((error / 1_000) as u64);
                    let u = e.uncertainty.as_micros();
                    out.uncertainty = out.uncertainty.max(u);
                    out.tightest = Some(out.tightest.map_or(u, |best| best.min(u)));
                }
                // A peer event up to 20 s old, or 1 s ahead.
                let event = (t + 1_000_000_000 - rng.below(21_000_000_000)).max(START);
                let local = p.to_local(path.peer(event) / 1_000, at(t)).unwrap();
                let miss = local
                    .at
                    .max(at(event))
                    .duration_since(local.at.min(at(event)));
                assert!(
                    miss <= local.uncertainty,
                    "seed {seed} t {t} event {event}: off by {miss:?}, {local:?}"
                );
                out.conversions += 1;
            }
        }
    }
    assert_eq!(p.contradictions(), 0, "seed {seed}");
    out
}

fn clean(offset: i64) -> Path {
    Path {
        offset,
        ppm: 0,
        out: 20_000_000,
        back: 20_000_000,
        jitter: 0,
        loss: 0,
        duplicate: 0,
        hostile: false,
    }
}

#[test]
fn simulated_asymmetry_jitter_loss_and_reordering() {
    for (seed, offset) in [(1, -9_000_000_000_000), (2, 0), (3, 123_456_789_123)] {
        let path = Path {
            out: 80_000_000,
            back: 5_000_000,
            // Larger than the probe interval, so datagrams overtake each other.
            jitter: 150_000_000,
            loss: 30,
            duplicate: 10,
            ..clean(offset)
        };
        let o = simulate(path, Config::default(), 120, seed);
        assert!(o.accepted > 400, "{}", o.accepted);
        assert!(o.refused[Refused::Unsolicited as usize] > 10);
        assert!(o.checks > 16_000 && o.conversions == o.checks);
        // Asymmetry shifts the estimate by tens of milliseconds, and the bound
        // has to say so without growing far past the best round trip.
        assert!(o.error > 30_000, "{}", o.error);
        assert!(o.tightest.unwrap() < 55_000, "{:?}", o.tightest);
        assert!(o.uncertainty < 150_000, "{}", o.uncertainty);
    }
}

#[test]
fn simulated_drift_at_the_configured_limit() {
    for (seed, ppm) in [(4, 200), (5, -200)] {
        let path = Path {
            ppm,
            jitter: 30_000_000,
            loss: 20,
            ..clean(-3_000_000_000)
        };
        let o = simulate(path, Config::default(), 600, seed);
        assert!(o.checks > 80_000);
        assert!(o.tightest.unwrap() < 22_000, "{:?}", o.tightest);
        assert!(o.uncertainty < 40_000, "{}", o.uncertainty);
    }
}

#[test]
fn simulated_drift_with_sparse_samples() {
    // Most probes are lost, so samples spend many seconds ageing.
    for seed in 6..10 {
        let path = Path {
            ppm: if seed % 2 == 0 { 200 } else { -200 },
            loss: 90,
            ..clean(5_000_000_000)
        };
        let o = simulate(path, Config::default(), 600, seed);
        assert!(o.checks > 80_000, "{}", o.checks);
        // Half the 40 ms round trip plus up to 60 s of ageing at 200 ppm.
        assert!(
            (30_000..32_100).contains(&o.uncertainty),
            "{}",
            o.uncertainty
        );
    }
}

#[test]
fn simulated_drift_on_a_short_path() {
    // Drift over the age of an event dwarfs the 100 µs round trip.
    for (seed, ppm) in [(14, 200), (15, -200)] {
        let path = Path {
            ppm,
            out: 100_000,
            back: 0,
            ..clean(7_000_000_000)
        };
        let o = simulate(path, Config::default(), 120, seed);
        assert!(o.uncertainty < 100, "{}", o.uncertainty);
    }
}

#[test]
fn simulated_hostile_replies() {
    for seed in 10..14 {
        let path = Path {
            out: 30_000_000,
            back: 10_000_000,
            jitter: 20_000_000,
            loss: 10,
            duplicate: 20,
            hostile: true,
            ..clean(1_000_000_000)
        };
        let o = simulate(path, Config::default(), 120, seed);
        assert!(o.accepted > 300, "{}", o.accepted);
        for why in [
            Refused::Malformed,
            Refused::Unsolicited,
            Refused::Reversed,
            Refused::Impossible,
        ] {
            assert!(o.refused[why as usize] > 10, "{why:?} {:?}", o.refused);
        }
    }
}

#[tokio::test]
async fn loopback_session() {
    use velark::{
        profile::{Map, Profile},
        session::{Event, Receiver, split},
        transport::{Client, Listener},
        wire::Mode,
    };
    const CHANNEL: u8 = 7;
    async fn next(rx: &mut Receiver, map: &Map) -> bytes::Bytes {
        let event = tokio::time::timeout(Duration::from_secs(5), rx.recv_checked(map)).await;
        match event.unwrap().unwrap() {
            Event::Data(m) => m.payload,
            other => panic!("{other:?}"),
        }
    }

    let addr = "127.0.0.1:0".parse().unwrap();
    let (a, b) = (common::identity(), common::identity());
    let (ac, bc) = (a.chain.clone(), b.chain.clone());
    let client = Client::bind(addr, a, bc).unwrap();
    let server = Listener::bind(addr, b, ac).unwrap();
    let (x, y) = tokio::join!(
        client.connect(server.local_addr().unwrap(), "localhost"),
        tokio::time::timeout(Duration::from_secs(8), server.accept())
    );
    let (mut local_tx, mut local_rx) = split(x.unwrap());
    let (mut peer_tx, mut peer_rx) = split(y.unwrap().unwrap());
    let mut map = Map::default();
    map.set(
        CHANNEL,
        Some(Profile {
            mode: Mode::Unordered,
            ..Profile::GAME_STATE
        }),
    );

    // Both ends share this process's monotonic clock, so epochs chosen five
    // seconds apart give a known offset of exactly -5 s.
    let start = Instant::now();
    let local = Clock::new(start.checked_sub(Duration::from_secs(5)).unwrap());
    let peer = Clock::new(start);
    let mut p = Prober::new(local, Config::default()).unwrap();

    let probe = p.probe(Instant::now()).unwrap();
    local_tx.send(CHANNEL, Mode::Unordered, &probe).unwrap();
    let probe = next(&mut peer_rx, &map).await;
    let received = Instant::now();
    let reply = peer.reply(&probe, received, Instant::now()).unwrap();
    peer_tx.send(CHANNEL, Mode::Unordered, &reply).unwrap();
    let reply = next(&mut local_rx, &map).await;
    let measured = p.accept(&reply, Instant::now()).unwrap();

    assert!(covers(measured, -5_000_000), "{measured:?}");
    assert!(measured.uncertainty <= measured.delay / 2 + Duration::from_millis(1));
    let event = Instant::now();
    let converted = p
        .to_local(peer.stamp(event).unwrap(), Instant::now())
        .unwrap();
    let miss = converted
        .at
        .max(event)
        .duration_since(converted.at.min(event));
    assert!(miss <= converted.uncertainty, "{miss:?} {converted:?}");
}
