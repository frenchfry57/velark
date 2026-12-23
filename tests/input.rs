mod common;

use std::time::{Duration, Instant};
use velark::input::{
    ACK_LEN, Arrival, Buffer, Config, History, MAX_HISTORY, MAX_INPUT, MAX_LEAD, MAX_NUDGE_PPM,
    Malformed, Nudge, TooLong,
};
use velark::wire::MAX_PAYLOAD;

/// xorshift64*, so every run sees the same sequence.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }
}

fn config(max_input: usize, history: usize, max_lead: usize) -> Config {
    Config::new(max_input, history, max_lead).unwrap()
}

/// An input that names its position, so that a mix-up cannot go unnoticed.
fn input(i: u32) -> [u8; 4] {
    i.to_be_bytes()
}

fn bundle(first: u32, ticks: u8, runs: &[(u8, &[u8])]) -> Vec<u8> {
    let mut out = vec![0x20];
    out.extend(first.to_be_bytes());
    out.push(ticks);
    for (repeat, bytes) in runs {
        out.extend([*repeat, bytes.len() as u8]);
        out.extend_from_slice(bytes);
    }
    out
}

fn ack(server_tick: u32, held: u8, margin: i16) -> [u8; ACK_LEN] {
    let [a, b, c, d] = server_tick.to_be_bytes();
    let [m, n] = margin.to_be_bytes();
    [0x21, a, b, c, d, held, m, n]
}

#[test]
fn configuration_limits() {
    for bad in [
        (0, 1, 1),
        (1, 0, 1),
        (1, 1, 0),
        (MAX_INPUT + 1, 1, 1),
        (1, MAX_HISTORY + 1, 1),
        (1, 1, MAX_LEAD + 1),
    ] {
        assert!(Config::new(bad.0, bad.1, bad.2).is_none(), "{bad:?}");
    }
    let c = config(MAX_INPUT, MAX_HISTORY, MAX_LEAD);
    assert_eq!(
        (c.max_input(), c.history(), c.max_lead()),
        (MAX_INPUT, MAX_HISTORY, MAX_LEAD)
    );
    assert!(Nudge::new(MAX_LEAD).is_some() && Nudge::new(0).is_some());
    assert!(Nudge::new(MAX_LEAD + 1).is_none());
}

#[test]
fn documented_bytes() {
    let c = config(8, 8, 4);
    let (mut tx, mut rx) = (History::new(c, 0x0102_0304), Buffer::new(c, 0x0102_0304));
    for bytes in [&b"ab"[..], b"ab", b""] {
        tx.push(bytes).unwrap();
    }
    let out = tx.payload(MAX_PAYLOAD).unwrap();
    assert_eq!(out.payload(), [0x20, 1, 2, 3, 4, 3, 2, 2, b'a', b'b', 1, 0]);
    assert_eq!(
        (out.first(), out.newest(), out.ticks(), out.omitted()),
        (0x0102_0304, 0x0102_0306, 3, 0)
    );
    let got = rx.receive(out.payload()).unwrap();
    assert_eq!(got.accepted, 3);
    // Nothing taken yet: three ticks held, the newest two ticks early.
    assert_eq!(rx.ack(), [0x21, 1, 2, 3, 4, 3, 0, 2]);
    // No new arrival since: no margin.
    assert_eq!(rx.ack(), [0x21, 1, 2, 3, 4, 3, 0x80, 0]);
    rx.take();
    let fb = tx.acknowledge(&rx.ack()).unwrap();
    assert_eq!(
        (fb.server_tick, fb.received_through, fb.margin),
        (0x0102_0305, 0x0102_0306, None)
    );
    assert_eq!((tx.unacked(), tx.retained()), (0, 1));
}

#[test]
fn repeated_inputs_cost_two_bytes_per_run() {
    let c = config(16, MAX_HISTORY, 8);
    let mut tx = History::new(c, 0);
    for _ in 0..MAX_HISTORY {
        tx.push(&[7; 16]).unwrap();
    }
    let out = tx.payload(MAX_PAYLOAD).unwrap();
    assert_eq!((out.ticks(), out.payload().len()), (MAX_HISTORY, 6 + 18));
    let mut rx = Buffer::new(c, 0);
    let got = rx.receive(out.payload()).unwrap();
    assert_eq!((got.accepted, got.ahead), (9, MAX_HISTORY as u16 - 9));
}

#[test]
fn what_does_not_fit_is_the_oldest_and_is_reported() {
    let c = config(100, 20, 8);
    let mut tx = History::new(c, 0);
    assert!(tx.payload(MAX_PAYLOAD).is_none());
    assert_eq!(
        tx.push(&[0; 101]),
        Err(TooLong {
            len: 101,
            limit: 100
        })
    );
    assert_eq!(tx.next_tick(), 0);
    for i in 0..20 {
        tx.push(&[i; 100]).unwrap();
    }
    // Each distinct run is 102 bytes after the 6 byte header.
    let out = tx.payload(6 + 3 * 102).unwrap();
    assert_eq!((out.first(), out.newest(), out.omitted()), (17, 19, 17));
    assert_eq!(out.payload().len(), 6 + 3 * 102);
    assert_eq!(tx.payload(6 + 3 * 102 - 1).unwrap().ticks(), 2);
    assert_eq!(tx.payload(108).unwrap().ticks(), 1);
    assert!(tx.payload(107).is_none());
    // A larger limit never exceeds a datagram.
    let all = tx.payload(usize::MAX).unwrap();
    assert!(all.payload().len() <= MAX_PAYLOAD);
    assert_eq!((all.ticks(), all.omitted()), (10, 10));
    // A full history evicts the oldest unacknowledged tick.
    assert_eq!((tx.evicted(), tx.retained()), (0, 20));
    tx.push(b"x").unwrap();
    assert_eq!((tx.evicted(), tx.retained(), tx.unacked()), (1, 20, 20));
    // Acknowledged ticks leave without counting.
    tx.acknowledge(&ack(20, 0, 0)).unwrap();
    assert_eq!((tx.unacked(), tx.retained()), (1, 1));
    for _ in 0..19 {
        tx.push(b"x").unwrap();
    }
    assert_eq!(tx.evicted(), 1);
}

/// One simulated link. A datagram for newest tick `k` reaches the server before
/// it takes tick `k - lead + extra`. The acknowledgement the server sends after
/// taking tick `s` reaches the client before it sends tick
/// `s + 2 * delay + lead + 1`.
struct Link {
    first_tick: u32,
    lead: usize,
    delay: usize,
    ticks: usize,
}
struct Run {
    missing: Vec<usize>,
    bytes: usize,
    datagrams: usize,
}
/// `fate(k)` gives the extra delay of each delivered copy of datagram `k`.
/// Returns after checking every tick against an independent model.
fn run(
    link: &Link,
    history: usize,
    inputs: &[Vec<u8>],
    mut fate: impl FnMut(usize) -> Vec<usize>,
    mut ack_lost: impl FnMut(usize) -> bool,
    shuffle: &mut Rng,
) -> Run {
    let c = config(64, history, MAX_LEAD);
    let first = link.first_tick;
    let mut tx = History::new(c, first);
    let mut rx = Buffer::new(c, first);
    let end = link.ticks + link.delay + link.lead + 16;
    let mut arriving: Vec<Vec<Vec<u8>>> = vec![Vec::new(); end];
    let mut acks: Vec<Option<[u8; ACK_LEN]>> = vec![None; end * 2];
    let mut got_in_time = vec![false; link.ticks];
    let mut got_late = vec![false; link.ticks];
    let mut out = Run {
        missing: Vec::new(),
        bytes: 0,
        datagrams: 0,
    };
    // Server time `now` is measured in taken ticks, offset so that the first
    // datagram can arrive `lead` ticks before the first take.
    let mut taken = 0;
    for k in 0..end + link.lead {
        if k < link.ticks {
            if let Some(a) = acks[k] {
                tx.acknowledge(&a).unwrap();
            }
            tx.push(&inputs[k]).unwrap();
            let bundle = tx.payload(MAX_PAYLOAD).unwrap();
            out.bytes += bundle.payload().len();
            out.datagrams += 1;
            for extra in fate(k) {
                // `at` counts from `lead` ticks before the first take.
                let at = k + extra;
                if at >= end {
                    continue;
                }
                arriving[at].push(bundle.payload().to_vec());
                let oldest = bundle.first().wrapping_sub(first) as usize;
                for t in oldest..=k {
                    // Taken ticks before this arrival: `at - lead`.
                    if at <= t + link.lead {
                        got_in_time[t] = true;
                    } else {
                        got_late[t] = true;
                    }
                }
            }
        }
        if k < end {
            let mut batch = std::mem::take(&mut arriving[k]);
            for i in (1..batch.len()).rev() {
                batch.swap(i, shuffle.below(i + 1));
            }
            for payload in batch {
                rx.receive(&payload).unwrap();
            }
        }
        if k >= link.lead && taken < link.ticks {
            let step = rx.take();
            assert_eq!(step.tick, first.wrapping_add(taken as u32), "order");
            match step.input {
                Some(got) => {
                    assert!(got_in_time[taken], "tick {taken} applied but never due");
                    assert_eq!(got, inputs[taken], "tick {taken}");
                }
                None => {
                    assert!(!got_in_time[taken], "tick {taken} arrived but is missing");
                    out.missing.push(taken);
                }
            }
            let answer = rx.ack();
            if !ack_lost(taken) {
                acks[taken + 2 * link.delay + link.lead + 1] = Some(answer);
            }
            taken += 1;
        }
    }
    assert_eq!(taken, link.ticks);
    let stats = rx.stats();
    assert_eq!(stats.missing as usize, out.missing.len());
    assert_eq!(stats.applied as usize, link.ticks - out.missing.len());
    // Late means missed and then delivered, each counted once.
    let late = out.missing.iter().filter(|&&t| got_late[t]).count();
    assert_eq!(stats.late as usize, late);
    assert_eq!((stats.ahead, stats.malformed), (0, 0));
    out
}

/// Inputs of 0 to 12 bytes that repeat for a while.
fn random_inputs(n: usize, change_percent: usize, rng: &mut Rng) -> Vec<Vec<u8>> {
    let mut current = vec![0; 8];
    (0..n)
        .map(|_| {
            if rng.chance(change_percent) {
                current = (0..rng.below(13)).map(|_| rng.next() as u8).collect();
            }
            current.clone()
        })
        .collect()
}

#[test]
fn loss_reorder_and_duplication_match_the_model() {
    let (mut missing, mut late) = (0, 0);
    for seed in 1..=60 {
        let mut rng = Rng(seed);
        let link = Link {
            // Half the runs cross the end of the counter.
            first_tick: if seed % 2 == 0 {
                u32::MAX - 200
            } else {
                seed as u32 * 977
            },
            lead: rng.below(9),
            delay: rng.below(8),
            ticks: 600,
        };
        let history = 1 + rng.below(40);
        let inputs = random_inputs(link.ticks, 1 + rng.below(100), &mut rng);
        let (loss, jitter, copies) = (rng.below(50), 1 + rng.below(12), rng.below(30));
        let mut net = Rng(seed + 1000);
        let mut burst = 0usize;
        let mut ack_net = Rng(seed + 2000);
        let result = run(
            &link,
            history,
            &inputs,
            |_| {
                if net.chance(3) {
                    burst = net.below(20);
                }
                if burst > 0 {
                    burst -= 1;
                    return Vec::new();
                }
                if net.chance(loss) {
                    return Vec::new();
                }
                let mut fates = vec![net.below(jitter)];
                if net.chance(copies) {
                    fates.push(net.below(3 * jitter));
                }
                fates
            },
            |_| ack_net.chance(loss),
            &mut rng,
        );
        missing += result.missing.len();
        late += result
            .missing
            .windows(2)
            .filter(|w| w[0] + 1 == w[1])
            .count();
    }
    // The runs must actually exercise loss, or the model proves nothing.
    assert!(missing > 1000 && late > 100, "{missing} {late}");
}

/// Lose datagrams `burst` at a time, every 50 ticks.
fn bursts(burst: usize, lead: usize, delay: usize, history: usize) -> (usize, usize) {
    let link = Link {
        first_tick: u32::MAX - 1000,
        lead,
        delay,
        ticks: 2000,
    };
    let mut rng = Rng(9);
    let inputs: Vec<Vec<u8>> = (0..link.ticks as u32).map(|i| input(i).to_vec()).collect();
    let lost = |k: usize| (10..10 + burst).contains(&(k % 50)) && k < 1950;
    let result = run(
        &link,
        history,
        &inputs,
        |k| if lost(k) { vec![] } else { vec![0] },
        |_| false,
        &mut rng,
    );
    ((0..1950).filter(|&k| lost(k)).count(), result.missing.len())
}

#[test]
fn a_lead_of_l_ticks_survives_l_losses_in_a_row() {
    const BURSTS: usize = 39;
    for lead in [1, 3, 8] {
        for delay in [0, 3, 12] {
            let history = lead + 2 * delay + 2 * lead + 2;
            // Every input applied, exactly once and in order, checked by `run`.
            assert_eq!(bursts(lead, lead, delay, history), (BURSTS * lead, 0));
            // One loss more than the lead costs exactly one tick per burst.
            assert_eq!(bursts(lead + 1, lead, delay, history).1, BURSTS);
            assert_eq!(bursts(lead + 3, lead, delay, history).1, 3 * BURSTS);
        }
    }
    // Without lead, redundant copies arrive too late to be used.
    assert_eq!(bursts(3, 0, 3, 32), (3 * BURSTS, 3 * BURSTS));
    // A history shorter than the burst limits the cover instead.
    assert_eq!(bursts(4, 8, 0, 4).1, BURSTS);
    assert_eq!(bursts(3, 8, 0, 4).1, 0);
}

/// One direction of a link. A `loss` of 0 stands for bursts, which start on 1%
/// of datagrams and end with 30% per datagram.
fn lossy(loss: usize, seed: u64) -> impl FnMut() -> bool {
    let mut rng = Rng(seed);
    let mut bad = false;
    move || {
        if loss > 0 {
            return rng.chance(loss);
        }
        bad = if bad { !rng.chance(30) } else { rng.chance(1) };
        bad
    }
}

#[test]
fn redundancy_against_single_inputs() {
    const TICKS: usize = 100_000;
    let link = Link {
        first_tick: 0,
        lead: 4,
        delay: 3,
        ticks: TICKS,
    };
    println!("| Loss | Input | History 1 | History 5 | History 64 |");
    println!("| --- | --- | --- | --- | --- |");
    for loss in [1, 5, 20, 0] {
        for (name, change) in [("new every tick", 100), ("new on 1 tick in 10", 10)] {
            let mut rng = Rng(3);
            let mut current = [0u8; 8];
            let inputs: Vec<Vec<u8>> = (0..TICKS)
                .map(|_| {
                    if rng.below(100) < change {
                        current = rng.next().to_be_bytes();
                    }
                    current.to_vec()
                })
                .collect();
            // Both runs see the same losses, in both directions.
            let go = |history| {
                let (mut up, mut down) = (lossy(loss, 11), lossy(loss, 12));
                run(
                    &link,
                    history,
                    &inputs,
                    |_| if up() { vec![] } else { vec![0] },
                    |_| down(),
                    &mut Rng(1),
                )
            };
            let (single, short, long) = (go(1), go(link.lead + 1), go(64));
            let cell = |r: &Run| {
                let size = r.bytes as f64 / r.datagrams as f64 + 6.0;
                let missed = 100.0 * r.missing.len() as f64 / TICKS as f64;
                format!("{missed:.3}%, {size:.1} B")
            };
            let label = if loss == 0 {
                "bursts".into()
            } else {
                format!("{loss}%")
            };
            println!(
                "| {label} | {name} | {} | {} | {} |",
                cell(&single),
                cell(&short),
                cell(&long)
            );
            // A copy that arrives more than `lead` datagrams later is useless.
            assert_eq!(short.missing, long.missing);
            assert!(short.bytes <= long.bytes && short.bytes > single.bytes);
            assert!(single.missing.len() > TICKS / 200);
            let gain = if loss > 0 { 50 } else { 2 };
            assert!(long.missing.len() * gain < single.missing.len());
        }
    }
}

struct Paced {
    /// Margins reported during the last 600 server ticks.
    settled: Vec<i16>,
    missing_at_end: u64,
    fastest: i32,
    slowest: i32,
}

/// Real time with a drifting client clock. The client starts `offset` ticks
/// from the server and each direction takes `delay` plus up to `jitter`.
fn pace(offset: i32, delay: Duration, jitter: Duration, max_lead: usize, target: usize) -> Paced {
    const TICK: Duration = Duration::from_nanos(16_666_667);
    const SERVER_TICKS: u32 = 3000;
    let c = config(8, 128, max_lead);
    let first = 5000u32;
    let start = Instant::now();
    let mut rng = Rng(21);
    let mut late_by = move || delay + jitter * rng.below(1001) as u32 / 1000;
    let mut tx = History::new(c, first.wrapping_add_signed(offset));
    let mut rx = Buffer::new(c, first);
    let mut nudge = Nudge::new(target).unwrap();
    let mut up: Vec<(Instant, Vec<u8>)> = Vec::new();
    let mut down: Vec<(Instant, u32, [u8; ACK_LEN])> = Vec::new();
    let (mut server_at, mut client_at) = (start, start + TICK / 3);
    let mut newest_ack = 0;
    let mut taken = 0;
    let mut out = Paced {
        settled: Vec::new(),
        missing_at_end: 0,
        fastest: 0,
        slowest: 0,
    };
    let mut missing_before = 0;
    while taken < SERVER_TICKS {
        if client_at <= server_at {
            let now = client_at;
            down.sort_by_key(|m| m.0);
            let due = down.partition_point(|m| m.0 <= now);
            for (_, sent, a) in down.drain(..due) {
                // A latest channel drops reordered acknowledgements.
                if sent >= newest_ack {
                    newest_ack = sent;
                    let fb = tx.acknowledge(&a).unwrap();
                    if let Some(margin) = fb.margin {
                        nudge.observe(margin, now);
                        if taken >= SERVER_TICKS - 600 {
                            out.settled.push(margin);
                        }
                    }
                }
            }
            tx.push(b"go").unwrap();
            let payload = tx.payload(MAX_PAYLOAD).unwrap().payload().to_vec();
            up.push((now + late_by(), payload));
            let before = nudge.ppm();
            client_at = now + nudge.period(TICK, now);
            out.fastest = out.fastest.max(nudge.ppm());
            out.slowest = out.slowest.min(nudge.ppm());
            // At most a tenth per second, over at most 1/0.95 of a tick.
            assert!((nudge.ppm() - before).abs() <= 1_800);
        } else {
            let now = server_at;
            up.sort_by_key(|m| m.0);
            let due = up.partition_point(|m| m.0 <= now);
            for (_, payload) in up.drain(..due) {
                rx.receive(&payload).unwrap();
            }
            rx.take();
            taken += 1;
            if taken == SERVER_TICKS - 600 {
                missing_before = rx.stats().missing;
            }
            down.push((now + late_by(), taken, rx.ack()));
            server_at = now + TICK;
        }
    }
    out.missing_at_end = rx.stats().missing - missing_before;
    out
}

#[test]
fn early_and_late_clients_converge_on_the_target_lead() {
    let ms = Duration::from_millis;
    for (offset, delay, jitter, max_lead) in [
        (60, ms(20), ms(0), 128),
        (-60, ms(20), ms(0), 128),
        (-30, ms(150), ms(0), 128),
        (40, ms(150), ms(30), 128),
        (-40, ms(50), ms(30), 128),
        // Starting beyond the lead limit, where inputs are refused at first.
        (60, ms(20), ms(5), 24),
    ] {
        let case = format!("offset {offset} delay {delay:?} jitter {jitter:?}");
        let got = pace(offset, delay, jitter, max_lead, 3);
        let (low, high) = (
            *got.settled.iter().min().unwrap(),
            *got.settled.iter().max().unwrap(),
        );
        let spread = jitter.as_micros().div_ceil(16_666) as i16;
        assert!(got.settled.len() > 300, "{case}");
        println!("{case}: margins {low} to {high}");
        assert!((2..=4 + spread).contains(&low), "{case}: low {low}");
        assert!(high <= 5 + spread, "{case}: high {high}");
        assert_eq!(got.missing_at_end, 0, "{case}");
        assert!(got.fastest <= MAX_NUDGE_PPM && got.slowest >= -MAX_NUDGE_PPM);
        if offset < 0 {
            assert_eq!(got.fastest, MAX_NUDGE_PPM, "{case}");
        } else {
            assert_eq!(got.slowest, -MAX_NUDGE_PPM, "{case}");
        }
    }
}

#[test]
fn nudge_is_limited_in_size_and_rate() {
    let tick = Duration::from_millis(10);
    let mut now = Instant::now();
    let mut nudge = Nudge::new(2).unwrap();
    assert_eq!(nudge.period(tick, now), tick);
    let mut steps = |nudge: &mut Nudge, margin: Option<i16>, n: usize| {
        for _ in 0..n {
            now += tick;
            if let Some(m) = margin {
                nudge.observe(m, now);
            }
            let before = nudge.ppm();
            let period = nudge.period(tick, now);
            assert!((nudge.ppm() - before).abs() <= 1_000);
            assert!(period >= tick * 1000 / 1051 && period <= tick * 1000 / 949);
        }
        nudge.ppm()
    };
    assert_eq!(steps(&mut nudge, Some(i16::MIN), 1), 1_000);
    assert_eq!(steps(&mut nudge, Some(i16::MIN), 100), MAX_NUDGE_PPM);
    // The old minimum leaves the window before the rate can turn round.
    assert_eq!(steps(&mut nudge, Some(i16::MAX), 200), -MAX_NUDGE_PPM);
    // Inside the dead band of one tick above the target.
    assert_eq!(steps(&mut nudge, Some(2), 200), 0);
    assert_eq!(steps(&mut nudge, Some(3), 100), 0);
    assert_eq!(steps(&mut nudge, Some(4), 100), -10_000);
    assert_eq!(steps(&mut nudge, Some(1), 100), 10_000);
    // Silence returns the client to its nominal rate.
    assert_eq!(steps(&mut nudge, None, 90), 10_000);
    assert_eq!(steps(&mut nudge, None, 100), 0);
    steps(&mut nudge, Some(-9), 20);
    nudge.reset();
    assert_eq!(nudge.ppm(), 0);
    // A clock that goes backwards changes nothing and does not panic.
    nudge.observe(0, now);
    nudge.period(tick, now);
    nudge.period(tick, now - Duration::from_secs(5));
    assert_eq!(nudge.ppm(), 0);
    nudge.period(Duration::MAX, now);
}

#[test]
fn inputs_cannot_be_banked_ahead() {
    let c = config(4, MAX_HISTORY, 6);
    let mut rx = Buffer::new(c, 100);
    let mut tx = History::new(c, 100);
    for _ in 0..MAX_HISTORY {
        // Identical inputs, so that all of them fit one payload.
        tx.push(b"go").unwrap();
    }
    let all = tx.payload(MAX_PAYLOAD).unwrap();
    assert_eq!(all.ticks(), MAX_HISTORY);
    for _ in 0..1000 {
        let got = rx.receive(all.payload()).unwrap();
        assert_eq!(got.ahead as usize, all.ticks() - 7);
        assert_eq!(rx.buffered(), 7);
    }
    assert_eq!(rx.stats().ahead, 1000 * (all.ticks() as u64 - 7));
    // The margin tells the client how far ahead it is.
    let fb = tx.acknowledge(&rx.ack()).unwrap();
    assert!(fb.margin.unwrap() > 100);
    assert_eq!(fb.received_through, 106);
    // Only what the window held is applied once the client goes silent.
    let applied = (0..300).filter(|_| rx.take().input.is_some()).count();
    assert_eq!(applied, 7);
}

#[test]
fn withheld_inputs_are_never_replayed() {
    let c = config(4, MAX_HISTORY, 8);
    let mut rx = Buffer::new(c, 0);
    let mut tx = History::new(c, 0);
    for i in 0..100 {
        tx.push(&input(i)).unwrap();
        assert!(rx.take().input.is_none());
    }
    let burst = tx.payload(MAX_PAYLOAD).unwrap();
    let got = rx.receive(burst.payload()).unwrap();
    assert_eq!(
        got,
        Arrival {
            late: 100,
            ..Arrival::default()
        }
    );
    assert_eq!((rx.buffered(), rx.stats().applied), (0, 0));
    // Sending it again counts nothing twice.
    assert_eq!(rx.receive(burst.payload()).unwrap().duplicate, 100);
    assert_eq!(rx.stats().late, 100);
    assert!(rx.take().input.is_none());
}

#[test]
fn a_fast_client_still_gets_one_input_per_server_tick() {
    let c = config(4, 64, 8);
    let mut rx = Buffer::new(c, 0);
    let mut tx = History::new(c, 0);
    let mut applied = 0;
    for _ in 0..200 {
        for _ in 0..3 {
            let tick = tx.next_tick();
            tx.push(&input(tick)).unwrap();
            rx.receive(tx.payload(MAX_PAYLOAD).unwrap().payload())
                .unwrap();
        }
        assert!(rx.buffered() <= 9);
        let step = rx.take();
        if let Some(got) = step.input {
            assert_eq!(got[..], input(step.tick));
            applied += 1;
        }
        tx.acknowledge(&rx.ack()).unwrap();
    }
    assert_eq!(rx.next_tick(), 200);
    assert!(applied <= 200);
    assert!(rx.stats().ahead > 300);
}

#[test]
fn the_first_input_for_a_tick_stays() {
    let c = config(4, 4, 4);
    let mut rx = Buffer::new(c, 7);
    rx.receive(&bundle(8, 1, &[(1, b"one")])).unwrap();
    let got = rx.receive(&bundle(8, 1, &[(1, b"two")])).unwrap();
    assert_eq!(got.duplicate, 1);
    rx.take();
    assert_eq!(rx.take().input.as_deref(), Some(&b"one"[..]));
}

#[test]
fn late_inputs_older_than_the_memory_still_count() {
    let c = config(4, 4, 4);
    let mut rx = Buffer::new(c, 0);
    for _ in 0..1000 {
        rx.take();
    }
    for tick in [0, 743, 744, 999, u32::MAX] {
        assert_eq!(
            rx.receive(&bundle(tick, 1, &[(1, b"a")])).unwrap().late,
            1,
            "{tick}"
        );
    }
    // Half the counter away is behind, one tick less is ahead.
    let half = 1000u32.wrapping_add(1 << 31);
    assert_eq!(rx.receive(&bundle(half, 1, &[(1, b"a")])).unwrap().late, 1);
    let near = half.wrapping_sub(1);
    assert_eq!(rx.receive(&bundle(near, 1, &[(1, b"a")])).unwrap().ahead, 1);
}

#[test]
fn hostile_payloads_change_nothing() {
    let c = config(3, 16, 4);
    let mut rx = Buffer::new(c, 0);
    let good = bundle(0, 4, &[(2, b"ab"), (1, b"abc"), (1, b"")]);
    let mut bad: Vec<Vec<u8>> = (0..good.len()).map(|n| good[..n].to_vec()).collect();
    bad.push([&good[..], &[0]].concat());
    bad.push(bundle(0, 0, &[]));
    bad.push(bundle(0, 1, &[(0, b"a"), (1, b"b")]));
    bad.push(bundle(0, 1, &[(1, b"abcd")]));
    bad.push(bundle(0, 1, &[(2, b"a")]));
    bad.push(bundle(0, 3, &[(2, b"a"), (2, b"b")]));
    bad.push(bundle(0, 2, &[(1, b"a"), (1, b"a")]));
    bad.push([&[0x21], &good[1..]].concat());
    bad.push(vec![0x20; 70_000]);
    for payload in &bad {
        assert_eq!(rx.receive(payload), Err(Malformed), "{payload:?}");
    }
    assert_eq!(rx.stats().malformed, bad.len() as u64);
    assert_eq!((rx.buffered(), rx.ack()), (0, ack(0, 0, i16::MIN)));
    assert_eq!(rx.receive(&good).unwrap().accepted, 4);

    // Random bytes, and valid payloads with random damage.
    let mut rng = Rng(5);
    for _ in 0..100_000 {
        let mut payload = good.clone();
        for _ in 0..1 + rng.below(4) {
            let at = rng.below(payload.len());
            payload[at] = rng.next() as u8;
        }
        if rng.chance(30) {
            payload = (0..rng.below(40)).map(|_| rng.next() as u8).collect();
            if rng.chance(70) && !payload.is_empty() {
                payload[0] = 0x20;
            }
        }
        let _ = rx.receive(&payload);
        assert!(rx.buffered() <= 5);
        if rng.chance(20) {
            assert!(rx.take().input.is_none_or(|i| i.len() <= 3));
        }
    }
}

#[test]
fn hostile_acknowledgements_stay_bounded() {
    let c = config(4, 8, 4);
    let mut tx = History::new(c, 10);
    for i in 0..8 {
        tx.push(&input(i)).unwrap();
    }
    for bad in [
        &[][..],
        &ack(12, 0, 0)[..7],
        &[&ack(12, 0, 0)[..], &[0]].concat(),
        &ack(12, 6, 0),
        &bundle(0, 1, &[(1, b"a")])[..8],
        &[0x20; 8],
    ] {
        assert_eq!(tx.acknowledge(bad), Err(Malformed), "{bad:?}");
    }
    assert_eq!(tx.unacked(), 8);
    tx.acknowledge(&ack(14, 0, 0)).unwrap();
    assert_eq!((tx.unacked(), tx.retained()), (4, 4));
    // An older acknowledgement brings nothing back.
    tx.acknowledge(&ack(11, 0, 0)).unwrap();
    assert_eq!(tx.unacked(), 4);
    // One from the far future empties the history but the client keeps sending
    // its newest input.
    tx.acknowledge(&ack(1_000_000, 5, -5)).unwrap();
    assert_eq!((tx.unacked(), tx.retained()), (0, 1));
    tx.push(b"next").unwrap();
    let out = tx.payload(MAX_PAYLOAD).unwrap();
    assert_eq!((out.ticks(), out.first(), out.omitted()), (1, 18, 0));
    let mut rng = Rng(6);
    for _ in 0..100_000 {
        let mut a = ack(rng.next() as u32, rng.below(8) as u8, rng.next() as i16);
        if rng.chance(20) {
            a[rng.below(ACK_LEN)] = rng.next() as u8;
        }
        let _ = tx.acknowledge(&a);
        if rng.chance(30) {
            tx.push(b"x").unwrap();
        }
        assert!(tx.unacked() <= tx.retained() && tx.retained() <= 8);
        if let Some(out) = tx.payload(MAX_PAYLOAD) {
            assert_eq!(out.newest(), tx.next_tick().wrapping_sub(1));
        }
    }
    // A restart drops the old acknowledgement along with the inputs.
    tx.restart(3);
    assert_eq!((tx.retained(), tx.next_tick()), (0, 3));
    assert!(tx.payload(MAX_PAYLOAD).is_none());
    tx.push(b"a").unwrap();
    assert_eq!(tx.unacked(), 1);
}

#[test]
fn margins_and_acknowledgements_cross_the_wrap() {
    let c = config(4, 16, 8);
    let first = u32::MAX - 2;
    let (mut tx, mut rx) = (History::new(c, first), Buffer::new(c, first));
    for i in 0..6 {
        tx.push(&input(i)).unwrap();
    }
    let out = tx.payload(MAX_PAYLOAD).unwrap();
    assert_eq!((out.first(), out.newest()), (first, 2));
    assert_eq!(rx.receive(out.payload()).unwrap().accepted, 6);
    let fb = tx.acknowledge(&rx.ack()).unwrap();
    assert_eq!(
        (fb.server_tick, fb.received_through, fb.margin),
        (first, 2, Some(5))
    );
    assert_eq!(tx.unacked(), 0);
    for i in 0..6 {
        let step = rx.take();
        assert_eq!(step.tick, first.wrapping_add(i));
        assert_eq!(step.input.unwrap()[..], input(i));
    }
    assert_eq!(rx.next_tick(), 3);
}

#[test]
fn debug_output_has_no_input_bytes() {
    let c = config(16, 4, 4);
    let (mut tx, mut rx) = (History::new(c, 0), Buffer::new(c, 0));
    tx.push(&[0xEE; 9]).unwrap();
    let out = tx.payload(MAX_PAYLOAD).unwrap();
    rx.receive(out.payload()).unwrap();
    let text = format!("{tx:?} {out:?} {rx:?} {:?}", rx.take());
    assert!(!text.contains("238") && !text.to_lowercase().contains("\\xee"));
    assert!(text.contains("bytes: Some(9)"), "{text}");
}

#[tokio::test]
async fn over_real_loopback() {
    use velark::{
        profile::{Map, Profile},
        session::{Event, Receiver, split},
        transport::{Client, Listener},
        wire::Mode,
    };
    const INPUT: Profile = Profile {
        mode: Mode::Unordered,
        ..Profile::GAME_STATE
    };
    async fn next(rx: &mut Receiver, map: &Map) -> bytes::Bytes {
        let event = tokio::time::timeout(Duration::from_secs(5), rx.recv_checked(map))
            .await
            .unwrap()
            .unwrap();
        let Event::Data(message) = event else {
            panic!("unexpected {event:?}")
        };
        message.payload
    }
    let (id, server_id) = (common::identity(), common::identity());
    let addr = "127.0.0.1:0".parse().unwrap();
    let server_chain = server_id.chain.clone();
    let listener = Listener::bind(addr, server_id, id.chain.clone()).unwrap();
    let client = Client::bind(addr, id, server_chain).unwrap();
    let (a, b) = tokio::join!(
        client.connect(listener.local_addr().unwrap(), "localhost"),
        tokio::time::timeout(Duration::from_secs(8), listener.accept())
    );
    let (mut client_tx, mut client_rx) = split(a.unwrap());
    let (mut server_tx, mut server_rx) = split(b.unwrap().unwrap());
    let (mut inputs, mut acks) = (Map::default(), Map::default());
    inputs.set(5, Some(INPUT));
    acks.set(6, Some(Profile::GAME_STATE));

    const TICKS: u32 = 200;
    const LEAD: u32 = 3;
    let c = config(8, 16, 8);
    let (mut history, mut buffer) = (History::new(c, 0), Buffer::new(c, 0));
    let mut withheld = 0;
    for i in 0..TICKS + LEAD {
        if i < TICKS {
            history.push(&input(i)).unwrap();
            // Three in every ten are never sent.
            if (4..7).contains(&(i % 10)) {
                withheld += 1;
            } else {
                let out = history.payload(MAX_PAYLOAD).unwrap();
                client_tx.send(5, Mode::Unordered, out.payload()).unwrap();
                buffer
                    .receive(&next(&mut server_rx, &inputs).await)
                    .unwrap();
            }
        }
        if i >= LEAD {
            let step = buffer.take();
            assert_eq!(step.tick, i - LEAD);
            assert_eq!(step.input.unwrap()[..], input(step.tick));
            server_tx.send(6, Mode::Latest, &buffer.ack()).unwrap();
            history
                .acknowledge(&next(&mut client_rx, &acks).await)
                .unwrap();
        }
    }
    assert_eq!(withheld, 60);
    let stats = buffer.stats();
    assert_eq!((stats.applied, stats.missing, stats.late), (200, 0, 0));
}
