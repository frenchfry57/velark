//! Loss benchmark. Deterministic: simulated time, fixed seeds, fixed keys.
//!
//! `cargo test --release -p velark-native --lib report -- --ignored --nocapture`
//! Set `SIM_SECONDS` for a quicker or longer run (default 120 per seed).
use super::net::*;
use crate::channel::ChannelConfig;
use crate::time::{Duration, Instant};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

const VOICE: u8 = 1;
const VIDEO: u8 = 2;
const INPUT: u8 = 3;
const EVENT: u8 = 4;
const VOICE_DEADLINE: Duration = Duration::from_millis(150);
const VIDEO_DEADLINE: Duration = Duration::from_millis(200);
/// Traffic before this is sent but not scored, so start-up is excluded.
const WARMUP: Duration = Duration::from_secs(5);

fn channels() -> Vec<ChannelConfig> {
    vec![
        ChannelConfig::latest(INPUT).priority(0),
        ChannelConfig::unordered(VOICE)
            .priority(1)
            .max_age(VOICE_DEADLINE.into()),
        ChannelConfig::reliable(EVENT).priority(2),
        ChannelConfig::unordered(VIDEO)
            .priority(3)
            .max_age(VIDEO_DEADLINE.into()),
    ]
}

#[derive(Default)]
struct Flow {
    sent: u64,
    late: u64,
    lost: u64,
    delays: Vec<Duration>,
}
impl Flow {
    fn add(&mut self, other: Flow) {
        self.sent += other.sent;
        self.late += other.late;
        self.lost += other.lost;
        self.delays.extend(other.delays);
    }
    fn percentile(&mut self, p: f64) -> f64 {
        self.delays.sort_unstable();
        let i = ((self.delays.len() as f64 * p) as usize).min(self.delays.len().max(1) - 1);
        self.delays
            .get(i)
            .map_or(f64::NAN, |d| d.as_secs_f64() * 1e3)
    }
    fn missed(&self) -> f64 {
        100.0 * (self.lost + self.late) as f64 / self.sent as f64
    }
}

#[derive(Default)]
struct Score {
    voice: Flow,
    video: Flow,
    event: Flow,
    /// Age of the newest input state, sampled every 5 ms.
    age: Flow,
    useful: u64,
    wire: u64,
    seconds: f64,
    overflow: u64,
    packets: u64,
    died: u64,
}

/// A remote session: end 0 streams 30 fps video of 3 Mbit/s, end 1 sends input
/// at 60 Hz, both talk at 50 packets/s and exchange 10 reliable events/s.
fn session(link: Link, seed: u64, length: Duration) -> Score {
    session_with(link, seed, length, true, false, &mut 0.0)
}

/// The same with a Reno flow alongside, whose rate in Mbit/s goes to `rival`.
/// Without `media` nothing else is sent.
fn session_with(
    link: Link,
    seed: u64,
    length: Duration,
    media: bool,
    with_rival: bool,
    rival: &mut f64,
) -> Score {
    let mut net = Net::new(&channels(), link, seed);
    let mut sent: HashMap<(usize, u8, u32), Instant> = HashMap::new();
    let mut count: HashMap<(usize, u8), u32> = HashMap::new();
    let mut score = Score::default();
    let mut newest = [None::<Instant>; 1];
    let mut seen = 0;
    let begin = net.now + WARMUP;
    let end = begin + length;
    let mut wire = 0;
    let sink = with_rival.then(|| net.add_reno());
    let mut sunk = 0;
    for tick in 0u32.. {
        let now = net.start + tick * MS;
        if now >= end {
            break;
        }
        if net.run(now).is_err() {
            // The session timed out. Count what was never delivered and stop.
            score.died = 1;
            break;
        }
        if now == begin {
            wire = net.bytes[0] + net.bytes[1];
            sunk = sink.map_or(0, |s| net.sunk(s));
        }
        let mut say = |net: &mut Net, from: usize, channel, len| {
            let n = count.entry((from, channel)).or_insert(0);
            // A refused send counts as a lost message.
            net.send(from, channel, &numbered(*n, len));
            sent.insert((from, channel, *n), now);
            *n += 1;
        };
        if !media && tick % 1000 == 1 {
            // Only keep the session alive.
            say(&mut net, 0, EVENT, 4);
        }
        if !media {
            continue;
        }
        if tick % 17 == 3 {
            say(&mut net, 1, INPUT, 60);
        }
        for from in [0, 1] {
            if tick % 20 == 7 * from as u32 {
                say(&mut net, from, VOICE, 160);
            }
            if tick % 100 == 50 + from as u32 {
                say(&mut net, from, EVENT, 200);
            }
        }
        if tick % 33 == 0 {
            // Every 30th frame is three times larger.
            let base = if tick % 990 == 0 { 34_000 } else { 11_000 };
            let len = base + net.rng.next() as usize % 3000;
            say(&mut net, 0, VIDEO, len);
        }
        if tick % 5 == 0 {
            for m in &net.inbox[0][seen..] {
                if m.channel == INPUT {
                    newest[0] = Some(sent[&(1, INPUT, m.number)]);
                }
            }
            seen = net.inbox[0].len();
            if now >= begin
                && let Some(at) = newest[0]
            {
                score.age.delays.push(now - at);
            }
        }
    }
    score.wire = net.bytes[0] + net.bytes[1] - wire;
    if let Some(sink) = sink {
        *rival = (net.sunk(sink) - sunk) as f64 * 8e-6 / length.as_secs_f64();
    }
    // Let the tail arrive without counting its traffic.
    let _ = net.run(net.now + 14_000 * MS);
    let mut arrived: HashMap<(usize, u8, u32), Instant> = HashMap::new();
    for to in [0, 1] {
        for m in &net.inbox[to] {
            let dup = arrived.insert((to ^ 1, m.channel, m.number), m.at);
            assert!(dup.is_none(), "delivered twice");
            let at = sent[&(to ^ 1, m.channel, m.number)];
            let limit = match m.channel {
                VOICE => VOICE_DEADLINE,
                VIDEO => VIDEO_DEADLINE,
                _ => Duration::MAX,
            };
            if at >= begin && m.at - at <= limit {
                score.useful += m.len as u64;
            }
        }
    }
    for (key, at) in &sent {
        if *at < begin {
            continue;
        }
        let (flow, limit) = match key.1 {
            VOICE => (&mut score.voice, VOICE_DEADLINE),
            VIDEO => (&mut score.video, VIDEO_DEADLINE),
            EVENT => (&mut score.event, Duration::MAX),
            _ => continue,
        };
        flow.sent += 1;
        match arrived.get(key) {
            None => flow.lost += 1,
            Some(t) => {
                flow.late += u64::from(*t - *at > limit);
                flow.delays.push(*t - *at);
            }
        }
    }
    score.seconds = length.as_secs_f64();
    score.overflow = net.overflowed[0] + net.overflowed[1];
    score.packets = net.packets[0] + net.packets[1];
    score
}

fn seconds() -> Duration {
    let s = std::env::var("SIM_SECONDS")
        .ok()
        .and_then(|s| s.parse().ok());
    Duration::from_secs(s.unwrap_or(120))
}

/// Work out one line per row, four at a time, and print those that contain `SIM_ONLY`.
fn print_rows<T: Sync>(rows: &[(String, T)], line: impl Fn(&str, &T) -> String + Sync) {
    let only = std::env::var("SIM_ONLY").unwrap_or_default();
    let rows: Vec<_> = rows.iter().filter(|r| r.0.contains(&only)).collect();
    let (next, lines) = (AtomicUsize::new(0), Mutex::new(BTreeMap::new()));
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| {
                while let i = next.fetch_add(1, Ordering::Relaxed)
                    && let Some((name, row)) = rows.get(i)
                {
                    let line = line(name, row);
                    lines.lock().unwrap().insert(i, line);
                }
            });
        }
    });
    lines
        .into_inner()
        .unwrap()
        .values()
        .for_each(|line| println!("{line}"));
}

fn row(name: &str, link: Link) -> String {
    let mut all = Score::default();
    for seed in 1..=3 {
        let s = session(link, seed * 101, seconds());
        all.voice.add(s.voice);
        all.video.add(s.video);
        all.event.add(s.event);
        all.age.add(s.age);
        all.useful += s.useful;
        all.wire += s.wire;
        all.seconds += s.seconds;
        all.overflow += s.overflow;
        all.packets += s.packets;
        all.died += s.died;
    }
    format!(
        "| {name} | {} | {:.3} | {:.0} | {:.3} | {:.0} / {:.0} | {:.0} / {:.0} | {:.0} / {:.0} | {} | {:.2} | {:.2} | {:.1} | {} |",
        link.delay.as_micros() / 500,
        all.voice.missed(),
        all.voice.percentile(0.99),
        all.video.missed(),
        all.video.percentile(0.5),
        all.video.percentile(0.99),
        all.age.percentile(0.5),
        all.age.percentile(0.99),
        all.event.percentile(0.5),
        all.event.percentile(0.99),
        all.event.lost,
        all.wire as f64 / all.useful.max(1) as f64,
        all.wire as f64 * 8.0 / all.seconds / 1e6,
        100.0 * all.overflow as f64 / all.packets as f64,
        all.died,
    )
}

fn scenarios() -> Vec<(&'static str, Link)> {
    let clean = Link::clean(Duration::ZERO);
    let random = |p| Link {
        loss: Loss::Random(p),
        ..clean
    };
    let burst = |p, l| Link {
        loss: Loss::Burst(p, l),
        ..clean
    };
    vec![
        ("0 %", clean),
        ("1 %", random(1.0)),
        ("5 %", random(5.0)),
        ("10 %", random(10.0)),
        ("20 %", random(20.0)),
        ("30 %", random(30.0)),
        ("5 % bursts of 3", burst(5.0, 3.0)),
        ("10 % bursts of 8", burst(10.0, 8.0)),
        (
            "30 ms jitter, 1 %",
            Link {
                jitter: 30 * MS,
                ..random(1.0)
            },
        ),
        (
            "8 Mbit/s, 100 ms queue, 5 %",
            Link {
                rate: Some(1e6),
                queue: 100 * MS,
                ..random(5.0)
            },
        ),
        (
            "2 Mbit/s, 200 ms queue",
            Link {
                rate: Some(0.25e6),
                queue: 200 * MS,
                ..clean
            },
        ),
        (
            "2 Mbit/s, 10 ms queue",
            Link {
                rate: Some(0.25e6),
                queue: 10 * MS,
                ..clean
            },
        ),
    ]
}

#[test]
#[ignore = "benchmark"]
fn report_loss() {
    println!(
        "| loss | RTT ms | voice missed % | voice p99 ms | video missed % | video p50/p99 ms | input age p50/p99 ms | event p50/p99 ms | events lost | wire/useful | Mbit/s | overflow % | sessions died |"
    );
    println!("|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|");
    let mut rows = vec![];
    for (name, link) in scenarios() {
        for rtt in [20, 80, 200] {
            let link = Link {
                delay: rtt * MS / 2,
                ..link
            };
            rows.push((name.to_string(), link));
        }
    }
    print_rows(&rows, |name, link| row(name, *link));
}

/// Bulk transfer against bulk competitors at one bottleneck of about 20 Mbit/s.
#[test]
#[ignore = "benchmark"]
fn report_sharing() {
    println!(
        "| RTT ms | queue ms | loss % | rivals | ours Mbit/s | each rival Mbit/s | our overflow % |"
    );
    println!("|--:|--:|--:|--:|--:|--:|--:|");
    std::thread::scope(|s| {
        let tables = [5, 30, 200].map(|queue| s.spawn(move || sharing(queue)));
        for t in tables {
            print!("{}", t.join().unwrap());
        }
    });
}
fn sharing(queue: u32) -> String {
    let mut table = String::new();
    for rtt in [20, 80] {
        for (loss, rivals) in [(0.0, 0), (5.0, 0), (0.0, 1), (0.0, 3)] {
            // Without randomness flows can lock into a pattern that favors one of
            // them, so average over slightly different links.
            let mut runs = (0..9).map(|i| 0.92 + 0.02 * f64::from(i)).map(|scale| {
                let link = Link {
                    rate: Some(2.5e6 * scale),
                    queue: queue * MS,
                    loss: Loss::Random(loss),
                    ..Link::clean(rtt * MS / 2)
                };
                share(link, rivals)
            });
            let runs: Vec<_> = runs.by_ref().collect();
            let range = |i: usize| {
                let all = runs.iter().map(|r| r[i]);
                let (low, high) = (
                    all.clone().fold(f64::MAX, f64::min),
                    all.fold(0.0, f64::max),
                );
                format!("{low:.1}–{high:.1}")
            };
            let mean = |i: usize| runs.iter().map(|r| r[i]).sum::<f64>() / runs.len() as f64;
            table += &format!(
                "| {rtt} | {queue} | {loss} | {rivals} | {:.2} ({}) | {:.2} ({}) | {:.2} |\n",
                mean(0),
                range(0),
                mean(1),
                range(1),
                mean(2),
            );
        }
    }
    table
}
/// Our rate and that of each rival in Mbit/s after 10 s, and our overflow in percent.
fn share(link: Link, rivals: usize) -> [f64; 3] {
    share_with(link, rivals, false)
}
fn share_with(link: Link, rivals: usize, cubic: bool) -> [f64; 3] {
    let bulk = [ChannelConfig::reliable(1).window(512).queue_bytes(1 << 20)];
    let mut net = Net::new(&bulk, link, 9);
    let sinks: Vec<_> = (0..rivals).map(|_| net.add_rival(cubic)).collect();
    let sunk = |net: &Net| sinks.iter().map(|s| net.sunk(*s)).sum::<u64>();
    let (mut i, mut from) = (0, (0, 0));
    for step in 0..4000 {
        while net.send(0, 1, &numbered(i, 1100)) {
            i += 1;
        }
        net.run_for(10 * MS);
        if step == 1000 {
            from = (net.inbox[1].len(), sunk(&net));
        }
    }
    let ours: usize = net.inbox[1][from.0..].iter().map(|m| m.len).sum();
    let theirs = sunk(&net) - from.1;
    [
        ours as f64 * 8e-6 / 30.0,
        theirs as f64 * 8e-6 / 30.0 / rivals.max(1) as f64,
        100.0 * net.overflowed[0] as f64 / net.packets[0] as f64,
    ]
}

/// Bytes of IPv4 and UDP headers around every datagram.
const HEADERS: u64 = 28;
/// What a game client sends in `velark-compare`, one way: 120 B of voice every 20 ms, worthless
/// after 150 ms, and a reliable event of 40 B every 50 ms. Or the events alone, whose
/// losses no later packet reveals for a long time.
#[derive(Default)]
struct Game {
    voice: Flow,
    event: Flow,
    /// Bytes both ways with headers, and packets of the talking and of the listening end.
    wire: u64,
    packets: [u64; 2],
    payload: u64,
    /// The delays of events that were sent again in the very moment an outage ends.
    ideal: Flow,
    /// And how much longer they took.
    beyond: Flow,
}
fn game(link: Link, seed: u64, length: Duration, voice: bool) -> Game {
    let channels = [
        ChannelConfig::unordered(VOICE)
            .priority(0)
            .max_age(VOICE_DEADLINE.into()),
        ChannelConfig::reliable(EVENT).priority(1),
    ];
    let mut net = Net::new(&channels, link, seed);
    let mut score = Game::default();
    let mut sent = [vec![], vec![]];
    let ticks = ((WARMUP + length).as_micros() / 1000) as u32;
    let warmup = (WARMUP.as_micros() / 1000) as u32;
    let mut before = (0, [0; 2]);
    let count = |net: &Net| {
        let packets = [net.packets[0], net.packets[1]];
        let bytes = net.bytes[0] + net.bytes[1] + HEADERS * (packets[0] + packets[1]);
        (bytes, packets)
    };
    for tick in 0..ticks {
        let now = net.start + tick * MS;
        net.run(now).expect("session stays healthy");
        if tick == warmup {
            before = count(&net);
        }
        for (channel, every, len) in [(VOICE, 20, 120), (EVENT, 50, 40)] {
            let sent = &mut sent[usize::from(channel == EVENT)];
            if tick % every == 0 && (voice || channel == EVENT) {
                assert!(net.send(0, channel, &numbered(sent.len() as u32, len)));
                sent.push(now);
                score.payload += if tick >= warmup { len as u64 } else { 0 };
            }
        }
    }
    let after = count(&net);
    score.wire = after.0 - before.0;
    score.packets = [0, 1].map(|i| after.1[i] - before.1[i]);
    net.run_for(Duration::from_secs(5));
    for (channel, times) in [(VOICE, &sent[0]), (EVENT, &sent[1])] {
        let mut ages = vec![None; times.len()];
        for m in net.inbox[1].iter().filter(|m| m.channel == channel) {
            let age = &mut ages[m.number as usize];
            assert!(age.is_none(), "delivered twice");
            *age = Some(m.at - times[m.number as usize]);
        }
        let (flow, limit) = match channel {
            VOICE => (&mut score.voice, VOICE_DEADLINE),
            _ => (&mut score.event, Duration::MAX),
        };
        let begin = net.start + WARMUP;
        for (age, _) in ages.iter().zip(times).filter(|(_, at)| **at >= begin) {
            flow.sent += 1;
            flow.lost += u64::from(age.is_none());
            flow.late += u64::from(age.is_some_and(|a| a > limit));
            // Lost ones count as the slowest.
            flow.delays.push(age.unwrap_or(Duration::from_secs(9)));
        }
    }
    let begin = net.start + WARMUP;
    let events = sent[1].iter().filter(|at| **at >= begin);
    for (at, took) in events.zip(&score.event.delays) {
        let gone = net.outages[0].iter().find(|o| o.0 <= *at && *at < o.1);
        let best = gone.map_or(Duration::ZERO, |o| o.1 - *at) + link.delay;
        score.ideal.delays.push(best);
        score.beyond.delays.push(took.saturating_sub(best));
    }
    score
}

/// Percentiles over all seeds, and of the 99th the range over single seeds.
fn spread(flows: &mut [Flow]) -> String {
    if flows[0].sent == 0 {
        return "– | – | –".into();
    }
    let mut each: Vec<f64> = flows.iter_mut().map(|f| f.percentile(0.99)).collect();
    each.sort_by(f64::total_cmp);
    let mut all = Flow::default();
    flows.iter_mut().for_each(|f| all.add(std::mem::take(f)));
    format!(
        "{:.1} | {:.1} ({:.1}–{:.1}) | {:.1}",
        all.percentile(0.5),
        all.percentile(0.99),
        each[0],
        each[each.len() - 1],
        all.percentile(0.999),
    )
}

#[test]
#[ignore = "benchmark"]
fn report_games() {
    println!(
        "| traffic | loss | RTT ms | voice missed % | voice p50 | p99 | p99.9 ms | event p50 | p99 | p99.9 ms | packets/s | back/s | wire/payload |"
    );
    println!("|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|");
    let clean = Link::clean(Duration::ZERO);
    let outages = Link {
        loss: Loss::Burst(10.0, 6.0),
        ..clean
    };
    let mut rows = vec![];
    for voice in [false, true] {
        for rtt in [10, 20, 40, 100] {
            for loss in [0.0, 1.0, 5.0, 20.0] {
                let link = Link {
                    delay: rtt * MS / 2,
                    loss: Loss::Random(loss),
                    ..clean
                };
                rows.push((format!("{loss} %"), (voice, rtt, link)));
            }
        }
        for rtt in [10, 100] {
            let link = Link {
                delay: rtt * MS / 2,
                ..outages
            };
            rows.push(("10 % in bursts of 6".into(), (voice, rtt, link)));
        }
    }
    print_rows(&rows, games_row);
}
fn games_row(loss: &str, (voice, rtt, link): &(bool, u32, Link)) -> String {
    let mut runs: Vec<Game> = (1..=5)
        .map(|seed| game(*link, seed * 1009, seconds(), *voice))
        .collect();
    let sum = |f: &dyn Fn(&Game) -> u64| runs.iter().map(f).sum::<u64>() as f64;
    let missed = 100.0 * sum(&|g| g.voice.lost + g.voice.late) / sum(&|g| g.voice.sent).max(1.0);
    let wire = sum(&|g| g.wire) / sum(&|g| g.payload);
    let time = runs.len() as f64 * seconds().as_secs_f64();
    let rate = [0, 1].map(|i| sum(&|g| g.packets[i]) / time);
    let mut take = |f: &dyn Fn(&mut Game) -> &mut Flow| {
        let mut flows: Vec<Flow> = runs.iter_mut().map(|g| std::mem::take(f(g))).collect();
        spread(&mut flows)
    };
    let (said, pressed) = (take(&|g| &mut g.voice), take(&|g| &mut g.event));
    let name = if *voice { "voice and events" } else { "events" };
    format!(
        "| {name} | {loss} | {rtt} | {missed:.3} | {said} | {pressed} | {:.0} | {:.0} | {wire:.2} |",
        rate[0], rate[1]
    )
}

#[test]
fn moderate_loss_is_repaired_before_the_deadline() {
    for (delay, loss) in [
        (10, Loss::Random(5.0)),
        (100, Loss::Random(5.0)),
        (40, Loss::Random(20.0)),
        (40, Loss::Burst(5.0, 3.0)),
    ] {
        let link = Link {
            loss,
            duplicate: 2.0,
            ..Link::clean(delay * MS)
        };
        let s = session(link, 5, Duration::from_secs(20));
        let (voice, video) = (s.voice.missed(), s.video.missed());
        let wire = s.wire as f64 / s.useful as f64;
        eprintln!("{delay} ms, {loss:?}: voice {voice:.2} video {video:.2} wire {wire:.2}");
        assert!(voice < 0.5 && video < 0.5, "{voice} {video}");
        assert!(wire < 2.6 && s.died == 0 && s.event.lost == 0);
    }
}

/// Media with redundancy against a bulk Reno flow behind one bottleneck.
fn media_and_rival(link: Link, media: bool) -> (Score, f64) {
    // `session` owns its network, so run the rival inside it.
    let mut rate = 0.0;
    let s = session_with(link, 7, Duration::from_secs(25), media, true, &mut rate);
    (s, rate)
}

#[test]
fn redundancy_yields_to_a_competing_flow() {
    for queue in [10, 50] {
        for loss in [0.0, 3.0] {
            let link = Link {
                rate: Some(1.25e6),
                queue: queue * MS,
                loss: Loss::Random(loss),
                ..Link::clean(20 * MS)
            };
            let (_, alone) = media_and_rival(link, false);
            let (s, shared) = media_and_rival(link, true);
            let sent = s.wire as f64 * 8e-6 / s.seconds;
            eprintln!(
                "queue {queue} ms, loss {loss} %: rival {alone:.2} -> {shared:.2} Mbit/s, media {sent:.2} Mbit/s, voice {:.2} video {:.2}",
                s.voice.missed(),
                s.video.missed()
            );
            // The media needs about 3.7 of 10 Mbit/s and must not inflate much.
            assert!(shared > alone * 0.25, "{shared} of {alone}");
            assert!(sent < 5.0, "{sent}");
        }
    }
}

#[test]
fn a_shrinking_link_is_not_flooded() {
    for queue in [20, 100] {
        for loss in [0.0, 5.0] {
            let link = Link {
                rate: Some(1.25e6),
                queue: queue * MS,
                loss: Loss::Random(loss),
                ..Link::clean(30 * MS)
            };
            let mut net = Net::new(&channels(), link, 3);
            let mut i = 0;
            let mut run = |net: &mut Net, seconds: u32| {
                let before = (net.packets[0], net.overflowed[0], net.bytes[0]);
                for _ in 0..seconds * 30 {
                    net.send(0, VIDEO, &numbered(i, 12_000));
                    i += 1;
                    net.run_for(33 * MS);
                }
                let packets = (net.packets[0] - before.0) as f64;
                (
                    (net.overflowed[0] - before.1) as f64 / packets,
                    (net.bytes[0] - before.2) as f64 * 8e-6 / f64::from(seconds),
                )
            };
            run(&mut net, 20);
            // From 10 to 1 Mbit/s, a third of what the video wants.
            net.link.rate = Some(0.125e6);
            run(&mut net, 5);
            let (dropped, rate) = run(&mut net, 30);
            eprintln!("queue {queue} loss {loss}: overflow {dropped:.3} rate {rate:.2} Mbit/s");
            assert!(dropped < 0.2, "{dropped}");
        }
    }
}

/// A buffer this small never delays packets enough to stand out from noise, and a Reno
/// flow keeps the loss below what a lossy path would show.
#[test]
fn a_small_buffer_is_shared_with_reno_flows() {
    let ratio = |rivals| {
        let runs = std::thread::scope(|s| {
            let runs = [0.94, 1.0, 1.07].map(|scale| {
                let link = Link {
                    rate: Some(2.5e6 * scale),
                    queue: 5 * MS,
                    ..Link::clean(10 * MS)
                };
                s.spawn(move || share(link, rivals))
            });
            runs.map(|r| r.join().unwrap())
        });
        let sum = |i: usize| runs.iter().map(|r| r[i]).sum::<f64>();
        sum(0) / sum(1)
    };
    for rivals in [1, 3] {
        let ratio = ratio(rivals);
        eprintln!("{rivals} rivals: {ratio:.2} times the share of each");
        assert!((0.5..2.0).contains(&ratio), "{ratio}");
    }
}

/// Many home routers can hold back a second of data, and one download fills that. Whoever
/// waits for it to drain gets nothing.
#[test]
fn a_large_buffer_is_shared_as_well() {
    for (cubic, rtt, least) in [
        (false, 20, 0.5),
        (false, 80, 0.3),
        (true, 20, 0.1),
        (true, 80, 0.12),
    ] {
        // Who loses which packet is chance, so one link says little.
        let scales = [0.92, 0.96, 1.0, 1.04, 1.08];
        let (mut ours, mut rival) = (0.0, 0.0);
        for scale in scales {
            let link = Link {
                rate: Some(2.5e6 * scale),
                queue: 200 * MS,
                ..Link::clean(rtt * MS / 2)
            };
            let [a, b, _] = share_with(link, 1, cubic);
            ours += a / scales.len() as f64;
            rival += b / scales.len() as f64;
        }
        eprintln!("cubic {cubic}, {rtt} ms: {ours:.1} next to {rival:.1} Mbit/s");
        assert!(ours > rival * least && ours < rival * 2.0);
    }
}

/// Whoever is on a call meanwhile waits behind everything that is in the queue.
#[test]
fn alone_on_a_slow_line_it_does_not_keep_the_buffer_full() {
    for (rate, delay, queue) in [(125e3, 20, 300), (250e3, 30, 100), (250e3, 10, 200)] {
        let link = Link {
            rate: Some(rate),
            queue: queue * MS,
            ..Link::clean(delay * MS)
        };
        let mut net = Net::new(&[ChannelConfig::reliable(1)], link, 1);
        let mut worst = vec![];
        for i in 0..2000 {
            while net.send(0, 1, &numbered(i, 4000)) {}
            net.run_for(10 * MS);
            if i % 500 == 499 {
                worst.push(std::mem::replace(&mut net.worst_queue, Duration::ZERO));
            }
        }
        eprintln!("{rate} B/s, every 5 s: {worst:?}");
        assert!(worst[1] < 90 * MS && worst[3] < 50 * MS, "{worst:?}");
    }
}

/// Growing by one packet for each round trip, it stayed at 62 % for minutes.
#[test]
fn after_a_loss_a_long_and_fast_path_fills_again() {
    let rate = 12.5e6;
    let link = Link {
        rate: Some(rate),
        queue: 20 * MS,
        ..Link::clean(100 * MS)
    };
    let bulk = [ChannelConfig::reliable(1).window(2048).queue_bytes(4 << 20)];
    let mut net = Net::new(&bulk, link, 4);
    let (mut i, mut bytes) = (0, 0);
    for step in 0..2000 {
        while net.send(0, 1, &numbered(i, 1100)) {
            i += 1;
        }
        net.run_for(10 * MS);
        let got: usize = net.inbox[1].drain(..).map(|m| m.len).sum();
        bytes += if step >= 1000 { got } else { 0 };
    }
    let share = bytes as f64 / 10.0 / rate;
    assert!(net.overflowed[0] > 0, "nothing was lost");
    assert!(share > 0.72, "{share}");
}

/// It looks like a queue of somebody else. Growing against that must not build a real one.
#[test]
fn a_longer_path_is_not_a_rival_for_long() {
    let link = Link {
        rate: Some(2.5e6),
        queue: 400 * MS,
        ..Link::clean(10 * MS)
    };
    let bulk = [ChannelConfig::reliable(1).window(512).queue_bytes(1 << 20)];
    let mut net = Net::new(&bulk, link, 9);
    let mut i = 0;
    for step in 0..4000 {
        if step == 1000 {
            net.link.delay = 40 * MS;
        }
        while net.send(0, 1, &numbered(i, 1100)) {
            i += 1;
        }
        net.run_for(10 * MS);
    }
    assert!(net.worst_queue < 100 * MS, "{:?}", net.worst_queue);
}

/// A lone event has no later packet to reveal its loss. Waiting for a probe timeout took it
/// from 5 to 21 ms at a round trip of 10 ms.
#[test]
fn lone_events_survive_loss_without_waiting_for_a_round_trip() {
    for (rtt, loss) in [(10, 1.0), (10, 5.0), (20, 1.0), (20, 5.0)] {
        let link = Link {
            loss: Loss::Random(loss),
            ..Link::clean(rtt * MS / 2)
        };
        for seed in 1..=3 {
            let mut events = game(link, seed, Duration::from_secs(60), false).event;
            let (p99, best) = (events.percentile(0.99), f64::from(rtt) / 2.0);
            assert!(p99 <= best + 3.0, "{rtt} ms, {loss} %: {p99} ms");
            assert_eq!(events.lost, 0);
        }
    }
}

/// Pieces of 40 bytes, so many a second, that are of use for 150 ms. How long each took, with the
/// packets and bytes that both ends sent for it.
fn input(channel: ChannelConfig, link: Link, seed: u64, hz: u32, count: u32) -> (Flow, [f64; 2]) {
    let mut net = Net::new(&[channel], link, seed);
    net.run_for(MS * 100);
    let (every, start) = (Duration::from_secs(1) / hz, net.now);
    let before = (net.packets.clone(), net.bytes.clone());
    for i in 0..count {
        net.run(start + every * i).expect("session stays healthy");
        assert!(net.send(0, 1, &numbered(i, 40)));
    }
    net.run_for(Duration::from_secs(2));
    let cost = [
        net.packets[0] + net.packets[1] - before.0[0] - before.0[1],
        net.bytes[0] + net.bytes[1] - before.1[0] - before.1[1],
    ];
    let mut flow = Flow::default();
    for m in &net.inbox[1] {
        flow.delays.push(m.at - (start + every * m.number));
    }
    flow.sent = count.into();
    flow.lost = flow.sent - flow.delays.len() as u64;
    (flow, cost.map(|c| c as f64 / f64::from(count)))
}
fn kinds_of_input() -> [(&'static str, ChannelConfig); 3] {
    let unordered = ChannelConfig::unordered(1).max_age((150 * MS).into());
    [
        ("unordered", unordered.clone()),
        ("prompt", unordered.prompt(true)),
        ("reliable", ChannelConfig::reliable(1)),
    ]
}

/// A lost piece used to come a round trip later, since that was still in time.
#[test]
fn prompt_messages_do_not_wait_for_a_retransmission() {
    for (rtt, loss, hz) in [(40, 5.0, 60), (40, 5.0, 20), (60, 2.0, 60)] {
        let link = Link {
            loss: Loss::Random(loss),
            ..Link::clean(rtt * MS / 2)
        };
        let [usual, prompt, _] = kinds_of_input().map(|(_, channel)| {
            let mut all = Flow::default();
            for seed in 1..=5 {
                all.add(input(channel.clone(), link, seed, hz, 2000).0);
            }
            (all.percentile(0.99), all.lost)
        });
        let best = f64::from(rtt) / 2.0;
        assert!(usual.0 > best * 2.0, "{usual:?}");
        assert!(prompt.0 < best + 10.0 && prompt.1 <= 2, "{prompt:?}");
    }
}

/// It costs nothing where nothing is lost.
#[test]
fn prompt_messages_cost_no_more_on_a_clean_path() {
    let link = Link::clean(20 * MS);
    let [usual, prompt, _] = kinds_of_input().map(|(_, c)| input(c, link, 1, 60, 2000).1);
    assert_eq!(usual, prompt);
}

#[test]
#[ignore = "benchmark"]
fn report_input() {
    println!(
        "| a second | RTT ms | loss | channel | lost | p50 | p95 | p99 | p99.9 ms | packets | bytes |"
    );
    println!("|--:|--:|--:|---|--:|--:|--:|--:|--:|--:|--:|");
    let paths = [
        (20, 0.0),
        (20, 2.0),
        (40, 5.0),
        (60, 2.0),
        (60, 10.0),
        (120, 5.0),
    ];
    for (hz, (rtt, loss)) in [60, 20].into_iter().flat_map(|hz| paths.map(|p| (hz, p))) {
        let link = Link {
            loss: Loss::Random(loss),
            ..Link::clean(rtt * MS / 2)
        };
        for (name, channel) in kinds_of_input() {
            let (mut all, mut cost) = (Flow::default(), [0.0; 2]);
            for seed in 1..=10 {
                let (flow, each) = input(channel.clone(), link, seed, hz, hz * 100);
                all.add(flow);
                cost = [0, 1].map(|i| cost[i] + each[i] / 10.0);
            }
            println!(
                "| {hz} | {rtt} | {loss} % | {name} | {:.2} % | {:.0} | {:.0} | {:.0} | {:.0} | {:.1} | {:.0} |",
                all.missed(),
                all.percentile(0.5),
                all.percentile(0.95),
                all.percentile(0.99),
                all.percentile(0.999),
                cost[0],
                cost[1]
            );
        }
    }
}

/// Voice and events used to cost 2.44 times their size, since every packet had a separate
/// acknowledgement.
#[test]
fn small_messages_on_a_clean_path_cost_little() {
    for rtt in [10, 100] {
        let g = game(Link::clean(rtt * MS / 2), 1, Duration::from_secs(20), true);
        let ratio = g.wire as f64 / g.payload as f64;
        assert!(ratio < 1.95, "{ratio}");
        assert!(g.packets[1] * 3 < g.packets[0], "{:?}", g.packets);
    }
}

/// Reordering, loss and repairs together must not deliver a message twice, which `game` checks.
#[test]
fn repaired_messages_arrive_once_even_if_the_original_was_only_late() {
    for seed in 1..=4 {
        let link = Link {
            jitter: 40 * MS,
            loss: Loss::Random(15.0),
            ..Link::clean(30 * MS)
        };
        let g = game(link, seed, Duration::from_secs(60), true);
        assert_eq!(g.event.lost, 0);
        assert!(g.voice.missed() < 2.0, "{}", g.voice.missed());
    }
}

/// How much of an otherwise empty line one transfer gets, and the longest wait in its queue,
/// for the first ten seconds and the ten after them.
#[test]
#[ignore = "a report"]
fn report_lines() {
    let mut rows = vec![];
    for mbit in [1, 2, 20, 100] {
        for rtt in [10, 50, 200] {
            for queue in [20, 100, 300] {
                let name = format!("{mbit} Mbit/s, {rtt} ms, buffer {queue} ms");
                rows.push((name, (mbit, rtt, queue)));
            }
        }
    }
    print_rows(&rows, |name, &(mbit, rtt, queue)| {
        let rate = f64::from(mbit) * 125e3;
        let link = Link {
            rate: Some(rate),
            queue: MS * queue,
            ..Link::clean(MS * rtt / 2)
        };
        let bulk = ChannelConfig::reliable(1).window(2048).queue_bytes(4 << 20);
        let mut net = Net::new(&[bulk], link, 4);
        let (mut i, mut parts) = (0, vec![]);
        for _ in 0..2 {
            let mut bytes = 0;
            for _ in 0..1000 {
                while net.send(0, 1, &numbered(i, 1100)) {
                    i += 1;
                }
                net.run_for(MS * 10);
                bytes += net.inbox[1].drain(..).map(|m| m.len).sum::<usize>();
            }
            let share = 100.0 * bytes as f64 / (10.0 * rate);
            let wait = std::mem::take(&mut net.worst_queue).as_secs_f64() * 1e3;
            parts.push(format!("{share:3.0} %, {wait:3.0} ms"));
        }
        format!("{name:32} {}", parts.join("   "))
    });
}

/// Joins a rival that has filled the queue already. Returns our rate and that of the rival
/// in Mbit/s, from 10 s after we came. With `other` another rival joins in our place, which
/// tells what is usual.
#[derive(Clone, Copy)]
struct Join {
    rate: f64,
    queue: u32,
    rtt: u32,
    cubic: bool,
    other: bool,
    secs: u32,
}
fn join(j: Join, seed: u64) -> [f64; 2] {
    let link = Link {
        rate: Some(j.rate / 8.0 * 1e6 * (0.96 + 0.01 * seed as f64)),
        queue: j.queue * MS,
        ..Link::clean(j.rtt * MS / 2)
    };
    let bulk = [ChannelConfig::reliable(1).window(2048).queue_bytes(4 << 20)];
    let mut net = Net::new(&bulk, link, seed);
    let sink = net.add_rival(j.cubic);
    net.run_for(3000 * MS + seed as u32 * 100 * MS);
    let other = j.other.then(|| net.add_rival(j.cubic));
    let ours = |net: &Net| match other {
        Some(sink) => net.sunk(sink),
        None => net.inbox[1].len() as u64 * 1100,
    };
    let (mut i, mut from) = (0, [0; 2]);
    for step in 0..j.secs * 100 {
        while !j.other && net.send(0, 1, &numbered(i, 1100)) {
            i += 1;
        }
        if j.other && step % 100 == 0 {
            // Keeps the session alive.
            net.send(0, 1, &numbered(i, 40));
        }
        net.run_for(10 * MS);
        let now = [ours(&net), net.sunk(sink)];
        if step == 1000 {
            from = now;
        }
    }
    let now = [ours(&net), net.sunk(sink)];
    [0, 1].map(|i| (now[i] - from[i]) as f64 * 8e-6 / f64::from(j.secs - 10))
}
/// Slow start ended at the queue that was there before us, and the growth from there took
/// minutes. We got 5 to 7 Mbit/s of 50.
#[test]
fn a_deep_queue_of_somebody_else_does_not_end_slow_start() {
    let j = Join {
        rate: 50.0,
        queue: 200,
        rtt: 100,
        cubic: true,
        other: false,
        secs: 30,
    };
    let runs = [1, 2, 3, 4].map(|seed| join(j, seed)[0]);
    let mean = runs.iter().sum::<f64>() / 4.0;
    assert!(mean > 9.0, "{runs:?}");
}
#[test]
#[ignore = "benchmark"]
fn report_joining() {
    println!(
        "| Mbit/s | queue ms | RTT ms | rival | we get (worst) | it keeps | its like would get |"
    );
    println!("|--:|--:|--:|---|--:|--:|--:|");
    let mut rows = vec![];
    for cubic in [true, false] {
        for (rate, queue, rtt) in [
            (50.0, 200, 100),
            (20.0, 100, 40),
            (20.0, 300, 30),
            (10.0, 30, 150),
            (50.0, 100, 20),
            (100.0, 20, 40),
            (100.0, 50, 10),
        ] {
            rows.push(Join {
                rate,
                queue,
                rtt,
                cubic,
                other: false,
                secs: 60,
            });
        }
    }
    std::thread::scope(|s| {
        let threads: Vec<_> = rows
            .iter()
            .map(|&j| {
                s.spawn(move || {
                    let runs = |other| {
                        (1..=8)
                            .map(|seed| join(Join { other, ..j }, seed))
                            .collect::<Vec<_>>()
                    };
                    let (ours, usual) = (runs(false), runs(true));
                    let mean = |all: &[[f64; 2]], i: usize| {
                        all.iter().map(|r| r[i]).sum::<f64>() / all.len() as f64
                    };
                    let worst = ours.iter().map(|r| r[0]).fold(f64::MAX, f64::min);
                    format!(
                        "| {} | {} | {} | {} | {:.1} ({worst:.1}) | {:.1} | {:.1} |",
                        j.rate,
                        j.queue,
                        j.rtt,
                        if j.cubic { "CUBIC" } else { "Reno" },
                        mean(&ours, 0),
                        mean(&ours, 1),
                        mean(&usual, 0),
                    )
                })
            })
            .collect();
        for t in threads {
            println!("{}", t.join().unwrap());
        }
    });
}

/// How the rate of a line moves.
#[derive(Clone, Copy, Debug)]
enum Rate {
    Steady,
    /// All of it, half, all and one and a half, each for so many ms.
    Swing(u32),
    /// A random walk between a fifth and twice the rate, with a step every so many ms.
    Walk(u32),
}
/// Who else uses the line.
#[derive(Clone, Copy, Debug)]
enum Other {
    Nobody,
    Cubic,
    Reno,
    /// A transfer on another session like ours.
    Ours,
    /// The same with small messages of its own. It starts so many seconds later.
    Twin(u32),
}
/// Bulk and 50 small messages a second on one session: the rate in Mbit/s, by how many
/// ms the small ones are later than on an empty path, median and 99 %, and the rate of the
/// other one.
fn beside_bulk(link: Link, rate: Rate, other: Other, seed: u64) -> [f64; 4] {
    let channels = [
        ChannelConfig::reliable(1).window(2048).queue_bytes(4 << 20),
        ChannelConfig::reliable(2).priority(0),
    ];
    let mut net = Net::new(&channels, link, seed);
    let sink = match other {
        Other::Cubic => Some(net.add_rival(true)),
        Other::Reno => Some(net.add_rival(false)),
        Other::Ours | Other::Twin(0) => {
            net.add_pair(&channels, seed + 100);
            None
        }
        Other::Nobody | Other::Twin(_) => None,
    };
    let theirs = |net: &Net| match (other, sink) {
        (Other::Ours | Other::Twin(_), _) => {
            let inbox = net.inbox.get(3).into_iter().flatten();
            inbox.map(|m| m.len).sum::<usize>() as f64
        }
        (_, sink) => sink.map_or(0.0, |s| net.sunk(s) as f64),
    };
    let mut walk = Rng(seed.wrapping_mul(0x2545_f491_4f6c_dd1d) | 1);
    (0..8).for_each(|_| _ = walk.next());
    let (mut part, mut before) = (1.0f64, 0.0);
    let (mut i, mut j, mut sent) = (0, 0, vec![]);
    for step in 0..4000u32 {
        while net.send(0, 1, &numbered(i, 1100)) {
            i += 1;
        }
        let theirs_runs = match other {
            Other::Ours => true,
            Other::Twin(late) => {
                if late > 0 && step == late * 100 {
                    net.add_pair(&channels, seed + 100);
                }
                step >= late * 100
            }
            _ => false,
        };
        while theirs_runs && net.send(2, 1, &numbered(j, 1100)) {
            j += 1;
        }
        match rate {
            Rate::Swing(every) => part = [1.0, 0.5, 1.0, 1.5][(step * 10 / every) as usize % 4],
            Rate::Walk(every) if step * 10 % every == 0 => {
                // Drawn back to where it began, or it would stay at one end.
                let push = (walk.unit() - 0.5) * 1.6;
                part = (part.ln() * 0.8 + push).exp().clamp(0.2, 2.0);
            }
            _ => {}
        }
        net.link.rate = link.rate.map(|r| r * part);
        if step == 500 {
            before = theirs(&net);
        }
        if step % 2 == 0 {
            net.send(0, 2, &numbered(sent.len() as u32, 40));
            if theirs_runs && matches!(other, Other::Twin(_)) {
                net.send(2, 2, &numbered(sent.len() as u32, 40));
            }
            sent.push(net.now);
        }
        net.run_for(10 * MS);
    }
    let theirs = theirs(&net) - before;
    let from = net.start + 5000 * MS;
    let (small, large): (Vec<_>, Vec<_>) = net.inbox[1]
        .iter()
        .filter(|m| m.at >= from)
        .partition(|m| m.channel == 2);
    let late = |m: &&Got| {
        let took = m.at.saturating_duration_since(sent[m.number as usize]);
        took.saturating_sub(link.delay).as_secs_f64() * 1e3
    };
    let mut late: Vec<_> = small.iter().map(late).collect();
    late.sort_by(f64::total_cmp);
    let bytes: usize = large.iter().map(|m| m.len).sum();
    let at = |part: usize| late[late.len() * part / 100];
    let mbit = |bytes: f64| bytes * 8e-6 / 35.0;
    [mbit(bytes as f64), at(50), at(99), mbit(theirs)]
}
/// The mean over `SIM_SEEDS` seeds, 5 if it is not set. `skew` also makes the lines a little
/// different. Last comes what the one of the two got that got less, in each run.
fn mean_beside_bulk(link: Link, rate: Rate, other: Other, skew: bool) -> [f64; 5] {
    let seeds = std::env::var("SIM_SEEDS").ok().and_then(|s| s.parse().ok());
    let seeds: u64 = seeds.unwrap_or(5);
    let mut sums = [0.0; 5];
    for seed in 1..=seeds {
        let scale = match skew {
            true => 0.95 + 0.0125 * (seed % 8) as f64,
            false => 1.0,
        };
        let rate_of_line = link.rate.map(|r| r * scale);
        let link = Link {
            rate: rate_of_line,
            ..link
        };
        let [bulk, median, worst, theirs] = beside_bulk(link, rate, other, seed);
        let run = [bulk, median, worst, theirs, bulk.min(theirs)];
        sums.iter_mut().zip(run).for_each(|(sum, x)| *sum += x);
    }
    sums.map(|sum| sum / seeds as f64)
}
/// It was 17 and 27 ms.
#[test]
fn a_transfer_keeps_its_queue_short_for_more_important_messages() {
    let link = Link {
        rate: Some(2.5e6),
        queue: 300 * MS,
        ..Link::clean(10 * MS)
    };
    let [rate, median, worst, _] = beside_bulk(link, Rate::Steady, Other::Nobody, 3);
    assert!(rate > 19.0, "{rate}");
    assert!(median < 11.0 && worst < 18.0, "{median} {worst}");
}
/// The rest of a queue on a line that had just got slower was taken for that of somebody else,
/// and for ten seconds nothing held it back. It was 200 ms in the mean.
#[test]
fn a_line_that_gets_slower_is_not_a_rival() {
    let link = Link {
        rate: Some(2.5e6),
        queue: 300 * MS,
        ..Link::clean(10 * MS)
    };
    let worst = [1, 2, 3].map(|s| beside_bulk(link, Rate::Swing(1000), Other::Nobody, s)[2]);
    assert!(worst.iter().all(|w| *w < 110.0), "{worst:?}");
}
/// The window followed a line that got slower only after several round trips, and by too
/// little. Often the rest of the queue was then taken for that of somebody else.
#[test]
fn messages_are_soon_in_time_again_whenever_a_line_gets_slower() {
    for (rate, rtt, least, most) in [(0.25e6, 60, 1.6, 130.0), (0.625e6, 40, 4.4, 80.0)] {
        let link = Link {
            rate: Some(rate),
            queue: 300 * MS,
            ..Link::clean(rtt * MS / 2)
        };
        let runs = [1, 2, 3].map(|s| beside_bulk(link, Rate::Swing(1000), Other::Nobody, s));
        let good = |r: &[f64; 4]| r[0] > least && r[2] < most;
        eprintln!("{rtt} ms: {runs:.1?}");
        assert!(runs.iter().all(good), "{runs:?}");
    }
}
/// It waited until enough of the transfer had arrived.
#[test]
fn a_small_message_need_not_wait_for_a_window_full_of_bulk() {
    let link = Link {
        rate: Some(0.625e6),
        queue: 300 * MS,
        ..Link::clean(50 * MS)
    };
    let channels = [
        ChannelConfig::reliable(1).queue_bytes(1 << 20),
        ChannelConfig::reliable(2).priority(0),
    ];
    let mut net = Net::new(&channels, link, 1);
    for i in 0.. {
        if !net.send(0, 1, &numbered(i, 1100)) {
            break;
        }
    }
    net.run_for(1000 * MS);
    let room = |net: &mut Net| {
        let r = &net.conn(0).recovery;
        r.window() as i64 - r.in_flight() as i64
    };
    assert!(room(&mut net) < 1200, "the window is not full");
    let before = net.packets[0];
    net.send(0, 2, &numbered(0, 40));
    assert_eq!(net.packets[0], before + 1, "it waits");
    // But not without end.
    for i in 1..1000 {
        net.send(0, 2, &numbered(i, 40));
    }
    assert!(room(&mut net) > -3 * 1200, "{}", room(&mut net));
    assert!(net.packets[0] > before + 1);
}
#[test]
#[ignore = "benchmark"]
fn report_beside_bulk() {
    println!("| Mbit/s | RTT ms | jitter ms | loss % | rate | bulk Mbit/s | median ms | 99 % ms |");
    println!("|--:|--:|--:|--:|---|--:|--:|--:|");
    let mut rows = vec![];
    for (mbit, rtt) in [
        (5.0, 40),
        (20.0, 20),
        (50.0, 40),
        (50.0, 150),
        (100.0, 10),
        (10.0, 80),
        (2.0, 60),
        (30.0, 60),
    ] {
        for (jitter, loss, rate) in [
            (0, 0.0, Rate::Steady),
            (5, 0.0, Rate::Steady),
            (20, 0.0, Rate::Steady),
            (0, 2.0, Rate::Steady),
            (10, 1.0, Rate::Steady),
            (0, 0.0, Rate::Swing(1000)),
            (10, 0.0, Rate::Swing(1000)),
            (10, 1.0, Rate::Swing(1000)),
            (0, 0.0, Rate::Swing(300)),
            (0, 0.0, Rate::Walk(1000)),
            (10, 1.0, Rate::Walk(1000)),
            (0, 0.0, Rate::Walk(200)),
        ] {
            let link = Link {
                rate: Some(mbit / 8.0 * 1e6),
                queue: 300 * MS,
                jitter: jitter * MS,
                loss: Loss::Random(loss),
                ..Link::clean(rtt * MS / 2)
            };
            let name = format!("| {mbit} | {rtt} | {jitter} | {loss} | {rate:?} |");
            rows.push((name, (link, rate)));
        }
    }
    print_rows(&rows, |name, &(link, rate)| {
        let [bulk, median, worst, ..] = mean_beside_bulk(link, rate, Other::Nobody, false);
        format!("{name} {bulk:.1} | {median:.1} | {worst:.1} |")
    });
}
/// The same next to somebody else.
#[test]
#[ignore = "benchmark"]
fn report_beside_bulk_and_others() {
    println!(
        "| Mbit/s | RTT ms | queue ms | rate | other | bulk Mbit/s | it gets | median ms | 99 % ms | the lesser |"
    );
    println!("|--:|--:|--:|---|---|--:|--:|--:|--:|--:|");
    let mut rows = vec![];
    for (mbit, rtt) in [(50.0, 40), (20.0, 20), (20.0, 80), (50.0, 100), (10.0, 40)] {
        for queue in [30, 100, 300] {
            for rate in [Rate::Steady, Rate::Swing(1000)] {
                for other in [
                    Other::Cubic,
                    Other::Reno,
                    Other::Ours,
                    Other::Twin(0),
                    Other::Twin(3),
                ] {
                    let link = Link {
                        rate: Some(mbit / 8.0 * 1e6),
                        queue: queue * MS,
                        ..Link::clean(rtt * MS / 2)
                    };
                    let name = format!("| {mbit} | {rtt} | {queue} | {rate:?} | {other:?} |");
                    rows.push((name, (link, rate, other)));
                }
            }
        }
    }
    print_rows(&rows, |name, &(link, rate, other)| {
        let [bulk, median, worst, theirs, less] = mean_beside_bulk(link, rate, other, true);
        format!("{name} {bulk:.1} | {theirs:.1} | {median:.1} | {worst:.1} | {less:.1} |")
    });
}

/// A transfer alone on a line whose rate goes through `parts` of the usual one, each for
/// `every` ms: how much of what the line could carry arrived, in percent.
fn over_changes(link: Link, parts: &[f64], every: u32, seed: u64) -> f64 {
    let bulk = ChannelConfig::reliable(1).window(2048).queue_bytes(4 << 20);
    let mut net = Net::new(&[bulk], link, seed);
    let got = |net: &Net| net.inbox[1].iter().map(|m| m.len).sum::<usize>() as f64;
    let (mut i, mut could, mut before) = (0, 0.0, 0.0);
    for step in 0..3000 {
        while net.send(0, 1, &numbered(i, 1100)) {
            i += 1;
        }
        let rate = link.rate.unwrap() * parts[(step * 10 / every) as usize % parts.len()];
        net.link.rate = Some(rate);
        if step == 500 {
            before = got(&net);
        }
        if step >= 500 {
            could += rate / 100.0;
        }
        net.run_for(10 * MS);
    }
    (got(&net) - before) / could * 100.0
}
/// It was 32 %, because the window grew by half a packet per round trip.
#[test]
fn a_line_that_recovers_is_used_again() {
    let link = Link {
        rate: Some(6.25e6),
        queue: 300 * MS,
        ..Link::clean(20 * MS)
    };
    let used = over_changes(link, &[0.1, 1.0], 5000, 1);
    assert!(used > 80.0, "{used}");
}
#[test]
#[ignore = "benchmark"]
fn report_changes() {
    let patterns: [(&str, &[f64], u32); 5] = [
        ("steady", &[1.0], 1000),
        ("1, 1/2, 1, 3/2 for 0.1 s", &[1.0, 0.5, 1.0, 1.5], 100),
        ("1, 1/2, 1, 3/2 for 1 s", &[1.0, 0.5, 1.0, 1.5], 1000),
        ("1/4, 1 for 3 s", &[0.25, 1.0], 3000),
        ("1/10, 1 for 5 s", &[0.1, 1.0], 5000),
    ];
    println!("| Mbit/s | RTT ms | jitter ms | loss % | queue ms | rate | used % |");
    println!("|--:|--:|--:|--:|--:|---|--:|");
    let row = |(rate, rtt): (f64, u32), (jitter, loss, queue): (u32, f64, u32), pattern| {
        let (name, parts, every): (&str, &[f64], u32) = pattern;
        let link = Link {
            rate: Some(rate / 8.0 * 1e6),
            queue: queue * MS,
            jitter: jitter * MS,
            loss: Loss::Random(loss),
            ..Link::clean(rtt * MS / 2)
        };
        let runs = [1, 2, 3, 4, 5].map(|seed| over_changes(link, parts, every, seed));
        let used = runs.iter().sum::<f64>() / 5.0;
        format!("| {rate} | {rtt} | {jitter} | {loss} | {queue} | {name} | {used:.1} |")
    };
    std::thread::scope(|s| {
        let mut threads = vec![];
        for line in [(5.0, 40), (20.0, 20), (50.0, 40), (100.0, 10), (50.0, 150)] {
            for trouble in [
                (0, 0.0, 300),
                (10, 0.0, 300),
                (0, 1.0, 300),
                (0, 0.0, 30),
                (0, 0.0, 5),
            ] {
                for pattern in patterns {
                    threads.push(s.spawn(move || row(line, trouble, pattern)));
                }
            }
        }
        for t in threads {
            println!("{}", t.join().unwrap());
        }
    });
}

/// A transfer and a small message every 10 ms on a line that drops to `part` of its rate:
/// for how many ms after that the small ones are more than 40 ms late, the latest, and how
/// much of the line the transfer used in the 5 s after, in percent.
fn after_a_drop(link: Link, part: f64, seed: u64) -> [f64; 3] {
    let channels = [
        ChannelConfig::reliable(1).window(2048).queue_bytes(4 << 20),
        ChannelConfig::unordered(2).priority(0),
    ];
    let mut net = Net::new(&channels, link, seed);
    let (mut i, mut sent, mut before) = (0, vec![], 0);
    let got = |net: &Net| -> usize {
        let bulk = net.inbox[1].iter().filter(|m| m.channel == 1);
        bulk.map(|m| m.len).sum()
    };
    for step in 0..1000 {
        while net.send(0, 1, &numbered(i, 1100)) {
            i += 1;
        }
        if step == 500 {
            net.link.rate = link.rate.map(|r| r * part);
            before = got(&net);
        }
        net.send(0, 2, &numbered(step, 40));
        sent.push(net.now);
        net.run_for(10 * MS);
    }
    let could = link.rate.unwrap() * part * 5.0;
    let used = (got(&net) - before) as f64 / could * 100.0;
    let (mut until, mut latest) = (0.0, 0.0f64);
    for m in &net.inbox[1] {
        if m.channel != 2 || m.number < 500 {
            continue;
        }
        let took = m.at.saturating_duration_since(sent[m.number as usize]);
        let late = took.saturating_sub(link.delay).as_secs_f64() * 1e3;
        latest = latest.max(late);
        if late > 40.0 {
            until = f64::max(until, f64::from(m.number - 500) * 10.0);
        }
    }
    [until, latest, used]
}
/// It was 4.5 s: a round lasts as long as the queue, and steering waited for its end.
#[test]
fn messages_are_soon_in_time_again_after_a_drop() {
    let link = Link {
        rate: Some(6.25e6),
        queue: 100 * MS,
        ..Link::clean(20 * MS)
    };
    let [until, _, used] = after_a_drop(link, 0.2, 1);
    assert!(until < 1000.0 && used > 90.0, "{until} {used}");
}
#[test]
#[ignore = "benchmark"]
fn report_drops() {
    println!("| Mbit/s | RTT ms | queue ms | drops to | late for ms | latest ms | used % |");
    println!("|--:|--:|--:|--:|--:|--:|--:|");
    let row = |(rate, rtt): (f64, u32), queue: u32, part: f64| {
        let link = Link {
            rate: Some(rate / 8.0 * 1e6),
            queue: queue * MS,
            ..Link::clean(rtt * MS / 2)
        };
        let runs = [1, 2, 3, 4, 5].map(|seed| after_a_drop(link, part, seed));
        let [until, latest, used] = [0, 1, 2].map(|i| runs.iter().map(|r| r[i]).sum::<f64>() / 5.0);
        let to = rate * part;
        format!("| {rate} | {rtt} | {queue} | {to} | {until:.0} | {latest:.0} | {used:.0} |")
    };
    std::thread::scope(|s| {
        let mut threads = vec![];
        for line in [(5.0, 40), (20.0, 20), (50.0, 40), (100.0, 10), (50.0, 150)] {
            for queue in [100, 300, 1000] {
                for part in [0.5, 0.2, 0.1] {
                    threads.push(s.spawn(move || row(line, queue, part)));
                }
            }
        }
        for t in threads {
            println!("{}", t.join().unwrap());
        }
    });
}

/// The first packet that gets through after an outage brings everything along that was lost in it.
#[test]
fn what_was_lost_in_an_outage_goes_along() {
    let link = Link {
        delay: 20 * MS,
        loss: Loss::Outage(10.0, 20 * MS),
        ..Link::clean(Duration::ZERO)
    };
    let mut beyond = Flow::default();
    for seed in 1..=10 {
        beyond.add(game(link, seed * 1009, Duration::from_secs(60), false).beyond);
    }
    let waits = beyond.delays.iter().map(|d| d.as_secs_f64() * 1e3);
    let mean = waits.sum::<f64>() / beyond.delays.len() as f64;
    // It was 1.7 ms when each lost event waited for its own probe.
    assert!(mean < 1.5, "{mean}");
}

/// How long events wait beyond the end of an outage, which nobody can beat.
#[test]
#[ignore = "benchmark"]
fn report_outages() {
    println!(
        "| traffic | outages ms | RTT ms | event p99 | ideal | beyond, mean | p99 | p99.9 ms | packets/s | back/s | wire/payload |"
    );
    println!("|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|");
    let mut rows = vec![];
    for voice in [false, true] {
        for outage in [20, 80, 300] {
            for rtt in [10, 40, 100] {
                let link = Link {
                    delay: rtt * MS / 2,
                    loss: Loss::Outage(10.0, outage * MS),
                    ..Link::clean(Duration::ZERO)
                };
                rows.push((format!("{outage}"), (voice, rtt, link)));
            }
        }
    }
    const SEEDS: u64 = 20;
    print_rows(&rows, |outage, (voice, rtt, link)| {
        let mut all = [Flow::default(), Flow::default(), Flow::default()];
        let (mut wire, mut payload, mut packets) = (0, 0, [0; 2]);
        for seed in 1..=SEEDS {
            let g = game(*link, seed * 1009, seconds(), *voice);
            for (all, one) in all.iter_mut().zip([g.event, g.ideal, g.beyond]) {
                all.add(one);
            }
            (wire, payload) = (wire + g.wire, payload + g.payload);
            packets = [0, 1].map(|i| packets[i] + g.packets[i]);
        }
        let [event, ideal, beyond] = &mut all;
        let waits = beyond.delays.iter().map(|d| d.as_secs_f64() * 1e3);
        let mean = waits.sum::<f64>() / beyond.delays.len() as f64;
        let rate = packets.map(|p| p as f64 / SEEDS as f64 / seconds().as_secs_f64());
        let name = if *voice { "voice and events" } else { "events" };
        format!(
            "| {name} | {outage} | {rtt} | {:.0} | {:.0} | {:.2} | {:.0} | {:.0} | {:.0} | {:.0} | {:.2} |",
            event.percentile(0.99),
            ideal.percentile(0.99),
            mean,
            beyond.percentile(0.99),
            beyond.percentile(0.999),
            rate[0],
            rate[1],
            wire as f64 / payload as f64
        )
    });
}
#[test]
#[ignore = "trace"]
fn trace_held_up() {
    for hold in [[0, 0], [5, 25]] {
        for (small, rtt) in [(true, 50), (false, 50)] {
            let link = Link {
                rate: Some(2.5e6),
                queue: 50 * MS,
                hold: hold.map(|h| h * MS),
                ..Link::clean(rtt * MS / 2)
            };
            for seed in 1..=3 {
                let channels = [
                    ChannelConfig::reliable(1).window(2048).queue_bytes(4 << 20),
                    ChannelConfig::reliable(2).priority(0),
                ];
                let mut net = Net::new(&channels, link, seed);
                net.conn(0).recovery.trace = (hold[1] > 0 && seed == 1).then_some(net.start);
                let (mut i, mut n) = (0, 0);
                let (mut window, mut srtt, mut min) = (0.0, 0.0, 0.0);
                for step in 0..2000u32 {
                    while net.send(0, 1, &numbered(i, 1100)) {
                        i += 1;
                    }
                    if small && step % 2 == 0 {
                        net.send(0, 2, &numbered(step, 40));
                    }
                    net.run_for(10 * MS);
                    if step == 200 {
                        net.inbox[1].clear();
                    }
                    if step > 200 {
                        let r = &net.conn(0).recovery;
                        n += 1;
                        window += r.window() as f64;
                        srtt += r.rtt().unwrap().as_secs_f64() * 1e3;
                        min += r.min_rtt().unwrap().as_secs_f64() * 1e3;
                    }
                }
                let bytes: usize = net.inbox[1].iter().map(|m| m.len).sum();
                let n = f64::from(n);
                let over = net.overflowed[0];
                let r = &net.conn(0).recovery;
                println!(
                    "hold {hold:?} small {small} seed {seed}: {:.1} Mbit/s, window {:.0} kB, srtt {:.1} min {:.1} ms, lost {} overflowed {over}, why {:?}",
                    bytes as f64 * 8e-6 / 17.99,
                    window / n / 1e3,
                    srtt / n,
                    min / n,
                    r.lost,
                    r.why
                );
            }
        }
    }
}
/// A transfer on lines that hand packets on only at certain moments, beside small messages and
/// alone.
#[test]
#[ignore = "benchmark"]
fn report_held_up() {
    println!("| Mbit/s | RTT ms | held ms | queue ms | loss % | bulk Mbit/s | median ms | 99 % ms | alone Mbit/s |");
    println!("|--:|--:|--:|--:|--:|--:|--:|--:|--:|");
    let mut rows = vec![];
    for (mbit, rtt) in [(5.0, 40), (20.0, 20), (20.0, 50), (50.0, 50), (100.0, 20), (20.0, 150)] {
        for (hold, queue, loss) in [
            ([5, 25], 50, 0.0),
            ([5, 25], 300, 0.0),
            ([5, 25], 50, 1.0),
            ([10, 10], 50, 0.0),
            ([2, 10], 50, 0.0),
            ([20, 60], 100, 0.0),
        ] {
            let link = Link {
                rate: Some(mbit / 8.0 * 1e6),
                queue: queue * MS,
                hold: hold.map(|h| h * MS),
                loss: Loss::Random(loss),
                ..Link::clean(rtt * MS / 2)
            };
            let name = format!("| {mbit} | {rtt} | {}-{} | {queue} | {loss} |", hold[0], hold[1]);
            rows.push((name, link));
        }
    }
    print_rows(&rows, |name, &link| {
        let [bulk, median, worst, ..] = mean_beside_bulk(link, Rate::Steady, Other::Nobody, false);
        let seeds = 1..=5;
        let alone: f64 = seeds.map(|s| over_changes(link, &[1.0], 1000, s)).sum();
        let alone = alone / 5.0 / 100.0 * link.rate.unwrap() * 8e-6;
        format!("{name} {bulk:.1} | {median:.1} | {worst:.1} | {alone:.1} |")
    });
}
