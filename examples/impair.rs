//! Mixed traffic through an impaired loopback path: Velark against plain Quinn
//! datagrams and, with `--udp`, raw UDP. See docs/impairment.md.
#[path = "../tests/common/mod.rs"]
mod common;
#[path = "support/link.rs"]
mod link;
#[path = "support/load.rs"]
mod load;
#[path = "support/relay.rs"]
mod relay;

use common::identity;
use link::{Counts, Impairment, Rng, derive};
use load::{Ranks, Row, STREAMS, Sample, Score};
use relay::Relay;
use std::{cell::RefCell, time::Duration};
use tokio::{net::UdpSocket, time::Instant};
use velark::{
    profile::Map,
    queue::{Admission, Pacer, Pending, Policy, Queue},
    session::{Decoder, Sender},
    tls::Error,
    transport::{Client, Listener, PeerAllowlist},
    wire::{Frame, HEADER, MAX_PAYLOAD},
};

/// Velark's pacer is fixed above the offered load and never tuned to a scenario.
const PACE: u64 = 250_000;
const BURST: u32 = 16 * 1024;
const QUEUE_SLOTS: usize = 128;
const QUEUE_BYTES: usize = 128 * 1024;
const DRAIN: Duration = Duration::from_millis(500);

const fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

struct Scenario {
    name: &'static str,
    up: Impairment,
    down: Impairment,
}

/// Synthetic parameters chosen to stress different things. They are not
/// measurements of any real network.
fn scenarios() -> [Scenario; 4] {
    let clean = Impairment {
        delay: ms(5),
        rate: 12_500_000,
        queue: 256 * 1024,
        ..Impairment::NONE
    };
    let wifi = Impairment {
        delay: ms(8),
        jitter: ms(30),
        jitter_period: ms(60),
        loss: 0.005,
        reorder: 0.01,
        reorder_delay: ms(15),
        rate: 2_500_000,
        queue: 128 * 1024,
        ..Impairment::NONE
    };
    let mobile = Impairment {
        delay: ms(40),
        jitter: ms(30),
        jitter_period: ms(100),
        loss: 0.01,
        burst_enter: 0.005,
        burst_exit: 0.25,
        burst_loss: 0.5,
        reorder: 0.005,
        reorder_delay: ms(20),
        rate: 625_000,
        queue: 96 * 1024,
    };
    let narrow = Impairment {
        delay: ms(20),
        rate: 125_000,
        queue: 32 * 1024,
        ..Impairment::NONE
    };
    let wide = Impairment {
        rate: 1_250_000,
        queue: 128 * 1024,
        ..narrow
    };
    let both = |name, set| Scenario {
        name,
        up: set,
        down: set,
    };
    [
        both("clean", clean),
        both("wifi_jitter", wifi),
        both("lossy_mobile", mobile),
        Scenario {
            name: "constrained_uplink",
            up: narrow,
            down: wide,
        },
    ]
}

#[derive(Clone, Copy, Debug)]
enum Transport {
    Velark,
    Quinn,
    Udp,
}
impl Transport {
    fn name(self) -> &'static str {
        match self {
            Self::Velark => "velark",
            Self::Quinn => "quinn",
            Self::Udp => "udp",
        }
    }
}

/// Samples dropped by Velark's own queue before the transport saw them.
#[derive(Default)]
struct Local {
    expired: usize,
    replaced: usize,
    full: usize,
}

struct Outcome {
    rows: [Row; 4],
    up: Counts,
    /// Datagrams sent by the client that the relay never read.
    unseen: u64,
    local: Local,
    send_errors: u64,
}

/// The application side shared by the transports: produce each sample when due.
struct Source<'a> {
    start: Instant,
    samples: &'a [Sample],
    next: usize,
    score: &'a RefCell<Score>,
}
impl Source<'_> {
    fn due(&mut self) -> Option<Sample> {
        let s = *self.samples.get(self.next)?;
        let elapsed = self.start.elapsed();
        if s.at > elapsed {
            return None;
        }
        self.next += 1;
        self.score.borrow_mut().sent(s, elapsed);
        Some(s)
    }
    fn next_at(&self) -> Option<Instant> {
        self.samples.get(self.next).map(|s| self.start + s.at)
    }
}

async fn send_velark(
    conn: quinn::Connection,
    mut source: Source<'_>,
) -> Result<(Local, u64), Error> {
    let mut tx = Sender::new(conn.clone());
    let mut local = Local::default();
    let mut queue = Queue::new(QUEUE_SLOTS, QUEUE_BYTES);
    assert!(queue.reserve_interactive(16, 4096));
    let mut pacer =
        Pacer::for_datagrams(PACE, BURST, std::time::Instant::now()).ok_or("invalid pacer")?;
    loop {
        while let Some(s) = source.due() {
            let spec = &STREAMS[s.stream];
            let now = std::time::Instant::now();
            for part in load::fragments(s.stream, s.id) {
                let item: Pending = spec
                    .profile
                    .packet(spec.channel, &part, now)
                    .ok_or("invalid sample")?;
                match queue.push(item, now) {
                    Admission::Queued => {}
                    Admission::Replaced => local.replaced += 1,
                    Admission::Full => local.full += 1,
                    Admission::Expired => local.expired += 1,
                }
            }
        }
        local.expired += queue.expire(std::time::Instant::now());
        // Flush only while Quinn can take a datagram without making the
        // producer wait; the backlog then stays in the priority queue.
        while conn.datagram_send_buffer_space() >= MAX_PAYLOAD + HEADER {
            let tick = tx
                .flush(&mut queue, Policy::Priority, &mut pacer, 1)
                .await?;
            local.expired += tick.expired;
            if tick.sent == 0 && tick.expired == 0 {
                break;
            }
        }
        let now = std::time::Instant::now();
        let pending = queue.wake_after(now, Policy::Priority, &mut pacer);
        let mut wake = source.next_at();
        if let Some(wait) = pending {
            // A full Quinn buffer has no wakeup of its own, so poll it.
            let retry = Instant::now() + wait.max(ms(1));
            wake = Some(wake.map_or(retry, |w| w.min(retry)));
        }
        let Some(wake) = wake else { break };
        tokio::time::sleep_until(wake).await;
    }
    Ok((local, 0))
}

/// `send` hands one payload to the transport without waiting for capacity.
async fn send_plain(
    mut source: Source<'_>,
    mut send: impl FnMut(Vec<u8>) -> bool,
) -> Result<(Local, u64), Error> {
    let mut errors = 0;
    loop {
        while let Some(s) = source.due() {
            for part in load::fragments(s.stream, s.id) {
                errors += u64::from(!send(part));
            }
        }
        let Some(wake) = source.next_at() else { break };
        tokio::time::sleep_until(wake).await;
    }
    Ok((Local::default(), errors))
}

async fn connect(
    scenario: &Scenario,
    seed: u64,
) -> Result<
    (
        Relay,
        quinn::Connection,
        quinn::Connection,
        Client,
        Listener,
    ),
    Error,
> {
    let addr = "127.0.0.1:0".parse()?;
    let (a, b) = (identity(), identity());
    let (ac, bc) = (a.chain.clone(), b.chain.clone());
    let client = Client::bind_pinned(addr, a, bc.clone(), PeerAllowlist::new(bc))?;
    let server = Listener::bind_pinned(addr, b, ac.clone(), PeerAllowlist::new(ac))?;
    // The handshake sees only propagation delay; impairment starts afterwards.
    let delay = |set: Impairment| Impairment {
        delay: set.delay,
        ..Impairment::NONE
    };
    let relay = Relay::start(
        server.local_addr()?,
        delay(scenario.up),
        delay(scenario.down),
        seed,
    )
    .await?;
    let (a, b) = tokio::try_join!(client.connect(relay.addr(), "localhost"), server.accept())?;
    Ok((relay, a, b, client, server))
}

async fn run(
    transport: Transport,
    scenario: &Scenario,
    seed: u64,
    length: Duration,
) -> Result<Outcome, Error> {
    let samples = load::schedule(length);
    let score = RefCell::new(Score::new(&samples));
    let source = |start| Source {
        start,
        samples: &samples,
        next: 0,
        score: &score,
    };
    let (up, unseen, local, send_errors) = match transport {
        Transport::Udp => {
            let server = UdpSocket::bind("127.0.0.1:0").await?;
            let relay =
                Relay::start(server.local_addr()?, scenario.up, scenario.down, seed).await?;
            let client = UdpSocket::bind("127.0.0.1:0").await?;
            client.connect(relay.addr()).await?;
            // Readiness is unknown until polled; `try_send` would fail at first.
            client.writable().await?;
            let start = Instant::now();
            let mut sent = 0u64;
            let receive = async {
                let mut buf = [0; 2048];
                let end = start + length + DRAIN;
                while let Ok(Ok(len)) = tokio::time::timeout_at(end, server.recv(&mut buf)).await {
                    score.borrow_mut().arrive(&buf[..len], start.elapsed());
                }
            };
            let send = send_plain(source(start), |part| {
                let ok = client.try_send(&part).is_ok();
                sent += u64::from(ok);
                ok
            });
            let (result, ()) = tokio::join!(send, receive);
            let (local, errors) = result?;
            let up = relay.counts()[0];
            (up, sent.saturating_sub(up.offered), local, errors)
        }
        Transport::Velark | Transport::Quinn => {
            let (relay, a, b, _client, _server) = connect(scenario, seed).await?;
            relay.reset(scenario.up, scenario.down, seed);
            let before = a.stats().udp_tx.datagrams;
            let start = Instant::now();
            let mut decoder = Decoder::default();
            let mut map = Map::default();
            for s in &STREAMS {
                map.set(s.channel, Some(s.profile));
            }
            let velark = matches!(transport, Transport::Velark);
            let receive = async {
                let end = start + length + DRAIN;
                while let Ok(Ok(raw)) = tokio::time::timeout_at(end, b.read_datagram()).await {
                    let now = start.elapsed();
                    if !velark {
                        score.borrow_mut().arrive(&raw, now);
                        continue;
                    }
                    match decoder.checked(raw.clone(), &map) {
                        Ok(Some(m)) => score.borrow_mut().arrive(&m.payload, now),
                        // Stale datagrams still arrived; the scoreboard marks them.
                        Ok(None) => {
                            if let Ok(frame) = Frame::parse(&raw) {
                                score.borrow_mut().arrive(frame.payload, now);
                            }
                        }
                        Err(_) => {}
                    }
                }
            };
            let send = async {
                if velark {
                    send_velark(a.clone(), source(start)).await
                } else {
                    send_plain(source(start), |part| a.send_datagram(part.into()).is_ok()).await
                }
            };
            let (result, ()) = tokio::join!(send, receive);
            let (local, errors) = result?;
            if let Some(reason) = a.close_reason() {
                return Err(format!("connection lost during the run: {reason}").into());
            }
            let sent = a.stats().udp_tx.datagrams.saturating_sub(before);
            let up = relay.counts()[0];
            a.close(0u32.into(), b"done");
            (up, sent.saturating_sub(up.offered), local, errors)
        }
    };
    let score = score.into_inner();
    Ok(Outcome {
        rows: std::array::from_fn(|i| score.row(i)),
        up,
        unseen,
        local,
        send_errors,
    })
}

struct Options {
    seed: u64,
    length: Duration,
    only: Option<String>,
    udp: bool,
}
fn options(args: impl Iterator<Item = String>) -> Result<Options, Error> {
    let mut o = Options {
        seed: 1,
        length: Duration::from_secs(6),
        only: None,
        udp: false,
    };
    let mut args = args;
    while let Some(arg) = args.next() {
        let mut value = || args.next().ok_or(format!("{arg} needs a value"));
        match arg.as_str() {
            "--quick" => o.length = ms(500),
            "--udp" => o.udp = true,
            "--seed" => o.seed = value()?.parse()?,
            "--seconds" => {
                let s: u64 = value()?.parse()?;
                if !(1..=600).contains(&s) {
                    return Err("--seconds must be between 1 and 600".into());
                }
                o.length = Duration::from_secs(s);
            }
            "--scenario" => {
                let name = value()?;
                if scenarios().iter().all(|s| s.name != name) {
                    return Err(format!("unknown scenario {name}").into());
                }
                o.only = Some(name);
            }
            _ => return Err(format!("unknown argument {arg}").into()),
        }
    }
    Ok(o)
}

/// Fisher-Yates over the transports, decided by the seed alone.
fn order(udp: bool, seed: u64) -> Vec<Transport> {
    let mut all = vec![Transport::Velark, Transport::Quinn];
    if udp {
        all.push(Transport::Udp);
    }
    let mut rng = Rng::new(seed);
    for i in (1..all.len()).rev() {
        all.swap(i, (rng.next_u64() % (i as u64 + 1)) as usize);
    }
    all
}

fn millis(ranks: Ranks) -> String {
    ranks
        .map(|r| r.map_or("miss".into(), |d| format!("{:.2}", d.as_secs_f64() * 1e3)))
        .join(",")
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let o = options(std::env::args().skip(1))?;
    println!("# synthetic impairment on one host; not a measurement of any network");
    println!("# the seed repeats impairment decisions and run order, not timing");
    println!(
        "# seed={} seconds={} drain_ms={} pace_bytes_per_s={PACE} burst={BURST} queue_slots={QUEUE_SLOTS} queue_bytes={QUEUE_BYTES}",
        o.seed,
        o.length.as_secs_f64(),
        DRAIN.as_millis()
    );
    for s in &STREAMS {
        println!(
            "# stream {}: period_us={} bytes={} keyframe_bytes={} deadline_ms={} velark_lifetime_ms={}",
            s.name,
            s.period.as_micros(),
            s.size(1),
            s.size(0),
            s.deadline.as_millis(),
            s.profile.lifetime.as_millis()
        );
    }
    println!(
        "scenario,transport,order,stream,offered,delivered,useful,useful_pct,superseded,p50_ms,p95_ms,p99_ms,delivered_p50_ms,delivered_p95_ms,delivered_p99_ms"
    );
    let mut links = Vec::new();
    for (index, scenario) in scenarios().iter().enumerate() {
        if o.only.as_ref().is_some_and(|name| name != scenario.name) {
            continue;
        }
        let seed = derive(o.seed, index as u64);
        eprintln!(
            "{}: up {:?} down {:?}",
            scenario.name, scenario.up, scenario.down
        );
        for (position, transport) in order(o.udp, seed).into_iter().enumerate() {
            let limit = o.length + Duration::from_secs(20);
            // Every transport meets the same seeded decisions.
            let out = tokio::time::timeout(limit, run(transport, scenario, seed, o.length))
                .await
                .map_err(|_| format!("{} {} timed out", scenario.name, transport.name()))??;
            let label = format!("{},{},{position}", scenario.name, transport.name());
            for (s, row) in STREAMS.iter().zip(&out.rows) {
                println!(
                    "{label},{},{},{},{},{:.1},{},{},{}",
                    s.name,
                    row.offered,
                    row.delivered,
                    row.useful,
                    100.0 * row.useful as f64 / row.offered as f64,
                    row.superseded,
                    millis(row.all),
                    millis(row.got)
                );
            }
            let c = out.up;
            links.push(format!(
                "{label},{},{},{},{},{},{},{},{},{},{},{}",
                c.offered,
                c.offered_bytes,
                c.random_loss,
                c.burst_loss,
                c.queue_drop,
                c.overflow,
                out.unseen,
                out.local.expired,
                out.local.replaced,
                out.local.full,
                out.send_errors
            ));
        }
    }
    println!();
    println!(
        "scenario,transport,order,up_datagrams,up_bytes,random_loss,burst_loss,queue_drop,relay_overflow,unseen_by_relay,local_expired,local_replaced,local_full,send_errors"
    );
    for line in links {
        println!("{line}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &str) -> Result<Options, Error> {
        options(args.split_whitespace().map(String::from))
    }

    #[test]
    fn arguments_are_validated() {
        let o = parse("--quick --udp --seed 9 --scenario clean").unwrap();
        assert_eq!((o.seed, o.length, o.udp), (9, ms(500), true));
        assert_eq!(o.only.as_deref(), Some("clean"));
        for bad in [
            "--seed",
            "--seed x",
            "--seconds 0",
            "--seconds 601",
            "--scenario lte",
            "--fast",
        ] {
            assert!(parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_seed_decides_the_run_order() {
        let names = |seed| {
            order(true, seed)
                .iter()
                .map(|t| t.name())
                .collect::<Vec<_>>()
        };
        assert_eq!(names(4), names(4));
        let first: std::collections::HashSet<_> = (0..64).map(|seed| names(seed)[0]).collect();
        assert_eq!(first.len(), 3);
        assert_eq!(order(false, 4).len(), 2);
    }

    #[test]
    fn scenarios_are_valid_and_uniquely_named() {
        let mut names = std::collections::HashSet::new();
        for s in scenarios() {
            link::Link::new(s.up, 1, Duration::ZERO);
            link::Link::new(s.down, 1, Duration::ZERO);
            assert!(names.insert(s.name));
        }
    }
}
