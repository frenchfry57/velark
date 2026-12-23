//! Validates the impairment relay and scoreboard used by examples/impair.rs.
mod common;
#[path = "../examples/support/link.rs"]
mod link;
#[path = "../examples/support/load.rs"]
mod load;
#[path = "../examples/support/relay.rs"]
mod relay;

use common::identity;
use link::{Counts, Fate, Impairment, Link, MAX_HELD, MAX_HELD_BYTES, OVERHEAD, Pipe};
use load::{FRAGMENT, PREFIX, STREAMS, Score, fragments, schedule};
use relay::Relay;
use std::{collections::HashSet, time::Duration};
use tokio::{net::UdpSocket, time::Instant};
use velark::{
    session::{Event, split},
    transport::{Client, Listener, PeerAllowlist},
    wire::Mode,
};

const fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}
const fn us(n: u64) -> Duration {
    Duration::from_micros(n)
}

/// Offer `n` datagrams of `len` bytes, one every `gap`.
fn feed(set: Impairment, seed: u64, n: u32, len: usize, gap: Duration) -> (Vec<Fate>, Counts) {
    let mut link = Link::new(set, seed, Duration::ZERO);
    let fates = (0..n).map(|i| link.offer(len, gap * i)).collect();
    (fates, link.counts)
}

fn noisy() -> Impairment {
    Impairment {
        delay: ms(20),
        jitter: ms(10),
        loss: 0.05,
        burst_enter: 0.01,
        burst_exit: 0.2,
        burst_loss: 0.6,
        reorder: 0.02,
        reorder_delay: ms(15),
        ..Impairment::NONE
    }
}

#[test]
fn a_seed_fixes_every_decision() {
    let run = |seed| feed(noisy(), seed, 5000, 200, ms(1)).0;
    assert_eq!(run(7), run(7));
    assert_ne!(run(7), run(8));
}

#[test]
fn loss_and_reorder_follow_the_packet_index_not_the_clock() {
    let outcome = |gap, len| {
        let set = Impairment {
            rate: 1_000_000,
            queue: 1 << 20,
            ..noisy()
        };
        let (fates, counts) = feed(set, 3, 5000, len, gap);
        assert_eq!(counts.queue_drop, 0);
        (
            fates.iter().map(|f| *f == Fate::Lost).collect::<Vec<_>>(),
            counts.held_back,
        )
    };
    assert_eq!(outcome(ms(1), 100), outcome(ms(9), 700));
}

/// Losses are Bernoulli trials, so the standard deviation of the observed
/// fraction is sqrt(p(1-p)/n). Five of them make a false failure negligible.
fn assert_fraction(hits: u64, n: u32, p: f64) {
    let observed = hits as f64 / f64::from(n);
    let bound = 5.0 * (p * (1.0 - p) / f64::from(n)).sqrt();
    assert!(
        (observed - p).abs() < bound,
        "{observed} not within {bound} of {p}"
    );
}

#[test]
fn independent_loss_and_reorder_match_their_probabilities() {
    let n = 100_000;
    for p in [0.01, 0.2] {
        let set = Impairment {
            loss: p,
            ..Impairment::NONE
        };
        assert_fraction(feed(set, 11, n, 100, ms(1)).1.random_loss, n, p);
        let set = Impairment {
            reorder: p,
            reorder_delay: ms(5),
            ..Impairment::NONE
        };
        assert_fraction(feed(set, 11, n, 100, ms(1)).1.held_back, n, p);
    }
    let all = Impairment {
        loss: 1.0,
        ..Impairment::NONE
    };
    assert_eq!(feed(all, 1, 100, 1, ms(1)).1.random_loss, 100);
}

#[test]
fn burst_loss_has_the_configured_rate_and_length() {
    let (enter, exit) = (0.02, 0.25);
    let set = Impairment {
        burst_enter: enter,
        burst_exit: exit,
        burst_loss: 1.0,
        ..Impairment::NONE
    };
    let n = 400_000;
    let (fates, counts) = feed(set, 5, n, 100, ms(1));
    let stationary = enter / (enter + exit);
    let observed = counts.burst_loss as f64 / f64::from(n);
    // Successive states are correlated with coefficient r = 1 - enter - exit,
    // which widens the variance by (1+r)/(1-r), here about 6.4.
    let r = 1.0 - enter - exit;
    let sd = (stationary * (1.0 - stationary) / f64::from(n) * (1.0 + r) / (1.0 - r)).sqrt();
    assert!((observed - stationary).abs() < 5.0 * sd, "{observed}");
    let bursts = fates
        .split(|f| *f != Fate::Lost)
        .filter(|run| !run.is_empty())
        .count();
    // Burst lengths are geometric with mean 1/exit = 4. About 7,400 bursts give
    // a standard error near 0.04.
    let mean = counts.burst_loss as f64 / bursts as f64;
    assert!((mean - 1.0 / exit).abs() < 0.2, "{mean}");
}

#[test]
fn delay_and_jitter_stay_in_range_and_keep_order() {
    let set = Impairment {
        delay: ms(30),
        jitter: ms(20),
        jitter_period: ms(40),
        ..Impairment::NONE
    };
    // 100 s of traffic crosses 2,500 jitter anchors.
    let (fates, _) = feed(set, 9, 100_000, 100, ms(1));
    let mut last = Duration::ZERO;
    let mut total = Duration::ZERO;
    let (mut low, mut high) = (Duration::MAX, Duration::ZERO);
    for (i, fate) in fates.iter().enumerate() {
        let Fate::Deliver(at) = *fate else {
            panic!("no loss configured")
        };
        assert!(at >= last, "jitter reordered packet {i}");
        last = at;
        let delay = at - ms(1) * i as u32;
        assert!(delay >= ms(30) && delay <= ms(50), "{delay:?}");
        low = low.min(delay);
        high = high.max(delay);
        total += delay;
    }
    // Anchors are uniform, so the mean extra delay is half the jitter.
    let mean = total / 100_000;
    assert!(mean.abs_diff(ms(40)) < ms(1), "{mean:?}");
    assert!(low < ms(31) && high > ms(49), "{low:?} {high:?}");
}

#[test]
fn a_held_back_packet_is_overtaken_and_others_are_not() {
    let set = Impairment {
        delay: ms(10),
        reorder: 0.05,
        reorder_delay: ms(5),
        ..Impairment::NONE
    };
    let (fates, counts) = feed(set, 2, 10_000, 100, ms(1));
    let times: Vec<_> = fates
        .iter()
        .map(|f| match f {
            Fate::Deliver(at) => *at,
            _ => panic!("no loss configured"),
        })
        .collect();
    let mut earliest_later = Duration::MAX;
    let mut overtaken = 0;
    for at in times.iter().rev() {
        overtaken += u64::from(*at > earliest_later);
        earliest_later = earliest_later.min(*at);
    }
    assert!(counts.held_back > 0);
    // Only the last packet, if held back, has nothing to overtake it.
    assert!(overtaken == counts.held_back || overtaken + 1 == counts.held_back);
}

#[test]
fn the_cap_sets_throughput_and_the_queue_drops_the_tail() {
    let set = Impairment {
        rate: 100_000,
        queue: 10_000,
        ..Impairment::NONE
    };
    // 500 B + 28 B every 1 ms is 5.28 times the capacity, for ten seconds.
    let mut link = Link::new(set, 1, Duration::ZERO);
    let mut delivered = 0usize;
    let mut last = Duration::ZERO;
    for i in 0..10_000 {
        let now = ms(1) * i;
        if let Fate::Deliver(at) = link.offer(500, now) {
            delivered += 500 + OVERHEAD;
            // A full queue of 10,000 B takes 100 ms to drain.
            assert!(at - now <= ms(100), "{:?}", at - now);
            last = at;
        }
        assert!(link.backlog() <= set.queue);
    }
    let rate = delivered as f64 / last.as_secs_f64();
    assert!((rate - 100_000.0).abs() < 1_000.0, "{rate}");
    assert!(link.counts.queue_drop > 8_000);
    // Below capacity nothing queues: each packet takes its own serialization time.
    let (fates, counts) = feed(set, 1, 1000, 500, ms(10));
    assert_eq!(counts.queue_drop, 0);
    assert_eq!(fates[999], Fate::Deliver(ms(9990) + us(5280)));
    // A datagram larger than the whole queue never fits.
    assert_eq!(feed(set, 1, 1, 10_000, ms(1)).0, [Fate::QueueFull]);
}

#[test]
fn the_delay_line_is_bounded_in_datagrams_and_bytes() {
    let slow = Impairment {
        delay: Duration::from_secs(3600),
        ..Impairment::NONE
    };
    let mut pipe = Pipe::new(slow, 1);
    for _ in 0..MAX_HELD + 10 {
        pipe.offer(&[0; 8], Duration::ZERO);
    }
    assert_eq!(pipe.held(), (MAX_HELD, MAX_HELD * 8));
    assert_eq!(pipe.counts().overflow, 10);

    let mut pipe = Pipe::new(slow, 1);
    for _ in 0..100 {
        pipe.offer(&vec![0; 65_507], Duration::ZERO);
    }
    let (count, bytes) = pipe.held();
    assert!(bytes <= MAX_HELD_BYTES);
    assert_eq!(count, MAX_HELD_BYTES / 65_507);
    assert!(pipe.pop_due(ms(1)).is_none());
    assert!(pipe.pop_due(Duration::from_secs(3600)).is_some());
    assert_eq!(pipe.held().0, count - 1);
}

#[test]
fn reset_restarts_decisions_without_overtaking_what_is_in_flight() {
    let slow = Impairment {
        delay: ms(100),
        ..Impairment::NONE
    };
    let mut pipe = Pipe::new(slow, 1);
    pipe.offer(b"first", Duration::ZERO);
    pipe.reset(Impairment::NONE, 2, ms(1));
    assert_eq!(pipe.counts(), Counts::default());
    pipe.offer(b"second", ms(1));
    assert!(pipe.pop_due(ms(99)).is_none());
    assert_eq!(pipe.pop_due(ms(100)).unwrap(), b"first");
    assert_eq!(pipe.pop_due(ms(100)).unwrap(), b"second");
}

/// Real sockets: forwarding is byte-exact, loses what the model says and never
/// releases early. Upper delay bounds depend on the host, so none is asserted.
#[tokio::test]
async fn sockets_see_the_configured_loss_and_delay() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let up = Impairment {
        delay: ms(15),
        loss: 0.2,
        ..Impairment::NONE
    };
    let relay = Relay::start(server.local_addr().unwrap(), up, Impairment::NONE, 4)
        .await
        .unwrap();
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    client.connect(relay.addr()).await.unwrap();
    let mut expected = Link::new(up, relay::seeds(4)[0], Duration::ZERO);
    let mut survivors = 0;
    let mut buf = [0; 2048];
    for i in 0..200u32 {
        let data: Vec<u8> = (0..1 + i).map(|n| (n ^ i) as u8).collect();
        let lost = expected.offer(data.len(), Duration::ZERO) == Fate::Lost;
        let sent = Instant::now();
        client.send(&data).await.unwrap();
        if lost {
            continue;
        }
        survivors += 1;
        // Lost datagrams are skipped, so the next arrival is this one.
        let (len, from) = tokio::time::timeout(Duration::from_secs(5), server.recv_from(&mut buf))
            .await
            .expect("relay forwards")
            .unwrap();
        assert!(sent.elapsed() >= ms(15), "{:?}", sent.elapsed());
        assert_eq!(&buf[..len], data);
        // The reverse direction returns to the client that was first seen.
        server.send_to(&buf[..len], from).await.unwrap();
        let len = client.recv(&mut buf).await.unwrap();
        assert_eq!(&buf[..len], data);
    }
    let [up, down] = relay.counts();
    assert_eq!(up.offered, 200);
    assert_eq!(up.random_loss, 200 - survivors);
    assert_eq!(up.random_loss, expected.counts.random_loss);
    assert_eq!(down.offered, survivors);
    assert_eq!(down.random_loss, 0);
}

#[tokio::test]
async fn only_the_first_sender_is_relayed() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let relay = Relay::start(
        server.local_addr().unwrap(),
        Impairment::NONE,
        Impairment::NONE,
        1,
    )
    .await
    .unwrap();
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let stranger = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    client.send_to(b"a", relay.addr()).await.unwrap();
    stranger.send_to(b"x", relay.addr()).await.unwrap();
    client.send_to(b"b", relay.addr()).await.unwrap();
    let mut buf = [0; 8];
    for expected in [b"a", b"b"] {
        let len = tokio::time::timeout(Duration::from_secs(5), server.recv(&mut buf))
            .await
            .expect("relay forwards")
            .unwrap();
        assert_eq!(&buf[..len], expected);
    }
    assert_eq!(relay.counts()[0].offered, 2);
}

/// The listener retries every unvalidated client, so a session through the
/// relay has passed Retry and token validation against the relay's address.
#[tokio::test]
async fn quic_validates_through_the_relay_and_stays_authenticated() {
    let addr = "127.0.0.1:0".parse().unwrap();
    let (a, b) = (identity(), identity());
    let (ac, bc) = (a.chain.clone(), b.chain.clone());
    let client = Client::bind_pinned(addr, a, bc.clone(), PeerAllowlist::new(bc.clone())).unwrap();
    let server =
        Listener::bind_pinned(addr, b, ac.clone(), PeerAllowlist::new(ac.clone())).unwrap();
    let path = Impairment {
        delay: ms(5),
        jitter: ms(3),
        ..Impairment::NONE
    };
    let relay = Relay::start(server.local_addr().unwrap(), path, path, 1)
        .await
        .unwrap();
    let start = Instant::now();
    let (near, far) =
        tokio::try_join!(client.connect(relay.addr(), "localhost"), server.accept()).unwrap();
    let handshake = relay.counts()[0].offered;
    // Retry costs a second round trip of at least 10 ms before the first.
    assert!(start.elapsed() >= ms(20), "{:?}", start.elapsed());
    assert_eq!(near.remote_address(), relay.addr());
    assert_ne!(far.remote_address(), relay.addr());
    assert_eq!(velark::transport::peer_leaf(&near).unwrap(), bc[0]);
    assert_eq!(velark::transport::peer_leaf(&far).unwrap(), ac[0]);

    // Restarting the counters leaves the session intact.
    relay.reset(Impairment::NONE, Impairment::NONE, 2);
    assert!(handshake >= 2 && relay.counts()[0].offered < handshake);
    let (mut tx, _) = split(near);
    let (_, mut rx) = split(far);
    tx.send(1, Mode::Latest, b"through the relay").unwrap();
    let event = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("delivered")
        .unwrap();
    let Event::Data(message) = event else {
        panic!("{event:?}")
    };
    assert_eq!(message.payload.as_ref(), b"through the relay");
}

#[test]
fn the_workload_is_fixed_and_fragments_fit() {
    assert_eq!(
        STREAMS.map(|s| (s.name, s.channel, s.replaceable())),
        [
            ("state", 1, true),
            ("cursor", 2, true),
            ("voice", 3, false),
            ("video", 4, false),
        ]
    );
    let samples = schedule(Duration::from_secs(1));
    let count = |stream| samples.iter().filter(|s| s.stream == stream).count();
    assert_eq!([0, 1, 2, 3].map(count), [60, 125, 50, 31]);
    assert!(samples.windows(2).all(|w| w[0].at <= w[1].at));
    let mut seen = HashSet::new();
    for s in &samples {
        let parts = fragments(s.stream, s.id);
        assert!(
            parts
                .iter()
                .all(|p| p.len() <= FRAGMENT && p.len() >= PREFIX)
        );
        assert_eq!(
            parts.iter().map(Vec::len).sum::<usize>(),
            STREAMS[s.stream].size(s.id)
        );
        assert!(parts.into_iter().all(|p| seen.insert(p)), "parts differ");
    }
    assert_eq!(fragments(3, 0).len(), 12);
    assert_eq!(fragments(3, 1).len(), 4);
}

#[test]
fn misses_stay_in_the_percentiles() {
    let samples = schedule(ms(400));
    let voice: Vec<_> = samples.iter().copied().filter(|s| s.stream == 2).collect();
    assert_eq!(voice.len(), 20);
    let mut score = Score::new(&samples);
    for (i, &s) in voice.iter().enumerate() {
        score.sent(s, s.at);
        // Ten arrive quickly, one arrives late and nine never do.
        if i < 11 {
            let delay = if i == 10 { ms(500) } else { ms(10) };
            score.arrive(&fragments(2, s.id)[0], s.at + delay);
        }
    }
    let row = score.row(2);
    assert_eq!((row.offered, row.delivered, row.useful), (20, 11, 10));
    assert_eq!(row.all, [Some(ms(10)), None, None]);
    assert_eq!(row.got, [Some(ms(10)), Some(ms(500)), Some(ms(500))]);
    // Nothing delivered leaves no percentile rather than a zero.
    assert_eq!(score.row(0).all, [None; 3]);
    assert_eq!(score.row(0).got, [None; 3]);
}

#[test]
fn deliveries_are_judged_the_same_for_every_transport() {
    let samples = schedule(ms(100));
    let mut score = Score::new(&samples);
    for &s in &samples {
        score.sent(s, s.at);
    }
    // A newer state sample makes a later-arriving older one useless.
    score.arrive(&fragments(0, 2)[0], ms(50));
    score.arrive(&fragments(0, 1)[0], ms(51));
    let state = score.row(0);
    assert_eq!((state.delivered, state.useful, state.superseded), (2, 1, 1));
    // Voice is not replaceable, so order does not matter.
    score.arrive(&fragments(2, 2)[0], ms(50));
    score.arrive(&fragments(2, 1)[0], ms(51));
    assert_eq!(score.row(2).useful, 2);
    // A frame counts only when every fragment arrived; duplicates add nothing.
    let parts = fragments(3, 1);
    for part in &parts[..3] {
        score.arrive(part, ms(60));
        score.arrive(part, ms(60));
    }
    assert_eq!(score.row(3).delivered, 0);
    score.arrive(&parts[3], ms(70));
    score.arrive(&parts[3], ms(90));
    let video = score.row(3);
    assert_eq!((video.delivered, video.useful), (1, 1));
    assert_eq!(video.got[2], Some(ms(70) - STREAMS[3].period));
    // Malformed and unknown input is ignored.
    for junk in [
        &[][..],
        &[9; 8],
        &[0, 0, 255, 255, 255, 255, 0, 1],
        &[0, 0, 0, 0, 0, 3, 1, 1],
        &[0, 0, 0, 0, 0, 3, 0, 200],
    ] {
        score.arrive(junk, ms(80));
    }
    assert_eq!(score.row(0).delivered, 2);
}
