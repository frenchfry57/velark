//! Deterministic simulations of connections over an impaired network.
mod chaos;
pub(crate) mod net;
mod report;

use crate::time::Duration;
use crate::{
    channel::{ChannelConfig, Mode},
    connection::{CloseReason, Fatal},
    wire::*,
};
use net::*;

#[test]
fn every_mode_keeps_its_promise_on_a_terrible_link() {
    let channels = [
        ChannelConfig::unordered(1),
        ChannelConfig::latest(2).priority(0),
        ChannelConfig::reliable(3).window(32),
        ChannelConfig::reliable(4),
        ChannelConfig::reliable(5).window(32).ordered(false),
    ];
    for seed in 1..=12 {
        let link = Link {
            mtu: MAX_DATAGRAM,
            delay: 20 * MS,
            jitter: 30 * MS,
            bunches: None,
            loss: Loss::Random(20.0),
            duplicate: 10.0,
            rate: None,
            queue: Duration::ZERO,
        };
        let mut net = Net::new(&channels, link, seed * 7919);
        for i in 0..300 {
            for end in [0, 1] {
                for c in 1..=5u8 {
                    let len = (net.rng.next() % if i % 10 == 0 { 9000 } else { 300 }) as usize;
                    assert!(net.send(end, c, &numbered(i, len)));
                }
            }
            net.run_for(10 * MS);
        }
        // Goodput is low at 20 % loss, so allow time but insist on completion.
        let finished = |net: &mut Net| {
            [0, 1].iter().all(|&e: &usize| {
                net.inbox[e].iter().filter(|m| m.channel >= 3).count() == 900
                    && net.conn(e).stats().bytes_in_flight == 0
            })
        };
        let limit = net.now + Duration::from_secs(120);
        while !finished(&mut net) && net.now < limit {
            net.run_for(100 * MS);
        }
        for end in [0, 1] {
            let got = |c: u8| -> Vec<u32> {
                net.inbox[end]
                    .iter()
                    .filter(|m| m.channel == c)
                    .map(|m| m.number)
                    .collect()
            };
            let mut unordered = got(1);
            assert!(unordered.len() > 10, "seed {seed}: {}", unordered.len());
            unordered.sort_unstable();
            assert!(unordered.windows(2).all(|w| w[0] < w[1]), "no duplicates");
            let latest = got(2);
            assert!(latest.windows(2).all(|w| w[0] < w[1]), "only newer");
            // Reno spends most of this link at its two-packet minimum window.
            assert!(latest.len() > 10, "seed {seed}: {}", latest.len());
            assert_eq!(got(3), Vec::from_iter(0..300), "seed {seed}");
            assert_eq!(got(4), Vec::from_iter(0..300), "seed {seed}");
            let mut loose = got(5);
            assert!(!loose.is_sorted(), "seed {seed}");
            loose.sort_unstable();
            assert_eq!(loose, Vec::from_iter(0..300), "seed {seed}");
            let s = net.conn(end).stats();
            assert_eq!((s.forged, s.bytes_in_flight), (0, 0));
            assert!(s.replayed > 0 && s.packets_lost > 0);
        }
    }
}

#[test]
fn sparse_channels_resume_across_windows_and_loss_in_priority_order() {
    // Channel ids deliberately run in the opposite direction to priority.
    let channels: Vec<_> = (0..255u8)
        .rev()
        .map(|rank| ChannelConfig::reliable(255 - rank).window(4).priority(rank))
        .collect();
    let mut net = Net::new(&channels, Link::clean(2 * MS), 44);
    let ids = [255, 192, 191, 128, 127, 64, 63, 1];
    let now = net.now;
    for id in ids.into_iter().rev() {
        net.conn(0).queue(now, id, &numbered(0, 32));
    }
    net.flush(0);
    net.run_for(20 * MS);
    assert_eq!(
        net.inbox[1].iter().map(|m| m.channel).collect::<Vec<_>>(),
        ids
    );
    net.link.loss = Loss::Random(15.0);
    net.link.jitter = 4 * MS;
    for n in 1..=12 {
        for id in ids {
            assert!(net.send(0, id, &numbered(n, 4000)));
        }
    }
    net.run_for(Duration::from_secs(15));
    for id in ids {
        let received: Vec<_> = net.inbox[1]
            .iter()
            .filter(|m| m.channel == id)
            .map(|m| m.number)
            .collect();
        assert_eq!(received, Vec::from_iter(0..=12), "channel {id}");
    }
}

/// One active bulk channel behind idle channels, including the receive and ACK path.
/// Report wall time per complete 16 KiB message on a simulated link.
#[test]
#[ignore = "benchmark"]
fn sparse_channel_cost() {
    for count in [1, 7, 64, 255] {
        let mut channels: Vec<_> = (1..count).map(ChannelConfig::unordered).collect();
        channels.push(ChannelConfig::reliable(0).priority(255));
        let mut net = Net::new(&channels, Link::clean(MS), 9);
        let payload = numbered(42, 16 * 1024);
        let mut samples = [0; 9];
        const MESSAGES: usize = 512;
        for sample in &mut samples {
            let start = std::time::Instant::now();
            for _ in 0..MESSAGES {
                assert!(net.send(0, 0, &payload));
                net.run_for(5 * MS);
            }
            net.run_for(100 * MS);
            *sample = start.elapsed().as_nanos() / MESSAGES as u128;
            assert_eq!(net.inbox[1].len(), MESSAGES);
            net.inbox[1].clear();
        }
        samples.sort_unstable();
        println!(
            "{count} channels, {} ns/message, {} packets",
            samples[4], net.packets[0]
        );
    }
}

#[test]
fn frequent_keepalives_to_a_silent_peer_do_not_pile_up() {
    let link = Link::clean(Duration::from_millis(1500));
    let mut net = Net::new(&[ChannelConfig::reliable(1)], link, 1);
    // The sender learns that a round trip takes 3 s.
    for i in 0..100 {
        net.send(0, 1, &numbered(i, 4));
        net.run_for(100 * MS);
    }
    // Then each keepalive waits longer than that for its fate.
    net.conn(0).tuning.keepalive = Some(MS);
    net.link.loss = Loss::Random(100.0);
    for _ in 0..100 {
        net.run_for(100 * MS);
        let tracked = net.conn(0).recovery.tracked();
        assert!(tracked <= crate::recovery::MAX_TRACKED + 16, "{tracked}");
    }
}

#[test]
fn simulations_are_reproducible() {
    let run = || {
        let link = Link {
            loss: Loss::Random(15.0),
            jitter: 9 * MS,
            ..Link::clean(10 * MS)
        };
        let mut net = Net::new(&[ChannelConfig::reliable(1)], link, 42);
        for i in 0..200 {
            net.send(0, 1, &numbered(i, 2000));
            net.run_for(3 * MS);
        }
        let stats = net.conn(0).stats();
        (net.packets, net.inbox[1].len(), stats)
    };
    assert_eq!(run(), run());
}

/// The sender knows an old round trip time, or none, and takes every packet for lost before
/// the acknowledgement can be here. It has to learn better from the late ones.
#[test]
fn a_round_trip_much_longer_than_expected_is_learned() {
    // One way in ms, before and after, and how many messages went well before.
    for (before, after, warm) in [
        (200, 200, 0),
        (1000, 1000, 0),
        (20, 200, 0),
        (20, 200, 50),
        (1, 1000, 50),
        (50, 300, 50),
        (20, 2600, 50),
        (20, 6000, 50),
    ] {
        let mut net = Net::new(&[ChannelConfig::reliable(1)], Link::clean(before * MS), 5);
        for i in 0..warm {
            net.send(0, 1, &numbered(i, 100));
            net.run_for(20 * MS);
        }
        net.run_for(5 * before * MS);
        net.link.delay = after * MS;
        let start = net.now;
        net.send(0, 1, &numbered(9999, 60_000));
        while !net.inbox[1].iter().any(|m| m.number == 9999) {
            // Four round trips when nothing is known, more to unlearn a wrong idea.
            assert!(
                net.now - start < 24 * after * MS,
                "{before} to {after} ms after {warm}: {:?}",
                net.conn(0).stats()
            );
            net.run_for(10 * MS);
        }
    }
}

#[test]
fn a_gap_on_one_channel_does_not_delay_another() {
    let channels = [ChannelConfig::reliable(1), ChannelConfig::reliable(2)];
    let mut net = Net::new(&channels, Link::clean(10 * MS), 5);
    let start = net.now;
    net.link.loss = Loss::Random(100.0);
    net.send(0, 1, &numbered(0, 50));
    net.link.loss = Loss::Random(0.0);
    net.send(0, 1, &numbered(1, 50));
    net.send(0, 2, &numbered(2, 50));
    net.run_for(Duration::from_secs(1));
    let when = |n| {
        let m = net.inbox[1].iter().find(|m| m.number == n).unwrap();
        m.at - start
    };
    assert_eq!(when(2), 10 * MS);
    assert!(when(0) > 20 * MS);
    assert_eq!(when(0), when(1));
}

/// The 95th percentile of the delay of 1000 bytes every 5 ms, and how many came late.
fn delays(channel: ChannelConfig, loss: f64, seed: u64) -> (Duration, usize) {
    let link = Link {
        loss: Loss::Random(loss),
        ..Link::clean(40 * MS)
    };
    let mut net = Net::new(&[channel.window(512)], link, seed);
    let mut sent = vec![];
    for i in 0..4000 {
        sent.push(net.now);
        assert!(net.send(0, 1, &numbered(i, 1000)));
        net.run_for(5 * MS);
    }
    net.run_for(Duration::from_secs(5));
    let inbox = net.inbox[1].iter();
    let mut all: Vec<_> = inbox.map(|m| m.at - sent[m.number as usize]).collect();
    assert_eq!(all.len(), 4000);
    all.sort();
    (all[3800], all.iter().filter(|d| **d > 60 * MS).count())
}

#[test]
fn without_order_a_loss_delays_only_itself() {
    let loose = || ChannelConfig::reliable(1).ordered(false);
    for loss in [1.0, 5.0, 10.0] {
        // Which packets get lost is chance, so one seed says little.
        let late = |c: ChannelConfig| {
            (5..9)
                .map(|seed| delays(c.clone(), loss, seed).1)
                .sum::<usize>()
        };
        let (before, after) = (late(ChannelConfig::reliable(1)), late(loose()));
        println!("{loss} % loss: {before} late in order, {after} without");
        assert!(after * 3 < before, "{loss}: {before} {after}");
    }
    // The first few wait for the congestion window to open.
    let (usual, late) = delays(loose(), 0.0, 5);
    assert!(usual == 40 * MS && late < 10, "{usual:?} {late}");
}

#[test]
fn echo_uses_one_packet_per_message_and_no_waiting() {
    let mut net = Net::new(&[ChannelConfig::latest(1)], Link::clean(MS), 5);
    for i in 0..200u32 {
        net.send(0, 1, &numbered(i, 100));
        net.run_for(MS);
        assert_eq!(net.inbox[1].last().unwrap().number, i);
        net.send(1, 1, &numbered(i, 100));
        net.run_for(MS);
        assert_eq!(net.inbox[0].last().unwrap().number, i);
    }
    assert_eq!(net.packets, [200, 200]);
    assert_eq!(net.conn(0).stats().packets_lost, 0);
    // Acknowledgements stay small, since the peer confirmed the earlier ones.
    net.send(0, 1, &numbered(200, 100));
    net.run_for(MS);
    let before = net.bytes[1];
    net.send(1, 1, &numbered(200, 100));
    // The message asks for no hurry in one byte. An acknowledgement takes six.
    let message = SHORT_HEADER + 1 + 4 + 100 + TAG;
    assert_eq!(net.bytes[1] - before, (message + 6) as u64);
}

#[test]
fn bulk_fills_the_link_without_filling_its_buffer() {
    // 20 Mbit/s, 40 ms round trip, half a second of buffer to misuse.
    let link = Link {
        rate: Some(2.5e6),
        queue: 500 * MS,
        ..Link::clean(20 * MS)
    };
    let channels = [
        ChannelConfig::reliable(1).window(512).queue_bytes(1 << 20),
        ChannelConfig::unordered(2).priority(0),
    ];
    let mut net = Net::new(&channels, link, 9);
    let start = net.now;
    let (mut i, mut worst) = (0u32, Duration::ZERO);
    while net.now - start < Duration::from_secs(10) {
        while net.send(0, 1, &numbered(i, 1100)) {
            i += 1;
        }
        let sent = net.now;
        net.send(0, 2, &numbered(i, 100));
        net.run_for(20 * MS);
        let last = net.inbox[1].iter().rev().find(|m| m.channel == 2);
        if let Some(m) = last.filter(|m| m.at > sent) {
            worst = worst.max(m.at - sent);
        }
    }
    let bytes: usize = net.inbox[1].iter().map(|m| m.len).sum();
    let share = bytes as f64 / 10.0 / 2.5e6;
    eprintln!(
        "goodput share {share:.3}, worst queue {:?}, worst voice delay {worst:?}",
        net.worst_queue
    );
    assert!(share > 0.85, "goodput {share}");
    assert!(net.worst_queue < 100 * MS, "queue {:?}", net.worst_queue);
}

/// Bulk data for 10 s over 100 Mbit/s, after 2 s to get going. In Mbit/s.
fn over_a_long_path(rtt: Duration, loss: f64, window: usize) -> f64 {
    let link = Link {
        rate: Some(12.5e6),
        queue: 30 * MS,
        loss: Loss::Random(loss),
        ..Link::clean(rtt / 2)
    };
    let channel = ChannelConfig::reliable(1)
        .window(window)
        .queue_bytes(4 << 20);
    let mut net = Net::new(&[channel], link, 4);
    let mut i = 0;
    for step in 0..12_000 {
        if step == 2000 {
            net.inbox[1].clear();
        }
        while net.send(0, 1, &numbered(i, 1400)) {
            i += 1;
        }
        net.run_for(MS);
    }
    let bytes: usize = net.inbox[1].iter().map(|m| m.len).sum();
    bytes as f64 * 8.0 / 10.0 / 1e6
}

#[test]
fn a_large_window_fills_a_long_path() {
    for (rtt, least) in [(50, 90.0), (100, 70.0)] {
        let rates = [128, 512, 2048].map(|window| over_a_long_path(MS * rtt, 0.0, window));
        println!("{rtt} ms: {rates:.0?} Mbit/s with windows of 128, 512 and 2048");
        assert!(rates[2] > least, "{rates:?}");
    }
    let lossy = over_a_long_path(MS * 50, 1.0, 2048);
    println!("50 ms and 1 % loss: {lossy:.0} Mbit/s");
}

/// It needs nearly as many packets of the ordinary size on the way as one session keeps track of.
#[test]
fn one_session_fills_a_gigabit_over_20_ms() {
    let link = Link {
        rate: Some(125e6),
        queue: 20 * MS,
        ..Link::clean(10 * MS)
    };
    let channel = ChannelConfig::reliable(1).window(2048).queue_bytes(8 << 20);
    let mut net = Net::new(&[channel], link, 4);
    net.conn(0).allow_large();
    let mut got = 0;
    for step in 0..3000 {
        while net.send(0, 1, &numbered(0, 16_384)) {}
        net.run_for(MS);
        let new: usize = net.inbox[1].drain(..).map(|m| m.len).sum();
        got += if step < 2000 { 0 } else { new };
    }
    let rate = got as f64 * 8.0 / 1e6;
    assert!(rate > 950.0, "{rate} Mbit/s");
}

/// Both begin as an old version would, and the messages of this session can show that both
/// take more.
#[test]
fn a_window_grows_once_the_peer_is_known_to_accept_it() {
    let link = Link {
        rate: Some(6.25e6),
        queue: 50 * MS,
        ..Link::clean(50 * MS)
    };
    let channel = ChannelConfig::reliable(1).queue_bytes(2 << 20);
    let mut net = Net::new(&[channel.accept(512)], link, 4);
    let mut mbits = [0.0; 2];
    let mut i = 0;
    for (after, rate) in mbits.iter_mut().enumerate() {
        if after == 1 {
            assert!(net.conn(0).set_window(1, 512));
        }
        net.inbox[1].clear();
        for _ in 0..5000 {
            while net.send(0, 1, &numbered(i, 1100)) {
                i += 1;
            }
            net.run_for(MS);
        }
        let bytes: usize = net.inbox[1].iter().map(|m| m.len).sum();
        *rate = bytes as f64 * 8.0 / 5.0 / 1e6;
    }
    println!("50 Mbit/s, 100 ms: {mbits:.0?} Mbit/s before and after");
    assert!(mbits[0] < 16.0 && mbits[1] > 35.0, "{mbits:?}");
    // The peer would take that for an attack.
    assert!(!net.conn(0).set_window(9, 512));
}

#[test]
fn sessions_outlive_key_epochs_and_detect_silence() {
    let mut net = Net::new(&[ChannelConfig::reliable(1)], Link::clean(5 * MS), 3);
    for i in 0..700 {
        net.send((i % 2) as usize, 1, &numbered(i, 40));
        net.run_for(Duration::from_secs(1));
    }
    assert_eq!((net.inbox[0].len(), net.inbox[1].len()), (350, 350));
    net.link.loss = Loss::Random(100.0);
    net.send(0, 1, b"lost");
    let end = net.run(net.now + Duration::from_secs(20));
    assert!(matches!(end, Err(Fatal(CloseReason::Idle))));
}

#[test]
fn authenticated_garbage_never_panics_or_grows_memory() {
    let channels = [
        ChannelConfig::unordered(0).max_message(5000),
        ChannelConfig::latest(1).max_message(5000),
        ChannelConfig::reliable(2).max_message(5000).window(8),
        ChannelConfig::reliable(3)
            .max_message(5000)
            .window(8)
            .ordered(false),
    ];
    let mut rng = Rng(99);
    let (mut rejected, mut accepted) = (0, 0);
    for round in 0..3000 {
        let mut net = Net::new(&channels, Link::clean(MS), round);
        net.send(0, 2, b"in flight");
        for _ in 0..20 {
            let mut plain: Vec<u8> = (0..rng.next() % 60).map(|_| rng.next() as u8).collect();
            if let Some(kind) = plain.first_mut() {
                const KINDS: [u8; 32] = [
                    1, 2, 3, 4, 5, 6, 7, 8, 0x10, 0x11, 0x12, 0x13, 0x14, 0x18, 0x20, 0x22, 0x24,
                    0x28, 0x30, 0x31, 0x32, 0x38, 0x40, 0x41, 0x42, 0x43, 0x50, 0x52, 0x54, 0x5a,
                    0x60, 0x62,
                ];
                let i = rng.next() as usize % (KINDS.len() + 1);
                *kind = KINDS.get(i).copied().unwrap_or(*kind);
            }
            // Bias channel, sequence and counts towards values that get further.
            for (i, b) in plain.iter_mut().enumerate().skip(1) {
                if !rng.chance(30.0) {
                    *b = if i == 1 || i == 5 { *b % 4 } else { 0 };
                }
            }
            let now = net.now;
            match net
                .conn(0)
                .process(now, &plain, |_, m| assert!(m.len() <= 5000))
            {
                Ok(()) => accepted += 1,
                Err(Fatal(_)) => {
                    rejected += 1;
                    break;
                }
            }
        }
    }
    assert!(rejected > 1000 && accepted > 100, "{rejected} {accepted}");
}

#[test]
fn peers_that_break_channel_rules_are_cut_off() {
    let channels = [
        ChannelConfig::latest(1).max_message(3000),
        ChannelConfig::reliable(2).window(4),
    ];
    let full = [0; MAX_FRAGMENT];
    let data = |mode: Mode, channel, seq, shard: Option<(u16, u16)>, more, payload| Data {
        mode: mode as u8,
        channel,
        seq,
        short: false,
        shard: shard.map(|(index, count)| Shard::Data { index, count }),
        more,
        payload,
    };
    let parity = |row, count, last_len, payload| Data {
        shard: Some(Shard::Parity {
            row,
            count,
            last_len,
        }),
        ..data(Mode::Latest, 1, 0, None, false, payload)
    };
    let half = |second, total, payload| Data {
        shard: Some(Shard::Half { second, total }),
        ..data(Mode::Reliable, 2, 0, None, false, payload)
    };
    let bad = [
        ("half of a short one", half(false, 1120, &full[..560])),
        ("half of a long one", half(false, 1401, &full[..701])),
        ("short half", half(true, 1301, &full[..651])),
        ("long half", half(false, 1300, &full[..651])),
        (
            "half of another kind",
            Data {
                mode: Mode::Latest as u8,
                channel: 1,
                ..half(false, 1300, &full[..650])
            },
        ),
        ("mode", data(Mode::Unordered, 1, 0, None, false, b"x")),
        ("channel", data(Mode::Latest, 9, 0, None, false, b"x")),
        ("window", data(Mode::Reliable, 2, 4, None, false, b"x")),
        ("endless", data(Mode::Reliable, 2, 0, None, true, b"")),
        ("index", data(Mode::Latest, 1, 0, Some((2, 2)), false, b"x")),
        (
            "count",
            data(Mode::Latest, 1, 0, Some((0, 4)), false, &full),
        ),
        (
            "single",
            data(Mode::Latest, 1, 0, Some((0, 1)), false, b"x"),
        ),
        ("short", data(Mode::Latest, 1, 0, Some((0, 2)), false, b"x")),
        ("empty", data(Mode::Latest, 1, 0, Some((1, 2)), false, b"")),
        ("parity row", parity(64, 2, 5, &full)),
        ("parity count", parity(0, 4, 5, &full)),
        ("parity of one", parity(0, 1, 5, &full)),
        ("parity of nothing", parity(0, 0, 5, &full)),
        ("parity tail", parity(0, 2, 0, &full)),
        ("parity long tail", parity(0, 2, 1121, &full)),
        ("parity size", parity(0, 2, 5, b"x")),
    ];
    for (name, frame) in bad {
        let mut net = Net::new(&channels, Link::clean(MS), 1);
        let mut buf = [0; MAX_DATAGRAM];
        let mut w = Writer {
            buf: &mut buf,
            at: 0,
            end: MAX_DATAGRAM,
        };
        frame.write(&mut w, false);
        let n = w.at;
        let now = net.now;
        let result = net
            .conn(0)
            .process(now, &buf[..n], |_, _| panic!("{name} delivered"));
        assert!(
            matches!(result, Err(Fatal(CloseReason::Protocol))),
            "{name}"
        );
    }
}

#[test]
fn stale_unreliable_data_is_dropped_locally() {
    let channels = [
        ChannelConfig::latest(1),
        ChannelConfig::unordered(2).max_age((30 * MS).into()),
        ChannelConfig::unordered(3).queue_bytes(70_000),
    ];
    let mut net = Net::new(&channels, Link::clean(50 * MS), 1);
    // Exhaust the initial congestion window so later messages must wait.
    net.send(0, 3, &numbered(0, 60_000));
    for i in 1..=5 {
        net.send(0, 1, &numbered(i, 100));
        net.send(0, 2, &numbered(i, 100));
    }
    net.run_for(Duration::from_secs(2));
    let got = |c| net.inbox[1].iter().filter(|m| m.channel == c).count();
    assert_eq!((got(1), got(2), got(3)), (1, 0, 1));
    let newest = net.inbox[1].iter().find(|m| m.channel == 1).unwrap();
    assert_eq!(newest.number, 5);
    assert_eq!(net.conn(0).stats().messages_dropped, 9);
}

#[test]
fn bulk_leaves_room_for_a_reno_flow() {
    let link = Link {
        rate: Some(2.5e6),
        queue: 30 * MS,
        ..Link::clean(20 * MS)
    };
    let mut net = Net::new(&[ChannelConfig::reliable(1).window(512)], link, 4);
    let sink = net.add_reno();
    let mut i = 0;
    let mut from = (0, 0);
    for step in 0..3000 {
        while net.send(0, 1, &numbered(i, 1100)) {
            i += 1;
        }
        net.run_for(10 * MS);
        if step == 1000 {
            from = (net.inbox[1].len(), net.sunk(sink));
        }
    }
    let ours: usize = net.inbox[1][from.0..].iter().map(|m| m.len).sum();
    let theirs = net.sunk(sink) - from.1;
    let ratio = ours as f64 / theirs as f64;
    assert!((0.33..3.0).contains(&ratio), "{ratio}");
}

#[test]
fn equal_channels_share_a_full_link() {
    let link = Link {
        rate: Some(1e6),
        queue: 50 * MS,
        ..Link::clean(10 * MS)
    };
    let channels = [
        ChannelConfig::reliable(1),
        ChannelConfig::unordered(2),
        ChannelConfig::reliable(3),
        ChannelConfig::reliable(4).priority(200),
    ];
    let mut net = Net::new(&channels, link, 5);
    for i in 0..500 {
        for channel in [1, 3, 4] {
            while net.send(0, channel, &numbered(i, 4000)) {}
        }
        for _ in 0..5 {
            net.send(0, 2, &numbered(i, 4000));
        }
        net.run_for(10 * MS);
    }
    let bytes = |channel| -> usize {
        let of = net.inbox[1].iter().filter(|m| m.channel == channel);
        of.map(|m| m.len).sum()
    };
    let shares = [1, 2, 3].map(bytes);
    let (least, most) = (shares.iter().min().unwrap(), shares.iter().max().unwrap());
    assert!(least * 4 > most * 3, "{shares:?}");
    assert_eq!(bytes(4), 0, "a lower priority still waits");
}

/// At this speed 40 ms are more packets than one acknowledgement can report.
#[test]
fn packets_that_come_very_late_are_not_taken_for_lost() {
    let link = Link {
        rate: Some(10e6),
        queue: 100 * MS,
        jitter: 40 * MS,
        ..Link::clean(10 * MS)
    };
    let channel = ChannelConfig::reliable(1).window(2048).queue_bytes(4 << 20);
    let mut net = Net::new(&[channel], link, 1);
    let mut i = 0;
    for _ in 0..500 {
        while net.send(0, 1, &numbered(i, 1100)) {
            i += 1;
        }
        net.run_for(10 * MS);
    }
    let stats = net.conn(0).stats();
    let lost = stats.packets_lost as f64 / stats.packets_tracked as f64;
    assert!(lost < 0.02, "{lost} called lost, and nothing was");
    let got: usize = net.inbox[1].iter().map(|m| m.len).sum();
    assert!(got > 38_000_000, "{got} of 50 MB");
}

#[test]
fn a_channel_with_patience_gets_its_share_of_a_line_that_is_too_slow() {
    // What channels 1 to 4 get out of a line that voice alone could fill, in bytes.
    let shares = |patience: [u8; 2]| {
        let link = Link {
            rate: Some(100e3),
            queue: 50 * MS,
            ..Link::clean(10 * MS)
        };
        let channels = [
            ChannelConfig::unordered(1)
                .max_age((150 * MS).into())
                .priority(0),
            ChannelConfig::reliable(2).priority(1).patience(patience[0]),
            ChannelConfig::reliable(3).priority(2).patience(patience[1]),
            ChannelConfig::reliable(4).priority(3),
        ];
        let mut net = Net::new(&channels, link, 5);
        for i in 0..1000 {
            net.send(0, 1, &numbered(i, 1100));
            net.send(0, 1, &numbered(i, 1100));
            for channel in 2..=4 {
                while net.send(0, channel, &numbered(i, 1100)) {}
            }
            net.run_for(10 * MS);
        }
        [1, 2, 3, 4].map(|channel| -> usize {
            let of = net.inbox[1].iter().filter(|m| m.channel == channel);
            of.map(|m| m.len).sum()
        })
    };
    let strict = shares([0, 0]);
    let rest: usize = strict[1..].iter().sum();
    assert!(rest * 50 < strict[0], "a lower priority waits: {strict:?}");
    let [voice, second, third, last] = shares([9, 9]);
    // One packet in ten or eleven each.
    for share in [second, third] {
        let part = share as f64 / (voice + second + third) as f64;
        assert!((0.07..0.13).contains(&part), "{part}");
    }
    assert!(last * 50 < voice, "it has no patience, so it waits: {last}");
    assert!(voice * 4 > strict[0] * 3, "{voice} of {}", strict[0]);
}

#[test]
fn a_blackout_ends_quickly_once_the_link_is_back() {
    let mut net = Net::new(&[ChannelConfig::reliable(1)], Link::clean(20 * MS), 3);
    net.send(0, 1, &numbered(0, 100));
    net.run_for(500 * MS);
    net.link.loss = Loss::Random(100.0);
    net.send(0, 1, &numbered(1, 100));
    net.run_for(10_000 * MS);
    net.link.loss = Loss::Random(0.0);
    let back = net.now;
    net.run_for(1000 * MS);
    assert_eq!(net.inbox[1].len(), 2);
    assert!(net.inbox[1][1].at - back < 250 * MS);
    // Probing is rare enough not to hurt anyone.
    assert!(net.packets[0] < 130, "{}", net.packets[0]);
}

/// A message that cannot arrive in time only delays the ones behind it.
#[test]
fn late_messages_are_skipped_with_and_without_repair() {
    const AGE: Duration = Duration::from_millis(150);
    let in_time = |repair| {
        let link = Link {
            rate: Some(40e3),
            queue: 30 * MS,
            ..Link::clean(60 * MS)
        };
        let channel = ChannelConfig::unordered(1).max_age(AGE.into());
        let mut net = Net::new(&[channel.repair(repair)], link, 9);
        let mut sent = vec![];
        for i in 0..1500 {
            sent.push(net.now);
            net.send(0, 1, &numbered(i, 1000));
            net.run_for(20 * MS);
        }
        let got = &net.inbox[1];
        got.iter()
            .filter(|m| m.at <= sent[m.number as usize] + AGE)
            .count()
    };
    let (with, without) = (in_time(true), in_time(false));
    // Of about 1200 that the link can carry.
    assert!(with > 650 && without > 650, "{with} {without}");
}

/// With hardly any buffer there is no queueing delay to warn the sender. Only the
/// pattern of the losses tells an overload from a lossy path.
#[test]
fn a_bottleneck_without_a_queue_is_not_taken_for_random_loss() {
    let bulk = [ChannelConfig::reliable(1).window(512).queue_bytes(1 << 20)];
    for rate in [0.625e6, 2.5e6] {
        for (queue, rtt) in [(3, 10), (3, 150), (8, 10), (8, 150)] {
            for loss in [0.0, 3.0] {
                let link = Link {
                    rate: Some(rate),
                    queue: queue * MS,
                    loss: Loss::Random(loss),
                    ..Link::clean(rtt * MS / 2)
                };
                let mut net = Net::new(&bulk, link, 11);
                let (mut i, mut before) = (0, (0, 0));
                for step in 0..3000 {
                    if step == 1000 {
                        before = (net.packets[0], net.overflowed[0]);
                    }
                    while net.send(0, 1, &numbered(i, 1100)) {
                        i += 1;
                    }
                    net.run_for(10 * MS);
                }
                let sent = (net.packets[0] - before.0) as f64;
                let over = (net.overflowed[0] - before.1) as f64 / sent;
                eprintln!("{rate} B/s, queue {queue}, rtt {rtt}, loss {loss}: {over:.3}");
                assert!(over < 0.1, "{over}");
            }
        }
    }
}

/// What an encoder needs to know to choose a bitrate that fits.
#[test]
fn stats_describe_the_path() {
    let bulk = [ChannelConfig::reliable(1)];
    let describe = |link, seed| {
        let mut net = Net::new(&bulk, link, seed);
        let (mut rates, mut losses, mut varied) = (vec![], vec![], vec![]);
        for i in 0..2000 {
            while net.send(0, 1, &numbered(i, 4000)) {}
            net.run_for(10 * MS);
            let stats = net.conn(0).stats();
            if i >= 500 {
                rates.push(stats.send_rate as f64);
                losses.push(f64::from(stats.loss_ppm));
                varied.push(stats.rtt_variation.as_secs_f64());
            }
        }
        let mean = |v: Vec<f64>| v.iter().sum::<f64>() / v.len() as f64;
        let stats = net.conn(0).stats();
        (mean(rates), mean(losses), mean(varied), stats)
    };
    let link = Link {
        rate: Some(250e3),
        queue: 100 * MS,
        ..Link::clean(30 * MS)
    };
    let near = |x: f64, y: f64| (0.75..1.1).contains(&(x / y));
    let (rate, loss, steady, stats) = describe(link, 1);
    assert!(near(rate, 250e3) && loss < 2000.0, "{rate} {loss}");
    let (least, usual) = (stats.min_rtt.unwrap(), stats.smoothed_rtt.unwrap());
    // A full packet takes 5 ms to pass, and an acknowledgement may wait for a second one.
    assert!(
        (60..75).contains(&least.as_millis()) && least <= usual,
        "{stats:?}"
    );

    let lossy = Link {
        loss: Loss::Random(5.0),
        ..link
    };
    let (rate, loss, ..) = describe(lossy, 2);
    assert!(near(rate, 250e3) && near(loss, 5e4), "{rate} {loss}");

    let shaky = Link {
        jitter: 40 * MS,
        ..link
    };
    let varied = describe(shaky, 2).2;
    assert!(varied > steady * 2.0, "{varied} {steady}");
}

#[test]
fn loss_is_known_by_who_mostly_listens() {
    let link = Link {
        loss: Loss::Random(20.0),
        ..Link::clean(30 * MS)
    };
    let mut net = Net::new(&[ChannelConfig::reliable(1)], link, 1);
    for i in 0..4000 {
        net.send(0, 1, &numbered(i, 900));
        if i % 4 == 0 {
            net.send(1, 1, &numbered(i / 4, 40));
        }
        net.run_for(5 * MS);
    }
    let stats = net.conn(1).stats();
    let share = |of: u64| stats.packets_lost as f64 / of as f64;
    // Its many acknowledgements can be lost, but nobody notices.
    assert!(share(stats.packets_sent) < 0.15, "{stats:?}");
    let loss = share(stats.packets_tracked);
    assert!((0.17..0.23).contains(&loss), "{loss} {stats:?}");
}

#[test]
fn a_new_network_does_not_inherit_the_redundancy_of_the_old_one() {
    let lossy = Link {
        loss: Loss::Random(20.0),
        ..Link::clean(100 * MS)
    };
    let mut net = Net::new(
        &[ChannelConfig::unordered(1).max_age((150 * MS).into())],
        lossy,
        5,
    );
    let talk = |net: &mut Net, count: u32| {
        let before = net.conn(0).stats().redundant_bytes;
        for i in 0..count {
            net.send(0, 1, &numbered(i, 5000));
            net.run_for(10 * MS);
        }
        net.conn(0).stats().redundant_bytes - before
    };
    assert!(talk(&mut net, 1000) > 50_000);
    net.link = Link::clean(Duration::from_micros(300));
    let now = net.now;
    net.conn(0).path_changed(now, true);
    net.flush(0);
    assert_eq!(talk(&mut net, 200), 0);
}

/// Bulk data in order, while the path first carries 1452 bytes and then less.
#[test]
fn bulk_uses_what_the_path_carries_and_survives_when_that_shrinks() {
    let channels = [ChannelConfig::reliable(1).window(256).queue_bytes(1 << 20)];
    for (loss, after) in [(0.0, 1452), (0.0, 1200), (3.0, 1300), (10.0, 1200)] {
        let mut link = Link::clean(10 * MS);
        (link.rate, link.queue, link.mtu) = (Some(4e6), 100 * MS, 1452);
        let mut net = Net::new(&channels, link, 77);
        net.conn(0).allow_large();
        // Without short segments nothing at all gets through a path that shrinks.
        let length = |i: usize| 7000 + if loss > 0.0 { i % 13 } else { 0 };
        let mut i = 0;
        let mut feed = |net: &mut Net, time| {
            let end = net.now + time;
            let (packets, bytes) = (net.packets[0], net.bytes[0]);
            while net.now < end {
                while net.send(0, 1, &numbered(i, length(i as usize))) {
                    i += 1;
                }
                net.run_for(5 * MS);
            }
            (net.bytes[0] - bytes) as f64 / (net.packets[0] - packets) as f64
        };
        let grow = feed(&mut net, Duration::from_secs(2));
        let average = feed(&mut net, Duration::from_secs(1));
        assert!(average > 1350.0, "{average} after {grow}");
        assert_eq!(net.conn(0).stats().packets_lost, 0);

        let before = net.inbox[1].len();
        (net.link.mtu, net.link.loss) = (after, Loss::Random(loss));
        let average = feed(&mut net, Duration::from_secs(4));
        assert!(after == 1452 || average < 1250.0, "{average} at {after}");
        let more = net.inbox[1].len() - before;
        assert!(more > 200, "only {more} at {after}");
        net.run_for(Duration::from_secs(10));
        let got = &net.inbox[1];
        assert_eq!(got.len() as u32, i);
        for (i, m) in got.iter().enumerate() {
            assert_eq!((m.number as usize, m.len), (i, length(i)));
        }
    }
}

/// On short ways lost packets are forgotten before a smaller one gets through.
#[test]
fn a_shrinking_path_is_noticed_at_any_distance() {
    let channels = [ChannelConfig::reliable(1).window(256).queue_bytes(1 << 20)];
    for micros in [50, 200, 1000, 2000, 5000, 20_000] {
        let mut link = Link::clean(Duration::from_micros(micros));
        (link.rate, link.queue, link.mtu) = (Some(4e6), 100 * MS, 1452);
        let mut net = Net::new(&channels, link, 77);
        net.conn(0).allow_large();
        let mut i = 0;
        let mut feed = |net: &mut Net| {
            let before = net.inbox[1].len();
            for _ in 0..200 {
                while net.send(0, 1, &numbered(i, 7000 + i as usize % 13)) {
                    i += 1;
                }
                net.run_for(5 * MS);
            }
            net.inbox[1].len() - before
        };
        let usual = feed(&mut net);
        net.link.mtu = 1200;
        feed(&mut net);
        let then = feed(&mut net);
        assert!(then > usual / 2, "{then} instead of {usual} at {micros} us");
    }
}

/// Segments cut for large datagrams must still leave when the window becomes small.
#[test]
fn a_tiny_window_does_not_strand_long_segments() {
    let channels = [ChannelConfig::reliable(1).window(256).queue_bytes(1 << 20)];
    for most in [1452, 8952] {
        let mut link = Link::clean(10 * MS);
        (link.rate, link.queue) = (Some(1e7), 50 * MS);
        let mut net = Net::new(&channels, link, 5);
        net.conn(0).tuning.max_datagram = most;
        net.conn(0).allow_large();
        for i in 0..200 {
            while !net.send(0, 1, &numbered(i, 16_000)) {
                net.run_for(5 * MS);
            }
        }
        assert!(net.bytes[0] / net.packets[0] > most as u64 / 2);
        for _ in 0..100 {
            net.conn(0).recovery.squeeze();
            net.run_for(5 * MS);
        }
        net.run_for(Duration::from_secs(1));
        assert_eq!(net.inbox[1].len(), 200);
    }
}

/// Whole bursts that overflow a short queue say nothing about size: larger datagrams sent
/// afterwards arrive.
#[test]
fn bursts_of_loss_do_not_shrink_datagrams() {
    let channels = [ChannelConfig::reliable(1).window(512).queue_bytes(1 << 20)];
    for (loss, queue, seed) in [
        (Loss::Random(0.0), 5, 1),
        (Loss::Random(5.0), 100, 2),
        (Loss::Random(30.0), 100, 3),
        (Loss::Random(20.0), 20, 4),
        (Loss::Burst(5.0, 3.0), 20, 5),
    ] {
        let mut link = Link::clean(10 * MS);
        (link.rate, link.queue, link.mtu) = (Some(4e6), queue * MS, 1452);
        let mut net = Net::new(&channels, link, seed);
        net.conn(0).allow_large();
        let mut i = 0;
        for second in 0..12 {
            if second == 2 {
                net.link.loss = loss;
            }
            let end = net.now + Duration::from_secs(1);
            while net.now < end {
                while net.send(0, 1, &numbered(i, 7000)) {
                    i += 1;
                }
                net.run_for(5 * MS);
            }
            let size = net.conn(0).fitted;
            assert!(
                second < 2 || size == 1452,
                "{size} in second {second}, seed {seed}"
            );
        }
        assert!(net.conn(0).stats().packets_lost > 30);
    }
}

/// Silence says nothing about size either, so larger datagrams return soon after it.
#[test]
fn datagrams_grow_again_after_a_blackout() {
    let channels = [ChannelConfig::reliable(1).window(512).queue_bytes(1 << 20)];
    let mut link = Link::clean(10 * MS);
    (link.rate, link.queue, link.mtu) = (Some(4e6), 100 * MS, 1452);
    let mut net = Net::new(&channels, link, 6);
    net.conn(0).allow_large();
    let mut i = 0;
    let mut feed = |net: &mut Net, time| {
        let end = net.now + time;
        while net.now < end {
            while net.send(0, 1, &numbered(i, 7000)) {
                i += 1;
            }
            net.run_for(5 * MS);
        }
        net.conn(0).fitted
    };
    assert_eq!(feed(&mut net, Duration::from_secs(1)), 1452);
    net.link.loss = Loss::Random(100.0);
    assert_eq!(feed(&mut net, Duration::from_secs(3)), 1200);
    net.link.loss = Loss::Random(0.0);
    assert_eq!(feed(&mut net, Duration::from_secs(4)), 1452);
}

/// Voice that varies its bitrate, with sums, retransmissions and small reliable messages.
#[test]
fn padding_hides_how_long_messages_are() {
    let channels = [
        ChannelConfig::unordered(1).max_age((150 * MS).into()),
        ChannelConfig::reliable(2),
    ];
    let link = Link {
        loss: Loss::Random(10.0),
        ..Link::clean(20 * MS)
    };
    for padding in [0, 256] {
        let mut net = Net::new(&channels, link, 8);
        net.conn(0).tuning.padding = padding;
        for i in 0..3000 {
            net.send(0, 1, &numbered(i, 20 + i as usize * 7 % 80));
            if i % 10 == 0 {
                net.send(0, 2, &numbered(i, 4 + i as usize % 50));
            }
            net.run_for(20 * MS);
        }
        net.run_for(Duration::from_secs(1));
        let of = |channel| net.inbox[1].iter().filter(|m| m.channel == channel).count();
        assert!(of(1) > 2990 && of(2) == 300, "{} {}", of(1), of(2));
        let before = net.packets.clone();
        net.run_for(Duration::from_secs(5));
        assert_eq!(net.packets, before, "padding must not cause traffic");
        // Shorter ones carry no message, such as probes and acknowledgements.
        let lengths: Vec<_> = net.lengths[0].range(48..).collect();
        match padding {
            0 => assert!(lengths.len() > 80, "{lengths:?}"),
            _ => assert!(lengths.iter().all(|(len, _)| **len % padding == 0)),
        }
    }
}

#[test]
fn broken_repairs_are_cut_off() {
    let channels = [ChannelConfig::unordered(1), ChannelConfig::reliable(2)];
    let sum = |back, mask: u64, body: &[u8]| {
        let mut buf = [0; MAX_DATAGRAM];
        let mut w = Writer {
            buf: &mut buf,
            at: 0,
            end: MAX_DATAGRAM,
        };
        Repair::write_head(0, back, mask, body.len(), &mut w);
        w.put(body);
        let end = w.at;
        buf[..end].to_vec()
    };
    let bad = [
        ("before the first packet", sum(200, 1, &[0; 9])),
        ("from before the first packet", sum(1, 1 << 63 | 1, &[0; 9])),
        ("too many", sum(1, 0x1ffff, &[0; 9])),
        ("without the newest", sum(1, 2, &[0; 9])),
        ("of nothing", sum(1, 0, &[0; 9])),
        ("about itself", sum(0, 1, &[0; 9])),
        ("too short", sum(1, 1, &[0; 1])),
        ("too long", sum(1, 1, &[0; MAX_SUM + 1])),
        ("rebuilt but never sent", vec![F_REBUILT, 0xff, 0xff, 0, 1]),
        (
            "rebuilt before the first",
            vec![F_REBUILT, 0, 0, 0xff, 0xff],
        ),
        ("cut off", vec![F_REPAIR, 0, 1]),
        ("more than a packet may hold", sum(1, 1, &[0; 9]).repeat(4)),
    ];
    for (name, frame) in bad {
        let mut net = Net::new(&channels, Link::clean(MS), 1);
        // Packet 0 went each way, and packet 1 is being processed.
        net.send(0, 1, &numbered(0, 4));
        net.send(1, 1, &numbered(0, 4));
        net.run_for(50 * MS);
        let now = net.now;
        let result = net.conn(0).process(now, &frame, |_, _| {});
        assert!(
            matches!(result, Err(Fatal(CloseReason::Protocol))),
            "{name}: {result:?}"
        );
    }
}

/// Whatever a peer hides in a sum, only messages come out of it.
#[test]
fn sums_cannot_smuggle_other_frames() {
    let channels = [ChannelConfig::unordered(1), ChannelConfig::reliable(2)];
    for smuggled in [&[F_PING][..], &[F_CLOSE, 0, 0], &[F_LAZY], &[0xee]] {
        let mut net = Net::new(&channels, Link::clean(MS), 1);
        net.link.loss = Loss::Random(100.0);
        net.send(1, 1, b"lost");
        net.run_for(MS);
        net.link.loss = Loss::Random(0.0);
        let mut buf = [0; MAX_DATAGRAM];
        let n = crate::shield::tests::sum_of_packet_0(smuggled, &mut buf);
        let now = net.now;
        let result = net.conn(0).pretend(now, 1, &buf[..n]);
        assert!(
            matches!(result, Err(Fatal(CloseReason::Protocol))),
            "{smuggled:?}: {result:?}"
        );
    }
}

/// Every last fragment announces a message of its own, so each makes an older one give way.
/// The room of a message that gives way serves one of the same size, but not one twice as large.
#[test]
fn small_fragments_of_large_messages_are_cheap() {
    small_fragments(&[1024]);
    small_fragments(&[1024, 511]);
}
fn small_fragments(counts: &[u16]) {
    const LARGEST: usize = 1024 * MAX_FRAGMENT;
    let channel = ChannelConfig::unordered(1)
        .max_message(LARGEST)
        .queue_bytes(LARGEST);
    let mut net = Net::new(&[channel], Link::clean(MS), 3);
    let (now, mut seq) = (net.now, 0);
    let mut took = vec![];
    for _ in 0..20 {
        let mut buf = [0; MAX_DATAGRAM];
        let mut w = Writer {
            buf: &mut buf,
            at: 0,
            end: MAX_DATAGRAM - 25,
        };
        while w.room() > 14 {
            let count = counts[seq as usize % counts.len()];
            let shard = Shard::Data {
                index: count - 1,
                count,
            };
            Data {
                mode: 1,
                channel: 1,
                seq,
                short: false,
                shard: Some(shard),
                more: false,
                payload: b"x",
            }
            .write(&mut w, true);
            seq += 1;
        }
        let n = w.at;
        let start = std::time::Instant::now();
        net.conn(0).process(now, &buf[..n], |_, _| {}).unwrap();
        took.push(start.elapsed());
    }
    // The fastest one: a busy machine delays many, but slow code delays all.
    let fastest = took.iter().min().unwrap();
    assert!(
        *fastest < std::time::Duration::from_millis(3),
        "{counts:?}: {took:?}"
    );
}

/// A change of keys leaves out up to a million packet numbers, while packets and
/// acknowledgements carry only the low bits of theirs.
#[test]
fn sessions_outlive_many_key_changes_under_loss() {
    let channels = [ChannelConfig::reliable(1), ChannelConfig::unordered(2)];
    let link = Link {
        loss: Loss::Random(10.0),
        ..Link::clean(20 * MS)
    };
    let mut net = Net::new(&channels, link, 5);
    for i in 0..12_000u32 {
        for end in [0, 1] {
            assert!(net.send(end, 1, &numbered(i, 20)));
            assert!(net.send(end, 2, &numbered(i, 20)));
        }
        net.run(net.now + 100 * MS).expect("session stays healthy");
    }
    net.run_for(Duration::from_secs(2));
    for end in [0, 1] {
        let sent = |m: &&Got| m.channel == 1;
        assert_eq!(net.inbox[end].iter().filter(sent).count(), 12_000);
        let rtt = net.conn(end).stats().smoothed_rtt;
        assert!(rtt < Some((60 * MS).into()), "{rtt:?}");
    }
}

/// What is acknowledged just after a change of keys was sent before it, and its 16 bits also
/// name a packet sent after it.
#[test]
fn a_late_acknowledgement_does_not_cover_packets_sent_after_a_change_of_keys() {
    let mut net = Net::new(&[ChannelConfig::reliable(1)], Link::clean(20 * MS), 1);
    for i in 0..12 {
        assert!(net.send(0, 1, &numbered(i, 4)));
        net.run_for(Duration::from_secs(if i < 11 { 10 } else { 9 }));
    }
    net.run_for(990 * MS);
    // The last packet of the old keys. Its acknowledgement is under way at the change.
    assert!(net.send(0, 1, &numbered(12, 4)));
    net.run_for(30 * MS);
    net.link.loss = Loss::Random(100.0);
    for i in 13..40 {
        assert!(net.send(0, 1, &numbered(i, 4)));
    }
    net.link.loss = Loss::Random(0.0);
    net.run_for(Duration::from_secs(10));
    let got: Vec<_> = net.inbox[1].iter().map(|m| m.number).collect();
    assert_eq!(got, Vec::from_iter(0..40));
}

#[test]
fn a_change_of_keys_does_not_look_like_loss() {
    let mut net = Net::new(&[ChannelConfig::reliable(1)], Link::clean(20 * MS), 3);
    // Keys change after 120 seconds.
    for i in 0..62_500 {
        net.send(0, 1, &numbered(i, 1000));
        net.run_for(2 * MS);
    }
    assert_eq!(net.conn(0).stats().packets_lost, 0);
}

/// Too few packets for a long acknowledgement by their number alone.
#[test]
fn a_quiet_connection_changes_keys_without_loss() {
    let mut net = Net::new(&[ChannelConfig::reliable(1)], Link::clean(20 * MS), 3);
    for i in 0..24 {
        net.send(0, 1, &numbered(i, 100));
        net.run_for(Duration::from_secs(5) - if i == 23 { 10 * MS } else { Duration::ZERO });
    }
    for i in 24..44 {
        net.send(0, 1, &numbered(i, 100));
        net.run_for(MS);
    }
    net.run_for(Duration::from_secs(1));
    assert_eq!(net.inbox[1].len(), 44);
    let stats = net.conn(0).stats();
    assert_eq!(
        (stats.packets_lost, net.conn(1).stats().packets_lost),
        (0, 0)
    );
    assert!(stats.packets_sent < 64, "{}", stats.packets_sent);
}

#[test]
fn session_queue_is_shared_and_released_by_acks() {
    let channels = [ChannelConfig::reliable(9), ChannelConfig::reliable(2)];
    let mut net = Net::new(&channels, Link::clean(10 * MS), 123);
    net.conn(0).tuning.session_queue_bytes = 4096;
    assert!(net.send(0, 9, &numbered(1, 96)));
    assert!(net.send(0, 2, &numbered(2, 4000)));
    assert_eq!(net.conn(0).stats().queued_bytes, 4096);
    assert!(!net.send(0, 9, &numbered(3, 4)));
    assert!(!net.send(0, 2, &numbered(4, 2000)));
    assert!(net.send(1, 2, &numbered(5, 5000)));
    net.run_for(500 * MS);
    assert_eq!(net.conn(0).stats().queued_bytes, 0);
    assert!(net.send(0, 9, &numbered(6, 4096)));
    net.run_for(500 * MS);
    let delivered: Vec<_> = net.inbox[1]
        .iter()
        .filter(|m| m.channel == 9)
        .map(|m| m.number)
        .collect();
    assert_eq!(delivered, [1, 6]);
}

/// A lost message that nothing can bring back in time must not hold its space for good.
#[test]
fn an_expired_message_makes_room_for_other_channels() {
    let age = (150 * MS).into();
    let channels = [
        ChannelConfig::unordered(1).max_age(age),
        ChannelConfig::reliable(2),
    ];
    let mut net = Net::new(&channels, Link::clean(50 * MS), 4);
    net.conn(0).tuning.session_queue_bytes = 4096;
    assert!(net.send(0, 2, &numbered(0, 10)));
    net.run_for(500 * MS);
    net.link.loss = Loss::Random(100.0);
    assert!(net.send(0, 1, &numbered(1, 1000)));
    net.link.loss = Loss::Random(0.0);
    for i in 2..8 {
        net.run_for(5 * MS);
        assert!(net.send(0, 2, &numbered(i, 10)));
    }
    net.run_for(Duration::from_secs(5));
    assert!(net.inbox[1].iter().all(|m| m.number != 1));
    assert!(net.send(0, 2, &numbered(9, 4000)));

    // Nor may it stay while its own channel goes on.
    net.run_for(500 * MS);
    for i in 10..30 {
        net.link.loss = Loss::Random(if i == 12 { 100.0 } else { 0.0 });
        assert!(net.send(0, 1, &numbered(i, 100)));
        net.run_for(20 * MS);
    }
    net.run_for(500 * MS);
    assert_eq!(net.conn(0).stats().queued_bytes, 0);
}

#[test]
fn replacing_media_only_reclaims_its_own_budget() {
    for media in [ChannelConfig::latest(7), ChannelConfig::unordered(7)] {
        let channels = [media, ChannelConfig::reliable(0)];
        let mut net = Net::new(&channels, Link::clean(10 * MS), 23);
        net.conn(0).tuning.session_queue_bytes = 3000;
        assert!(net.send(0, 0, &numbered(1, 1000)));
        for n in 2..10 {
            assert!(net.send(0, 7, &numbered(n, 2000)));
            assert!(!net.send(0, 7, &numbered(n, 2001)));
            assert_eq!(net.conn(0).stats().queued_bytes, 3000);
        }
        net.run_for(500 * MS);
        assert!(net.inbox[1].iter().any(|m| m.number == 1));
        assert!(net.inbox[1].iter().any(|m| m.number == 9));
        assert_eq!(net.conn(0).stats().queued_bytes, 0);
    }
}

#[test]
fn only_direct_media_without_repair_can_bypass_a_full_queue() {
    let channels = [
        ChannelConfig::unordered(2).repair(false),
        ChannelConfig::unordered(3),
        ChannelConfig::reliable(4).repair(false),
    ];
    let mut net = Net::new(&channels, Link::clean(10 * MS), 21);
    net.conn(0).tuning.session_queue_bytes = 0;
    assert!(!net.send(0, 3, &numbered(1, 10)));
    assert!(!net.send(0, 4, &numbered(2, 10)));
    assert!(!net.send(0, 2, &numbered(3, 5000)));
    assert!(net.send(0, 2, &numbered(4, 10)));
    assert_eq!(net.conn(0).stats().queued_bytes, 0);
    net.run_for(100 * MS);
    assert_eq!(net.inbox[1].len(), 1);
}

/// Long runs and high rates, where numbers leave the windows that watch them.
mod endurance {
    use super::*;

    #[test]
    fn a_bad_path_does_not_reach_the_limit_on_changes_of_keys() {
        let link = Link {
            loss: Loss::Random(10.0),
            jitter: 100 * MS,
            duplicate: 5.0,
            ..Link::clean(50 * MS)
        };
        let mut net = Net::new(&[ChannelConfig::reliable(1)], link, 7);
        // Keys change every 120 s, so 25 times.
        for i in 0..1500 {
            assert!(net.send(0, 1, &numbered(i, 100)));
            net.run_for(Duration::from_secs(2));
        }
        net.run_for(Duration::from_secs(5));
        assert_eq!(net.inbox[1].len(), 1500);
        for end in 0..2 {
            assert_eq!(net.conn(end).stats().forged, 0);
        }
    }

    #[test]
    fn repairs_arrive_however_many_messages_overtook_them() {
        let link = Link {
            loss: Loss::Random(2.0),
            ..Link::clean(50 * MS)
        };
        let channel = ChannelConfig::unordered(1).queue_bytes(1 << 20);
        let mut net = Net::new(&[channel], link, 3);
        for i in 0..20_000 {
            net.send(0, 1, &numbered(i, 20));
            if i % 10 == 9 {
                net.run_for(MS);
            }
        }
        net.run_for(Duration::from_secs(1));
        assert_eq!(net.inbox[1].len(), 20_000);
    }
}
