//! Deterministic simulations of connections over an impaired network.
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
    ];
    for seed in 1..=12 {
        let link = Link {
            mtu: MAX_DATAGRAM,
            delay: 20 * MS,
            jitter: 30 * MS,
            loss: Loss::Random(20.0),
            duplicate: 10.0,
            rate: None,
            queue: Duration::ZERO,
        };
        let mut net = Net::new(&channels, link, seed * 7919);
        for i in 0..300 {
            for end in [0, 1] {
                for c in 1..=4u8 {
                    let len = (net.rng.next() % if i % 10 == 0 { 9000 } else { 300 }) as usize;
                    assert!(net.send(end, c, &numbered(i, len)));
                }
            }
            net.run_for(10 * MS);
        }
        // Goodput is low at 20 % loss, so allow time but insist on completion.
        let finished = |net: &mut Net| {
            [0, 1].iter().all(|&e: &usize| {
                net.inbox[e].iter().filter(|m| m.channel >= 3).count() == 600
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
            let s = net.conn(end).stats();
            assert_eq!((s.forged, s.bytes_in_flight), (0, 0));
            assert!(s.replayed > 0 && s.packets_lost > 0);
        }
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
    ];
    let mut rng = Rng(99);
    let (mut rejected, mut accepted) = (0, 0);
    for round in 0..3000 {
        let mut net = Net::new(&channels, Link::clean(MS), round);
        net.send(0, 2, b"in flight");
        for _ in 0..20 {
            let mut plain: Vec<u8> = (0..rng.next() % 60).map(|_| rng.next() as u8).collect();
            if let Some(kind) = plain.first_mut() {
                const KINDS: [u8; 26] = [
                    1, 2, 3, 4, 5, 6, 7, 8, 0x10, 0x11, 0x12, 0x13, 0x14, 0x18, 0x20, 0x22, 0x24,
                    0x28, 0x30, 0x31, 0x32, 0x38, 0x40, 0x41, 0x42, 0x43,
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
