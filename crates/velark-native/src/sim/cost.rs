//! Temporary: what a change of reassembly costs honest traffic and an attacker.
use super::net::*;
use crate::{
    channel::ChannelConfig,
    time::Duration,
    unreliable::Inbox,
    wire::*,
};
use std::hash::{DefaultHasher, Hash, Hasher};

fn data(seq: u32, index: u16, count: u16, payload: &[u8]) -> Data<'_> {
    let shard = Some(Shard::Data { index, count });
    Data { mode: 1, channel: 1, seq, short: false, shard, more: false, payload }
}

#[test]
#[ignore = "benchmark"]
fn cost_of_reassembly() {
    // Both ends in the simulator, with encryption and repair. The digest covers which
    // messages arrived and when.
    for len in [20_000, 60_000, 240_000] {
        for loss in [0.0, 5.0, 20.0] {
            let channel = ChannelConfig::unordered(1).max_message(256 << 10).queue_bytes(1 << 20);
            let mut link = Link::clean(Duration::from_millis(20));
            link.loss = Loss::Random(loss);
            let mut net = Net::new(&[channel], link, 7);
            let started = std::time::Instant::now();
            for i in 0..300 {
                net.send(0, 1, &numbered(i, len));
                net.run_for(Duration::from_millis(33));
            }
            net.run_for(Duration::from_secs(1));
            let took = started.elapsed();
            let mut digest = DefaultHasher::new();
            for g in &net.inbox[1] {
                (g.number, g.len, format!("{:?}", g.at.saturating_duration_since(net.start))).hash(&mut digest);
            }
            println!(
                "engine {len} B, {loss} % loss: {} of 300, digest {:016x}, {:.0} us a message",
                net.inbox[1].len(), digest.finish(), took.as_secs_f64() * 1e6 / 300.0
            );
        }
    }
    // Reassembly alone.
    for count in [18u16, 54, 214] {
        for loss in [0.0, 5.0, 20.0] {
            let cfg = ChannelConfig::unordered(1).max_message(256 << 10);
            let (mut inbox, mut rng) = (Inbox::new(&cfg), Rng(12345));
            let (payload, mut whole, mut n) = ([7; MAX_FRAGMENT], 0, 0u64);
            let started = std::time::Instant::now();
            for seq in 0..400_000 / u32::from(count) {
                for index in 0..count {
                    if !rng.chance(loss) {
                        inbox.receive(&data(seq, index, count, &payload), |_| whole += 1).unwrap();
                        n += 1;
                    }
                }
            }
            let ns = started.elapsed().as_nanos() as f64 / n as f64;
            println!("inbox {count} fragments, {loss} % loss: {whole} whole, {ns:.1} ns a fragment");
        }
    }
    // Lone last fragments, of messages of one size or of two in turn.
    for (name, large) in [("16 KB", 15u16), ("256 KB", 235), ("1 MB", 937)] {
        for counts in [[large, large], [large, large / 2 - 1]] {
            let largest = usize::from(large) * MAX_FRAGMENT;
            let channel = ChannelConfig::unordered(1).max_message(largest).queue_bytes(largest);
            let mut net = Net::new(&[channel], Link::clean(Duration::from_millis(1)), 3);
            let (now, mut seq, mut frames, mut took) = (net.now, 0u32, 0, vec![]);
            for _ in 0..50 {
                let mut buf = [0; MAX_DATAGRAM];
                let mut w = Writer { buf: &mut buf, at: 0, end: 1200 };
                frames = 0;
                while w.room() > 14 {
                    let count = counts[seq as usize % 2];
                    data(seq, count - 1, count, b"x").write(&mut w, true);
                    seq += 1;
                    frames += 1;
                }
                let n = w.at;
                let start = std::time::Instant::now();
                net.conn(0).process(now, &buf[..n], |_, _| {}).unwrap();
                took.push(start.elapsed());
            }
            took.sort();
            println!(
                "attack {name} {counts:?}: {frames} frames in 1200 B, median {:?}, slowest {:?}",
                took[25], took[49]
            );
        }
    }
}
