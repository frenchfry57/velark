//! Random channels on random paths that keep changing. Whatever happens, some things must hold.
//!
//! `CHAOS=100000 cargo test --release chaos` searches further, `CHAOS_FROM=7 CHAOS=1` repeats
//! the seed 7.
use super::{super::connection::Fatal, net::*};
use crate::{
    channel::{ChannelConfig, Mode},
    time::Duration,
};
use std::{
    collections::HashMap,
    sync::atomic::{AtomicU64, Ordering},
};

/// Number and length of what was accepted, by sender and channel.
type Accepted = HashMap<(usize, u8), Vec<(u32, usize)>>;

struct Pick(Rng);
impl Pick {
    fn below(&mut self, n: u64) -> u64 {
        self.0.next() % n
    }
    fn of<T: Copy>(&mut self, choices: &[T]) -> T {
        choices[self.below(choices.len() as u64) as usize]
    }
    fn channel(&mut self, id: u8) -> ChannelConfig {
        let window = self.of(&[4, 32, 256]);
        let reliable = ChannelConfig::reliable(id)
            .window(window)
            .accept(self.of(&[0, 100, 1000]))
            .ordered(self.below(2) == 0);
        let kinds = [
            ChannelConfig::unordered(id),
            ChannelConfig::latest(id),
            reliable,
        ];
        let mut c = kinds[self.below(3) as usize].clone();
        if c.mode != Mode::Reliable {
            if self.below(2) == 0 {
                c = c.max_age((MS * (20 + self.below(400) as u32)).into());
            }
            c = c.repair(self.below(4) > 0).prompt(self.below(2) == 0);
        }
        c.priority(self.of(&[0, 128, 128, 200]))
            .patience(self.of(&[0, 0, 1, 8]))
            .max_message(60_000)
            .queue_bytes(200_000)
    }
    fn link(&mut self) -> Link {
        Link {
            delay: MS * self.of(&[0, 1, 5, 20, 100, 300]) + Duration::from_micros(50),
            jitter: MS * self.of(&[0, 0, 3, 50]),
            bunches: self
                .of(&[false, false, false, true])
                .then(|| (5 * MS, 25 * MS)),
            loss: match self.below(5) {
                0 | 1 => Loss::Random(0.0),
                2 => Loss::Random(1.0 + self.below(30) as f64),
                3 => Loss::Burst(1.0 + self.below(20) as f64, 2.0 + self.below(20) as f64),
                // Now and then nothing gets through.
                _ => Loss::Random(self.of(&[100.0, 3.0, 3.0])),
            },
            duplicate: self.of(&[0.0, 0.0, 20.0]),
            rate: self.of(&[None, None, Some(30e3), Some(1e6)]),
            queue: MS * self.of(&[5, 100, 400]),
            mtu: self.of(&[1200, 1300, 1452, 1500]),
        }
    }
}

fn session(seed: u64) -> Result<(), String> {
    let mut pick = Pick(Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1));
    let count = 2 + pick.below(4) as u8;
    let channels: Vec<_> = (1..=count).map(|id| pick.channel(id)).collect();
    let mut net = Net::new(&channels, Link::clean(10 * MS), seed);
    for end in [0, 1] {
        net.conn(end).tuning.session_queue_bytes = pick.of(&[100_000, usize::MAX, usize::MAX]);
        if pick.below(2) == 0 {
            net.conn(end).allow_large();
        }
    }
    let (mut accepted, mut number) = (Accepted::new(), 0);
    for _ in 0..6 + pick.below(10) {
        net.link = pick.link();
        if pick.below(4) == 0 {
            let now = net.now;
            net.conn(0).path_changed(now, pick.below(2) == 0);
            net.flush(0);
        }
        // A window changes at any time, up to what the peer accepts.
        let channel = &channels[pick.below(count.into()) as usize];
        if channel.mode == Mode::Reliable {
            let most = channel.window.max(channel.accept) as u64;
            let segments = 1 + pick.below(most) as usize;
            net.conn(pick.below(2) as usize)
                .set_window(channel.id, segments);
        }
        let every = pick.of(&[1, 5, 20, 200]);
        for tick in 0..200 + pick.below(2500) {
            if tick % every == 0 {
                let (end, channel) = (pick.below(2) as usize, 1 + pick.below(count.into()) as u8);
                let len = pick.of(&[4, 20, 200, 1100, 5000, 40_000]) + pick.below(50) as usize;
                number += 1;
                if net.send(end, channel, &numbered(number, len)) {
                    let of = accepted.entry((end, channel)).or_default();
                    of.push((number, len));
                }
            }
            net.run(net.now + MS).map_err(|e| died(&net, &e))?;
        }
    }

    // On a good path everything has to come to an end. Then the session may time out.
    net.link = Link::clean(10 * MS);
    for (end, c) in [0, 1]
        .into_iter()
        .flat_map(|e| channels.iter().map(move |c| (e, c)))
    {
        // With a window of one, thousands of small messages would take minutes.
        net.conn(end).set_window(c.id, c.window.max(c.accept));
    }
    if net.run(net.now + MS * 10_000).is_ok() {
        for end in [0, 1] {
            let stats = net.conn(end).stats();
            if stats.bytes_in_flight > 0 {
                return Err(format!("{end} never got an answer: {stats:?}"));
            }
        }
        // It is used as such right away, whatever was there before.
        for (channel, number) in channels.iter().zip(1_000_000..) {
            let before = net.inbox[1].len();
            let sent = net.send(0, channel.id, &numbered(number, 300));
            net.run(net.now + MS * 40).map_err(|e| died(&net, &e))?;
            if !sent || net.inbox[1].len() != before + 1 {
                return Err(format!("{channel:?} is stuck"));
            }
            net.inbox[1].pop();
        }
    }
    for ((end, id), sent) in &accepted {
        let channel = &channels[usize::from(*id) - 1];
        let got = net.inbox[end ^ 1].iter().filter(|m| m.channel == *id);
        let got: Vec<_> = got.map(|m| (m.number, m.len)).collect();
        judge(channel, sent, got).map_err(|e| format!("{channel:?} {e}"))?;
    }
    Ok(())
}
fn died(net: &Net, e: &Fatal) -> String {
    format!("died after {:?}: {e:?}", net.now - net.start)
}
fn judge(
    channel: &ChannelConfig,
    sent: &[(u32, usize)],
    mut got: Vec<(u32, usize)>,
) -> Result<(), String> {
    let mode = channel.mode;
    if !channel.ordered {
        got.sort_unstable();
    }
    if mode == Mode::Reliable && got != sent {
        return Err(format!("delivered {} of {}", got.len(), sent.len()));
    }
    if mode == Mode::Latest && !got.is_sorted() {
        return Err("went back".into());
    }
    if !got.iter().all(|g| sent.binary_search(g).is_ok()) {
        return Err("delivered what was not sent".into());
    }
    let (mut once, all) = (got.clone(), got.len());
    once.sort_unstable();
    once.dedup();
    (once.len() == all)
        .then_some(())
        .ok_or("delivered twice".into())
}

#[test]
fn chaos_breaks_no_promise() {
    let get = |name: &str| std::env::var(name).ok().and_then(|v| v.parse().ok());
    let from = get("CHAOS_FROM").unwrap_or(1);
    let (next, end) = (AtomicU64::new(from), from + get("CHAOS").unwrap_or(40));
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| {
                while let seed = next.fetch_add(1, Ordering::Relaxed)
                    && seed < end
                {
                    if let Err(e) = session(seed) {
                        panic!("seed {seed}: {e}");
                    }
                }
            });
        }
    });
}
