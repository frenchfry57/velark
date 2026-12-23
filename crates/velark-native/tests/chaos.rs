//! Random links against every promise at once, through the public endpoint.
//! `SEED=1 SEEDS=400` tries more of them.
use std::{
    collections::{BTreeMap, HashSet},
    net::SocketAddr,
    time::{Duration, Instant},
};
use velark_native::*;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        (self.next() >> 8) % n
    }
    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}
const CHANNELS: u8 = 4;
fn channels() -> Vec<ChannelConfig> {
    vec![
        ChannelConfig::latest(1),
        ChannelConfig::unordered(2).max_age(Duration::from_millis(150)),
        ChannelConfig::reliable(3),
        ChannelConfig::unordered(4).repair(false),
    ]
}
fn message(n: u64, channel: u8, len: usize) -> Vec<u8> {
    let mut m = n.to_be_bytes().to_vec();
    m.extend((0..len).map(|i| (n as usize * 31 + i * 7 + channel as usize) as u8));
    m
}
struct Side {
    end: Endpoint,
    addr: SocketAddr,
    id: Option<ConnId>,
    sent: [u64; 5],
    seen: [HashSet<u64>; 5],
    newest: [Option<u64>; 5],
    burst: bool,
}
type Taken = (Option<ConnId>, Vec<(u8, Vec<u8>)>, Option<CloseReason>);
fn take(e: Event<'_>, s: &mut Taken) {
    match e {
        Event::Connected { conn, .. } => s.0 = Some(conn),
        Event::Message {
            channel, payload, ..
        } => s.1.push((channel, payload.to_vec())),
        Event::Closed { reason, .. } => s.2 = Some(reason),
    }
}
impl Side {
    fn accept(&mut self, got: Taken, seed: u64) {
        assert_eq!(got.2, None, "seed {seed}: closed");
        self.id = self.id.or(got.0);
        for (c, m) in got.1 {
            let n = u64::from_be_bytes(m[..8].try_into().unwrap());
            let i = c as usize;
            assert_eq!(m, message(n, c, m.len() - 8), "seed {seed}: content");
            assert!(self.seen[i].insert(n), "seed {seed}: twice on {c}: {n}");
            match c {
                1 => assert!(self.newest[i].is_none_or(|x| x < n), "seed {seed}: older"),
                3 => assert_eq!(n, self.newest[i].map_or(0, |x| x + 1), "seed {seed}: order"),
                _ => {}
            }
            self.newest[i] = Some(self.newest[i].map_or(n, |x| x.max(n)));
        }
    }
}

fn run(seed: u64) -> (u64, u64) {
    let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let (loss, stay) = (rng.below(35), rng.below(80));
    let delay = 1 + rng.below(120);
    let (jitter, dup) = ([0, 3, 40, 200][rng.below(4) as usize], rng.below(20));
    let (pace, len) = (1 + rng.below(60), [40, 280, 3000][rng.below(3) as usize]);
    let start = Instant::now();
    let (c, s) = (Identity::generate().unwrap(), Identity::generate().unwrap());
    let key = s.public();
    let configs = [
        Config::new(c.clone(), channels()),
        Config::new(s, channels()).allow(c.public()),
    ];
    let mut port = 0;
    let mut sides = configs.map(|config| {
        port += 1;
        Side {
            end: Endpoint::new(start, config).unwrap(),
            addr: ([192, 0, 2, 1], port).into(),
            id: None,
            sent: [0; 5],
            seen: Default::default(),
            newest: [None; 5],
            burst: false,
        }
    });
    let to = sides[1].addr;
    sides[0].end.connect(start, to, key).unwrap();
    let mut wire: BTreeMap<(Instant, u64), (usize, Vec<u8>)> = BTreeMap::new();
    let (mut now, mut serial) = (start, 0);
    // Long enough for several changes of keys, with messages in spurts.
    let (stop, end) = (
        start + Duration::from_secs(400),
        start + Duration::from_secs(430),
    );
    let mut next_app = start;
    let mut out = [0; MAX_DATAGRAM];
    while now < end {
        // A dial gives up after a few seconds, so the trouble starts later.
        let ready = sides.iter().all(|s| s.id.is_some());
        for (i, side) in sides.iter_mut().enumerate() {
            let mut leaving = vec![];
            let mut got = Taken::default();
            side.end.on_timeout(now, |e| take(e, &mut got));
            if now >= next_app
                && now < stop
                && let Some(id) = side.id
            {
                let ch = 1 + rng.below(CHANNELS.into()) as u8;
                let n = side.sent[ch as usize];
                let size = rng.below(len) as usize;
                match side.end.send(now, id, ch, &message(n, ch, size), &mut out) {
                    Ok((Sent::Datagram(k), _)) => leaving.push(out[..k].to_vec()),
                    Ok(_) => {}
                    Err(SendError::Full) => side.sent[ch as usize] -= 1,
                    Err(e) => panic!("seed {seed}: {e:?}"),
                }
                side.sent[ch as usize] += 1;
            }
            while let Some((k, _)) = side.end.poll_transmit(now, &mut out) {
                leaving.push(out[..k].to_vec());
            }
            side.accept(got, seed);
            for d in leaving {
                let bad = if side.burst { stay } else { loss };
                side.burst = ready && now < stop && rng.chance(bad);
                if side.burst {
                    continue;
                }
                for _ in 0..1 + u64::from(rng.chance(dup)) {
                    serial += 1;
                    let at = now + Duration::from_millis(delay + rng.below(jitter + 1));
                    wire.insert((at, serial), (1 - i, d.clone()));
                }
            }
        }
        if now >= next_app {
            let pause = if rng.chance(1) && rng.chance(20) {
                4000
            } else {
                rng.below(2 * pace)
            };
            next_app = now + Duration::from_millis(pause.max(1));
        }
        let mut next = next_app.min(end);
        for s in &sides {
            next = s.end.next_timeout().map_or(next, |t| next.min(t));
        }
        next = wire
            .first_key_value()
            .map_or(next, |((t, _), _)| next.min(*t));
        now = next.max(now + Duration::from_micros(20));
        while wire.first_key_value().is_some_and(|((t, _), _)| *t <= now) {
            let (_, (i, mut d)) = wire.pop_first().unwrap();
            let from = sides[1 - i].addr;
            let mut got = Taken::default();
            let reply = sides[i]
                .end
                .receive(now, from, &mut d, &mut out, |e| take(e, &mut got));
            if let Some(k) = reply {
                serial += 1;
                let at = now + Duration::from_millis(delay);
                wire.insert((at, serial), (1 - i, out[..k].to_vec()));
            }
            sides[i].accept(got, seed);
        }
    }
    let mut rebuilt = 0;
    for i in 0..2 {
        let (sent, got) = (sides[i].sent[3], sides[1 - i].seen[3].len() as u64);
        assert_eq!(
            sent, got,
            "seed {seed}: reliable, loss {loss} stay {stay} jitter {jitter}"
        );
        let stats = sides[i].end.stats(sides[i].id.unwrap()).unwrap();
        // Packets that a change of keys overtakes cannot be read.
        assert!(
            jitter > 0 || stats.forged == 0,
            "seed {seed}: unreadable packets"
        );
        rebuilt += stats.packets_rebuilt;
    }
    (sides[0].sent.iter().sum(), rebuilt)
}

#[test]
fn every_promise_holds_on_random_links() {
    let from: u64 = std::env::var("SEED").map_or(1, |s| s.parse().unwrap());
    let count: u64 = std::env::var("SEEDS").map_or(4, |s| s.parse().unwrap());
    let mut total = (0, 0);
    for seed in from..from + count {
        let (sent, rebuilt) = run(seed);
        total = (total.0 + sent, total.1 + rebuilt);
    }
    assert!(total.0 > 0 && total.1 > 0, "{total:?}");
    eprintln!("sent, rebuilt: {total:?}");
}
