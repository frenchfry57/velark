//! Compare echo latency with all transports interleaved in random order.
//!
//! Running each transport in one long stretch lets a scheduler or thermal
//! event land on a single one. Here every block visits each transport once in a
//! fresh random order. Two identical Quinn arms show the noise floor: a
//! difference no larger than theirs is not evidence.
use std::{
    hash::{BuildHasher, Hasher},
    time::{Duration, Instant},
};
use tokio::net::UdpSocket;
use velark::{
    session::{Event, Receiver, Sender, split},
    tls::Error,
    wire::Mode,
};
mod support;

const SIZE: usize = 256;
const BLOCKS: usize = 100;
const WARMUP: usize = 20;
const SAMPLES: usize = 200;
const NAMES: [&str; 4] = ["udp", "quinn", "quinn-control", "velark"];
const BASELINE: usize = 1;

fn payload(i: u64) -> [u8; SIZE] {
    let mut p = [0x55; SIZE];
    p[..8].copy_from_slice(&i.to_be_bytes());
    p
}

enum Link {
    Udp(UdpSocket, UdpSocket),
    Quinn(quinn::Connection, quinn::Connection),
    Velark(Box<[(Sender, Receiver); 2]>),
}
impl Link {
    async fn udp() -> Result<Self, Error> {
        let a = UdpSocket::bind("127.0.0.1:0").await?;
        let b = UdpSocket::bind("127.0.0.1:0").await?;
        a.connect(b.local_addr()?).await?;
        b.connect(a.local_addr()?).await?;
        Ok(Self::Udp(a, b))
    }
    async fn quinn() -> Result<Self, Error> {
        let (a, b) = support::pair().await?;
        Ok(Self::Quinn(a, b))
    }
    async fn velark() -> Result<Self, Error> {
        let (a, b) = support::pair().await?;
        Ok(Self::Velark(Box::new([split(a), split(b)])))
    }

    /// One round trip. Every reply is checked outside the timed section.
    async fn echo(&mut self, data: &[u8; SIZE]) -> Result<Duration, Error> {
        let start;
        let elapsed;
        let ok = match self {
            Self::Udp(a, b) => {
                let mut buf = [0; SIZE + 1];
                start = Instant::now();
                a.send(data).await?;
                let n = b.recv(&mut buf).await?;
                b.send(&buf[..n]).await?;
                let n = a.recv(&mut buf).await?;
                elapsed = start.elapsed();
                &buf[..n] == data
            }
            Self::Quinn(a, b) => {
                start = Instant::now();
                a.send_datagram(bytes::Bytes::copy_from_slice(data))?;
                b.send_datagram(b.read_datagram().await?)?;
                let reply = a.read_datagram().await?;
                elapsed = start.elapsed();
                reply.as_ref() == data
            }
            Self::Velark(ends) => {
                let [(at, ar), (bt, br)] = ends.as_mut();
                start = Instant::now();
                at.send(1, Mode::Latest, data)?;
                let Event::Data(request) = br.recv().await? else {
                    return Err("bad request".into());
                };
                bt.send(1, Mode::Latest, &request.payload)?;
                let Event::Data(reply) = ar.recv().await? else {
                    return Err("bad reply".into());
                };
                elapsed = start.elapsed();
                reply.payload.as_ref() == data
            }
        };
        if ok {
            Ok(elapsed)
        } else {
            Err("corrupt echo".into())
        }
    }
}

/// Nearest rank in microseconds. `per_mille` is 500 for the median.
fn rank(sorted: &[Duration], per_mille: usize) -> f64 {
    let index = (sorted.len() * per_mille).div_ceil(1000).max(1) - 1;
    sorted[index].as_nanos() as f64 / 1000.0
}

/// Random visiting order. This only needs to vary, not to be unpredictable.
fn shuffled() -> [usize; NAMES.len()] {
    let mut order = std::array::from_fn(|i| i);
    for i in (1..order.len()).rev() {
        let random = std::hash::RandomState::new().build_hasher().finish();
        order.swap(i, (random % (i as u64 + 1)) as usize);
    }
    order
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    tokio::time::timeout(Duration::from_secs(120), run()).await?
}

async fn run() -> Result<(), Error> {
    let csv = std::env::args().any(|arg| arg == "--csv");
    let mut links = [
        Link::udp().await?,
        Link::quinn().await?,
        Link::quinn().await?,
        Link::velark().await?,
    ];
    let mut blocks: [Vec<Vec<Duration>>; NAMES.len()] = Default::default();
    let mut id = 0;
    for _ in 0..BLOCKS {
        for arm in shuffled() {
            let mut samples = Vec::with_capacity(SAMPLES);
            for i in 0..WARMUP + SAMPLES {
                id += 1;
                let elapsed = links[arm].echo(&payload(id)).await?;
                if i >= WARMUP {
                    samples.push(elapsed);
                }
            }
            blocks[arm].push(samples);
        }
    }

    if csv {
        println!("transport,block,sample,rtt_ns");
        for (name, arm) in NAMES.iter().zip(&blocks) {
            for (b, block) in arm.iter().enumerate() {
                for (i, d) in block.iter().enumerate() {
                    println!("{name},{b},{i},{}", d.as_nanos());
                }
            }
        }
    }

    eprintln!("microseconds, {} echoes each", BLOCKS * SAMPLES);
    eprintln!("transport          p50      p95      p99    p99.9");
    for (name, arm) in NAMES.iter().zip(&blocks) {
        let mut all: Vec<_> = arm.iter().flatten().copied().collect();
        all.sort_unstable();
        let [a, b, c, d] = [500, 950, 990, 999].map(|p| rank(&all, p));
        eprintln!("{name:<14} {a:>8.2} {b:>8.2} {c:>8.2} {d:>8.2}");
    }

    // Pair neighbours in time so slow drift cancels out.
    eprintln!("\nper-block difference from quinn, lower quartile / median / upper quartile");
    for (arm, name) in NAMES.iter().enumerate().skip(BASELINE + 1) {
        for per_mille in [500, 950] {
            let mut deltas: Vec<f64> = (0..BLOCKS)
                .map(|b| {
                    let [x, y] = [arm, BASELINE].map(|arm| {
                        let mut block = blocks[arm][b].clone();
                        block.sort_unstable();
                        rank(&block, per_mille)
                    });
                    x - y
                })
                .collect();
            deltas.sort_unstable_by(f64::total_cmp);
            let [low, mid, high] = [1, 2, 3].map(|q| deltas[BLOCKS * q / 4]);
            let p = per_mille / 10;
            eprintln!("{name:<14} p{p} {low:>+7.2} {mid:>+7.2} {high:>+7.2}");
        }
    }
    Ok(())
}
