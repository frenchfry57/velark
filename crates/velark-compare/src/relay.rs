//! A UDP relay between one client and one server that delays and loses packets.
use std::{
    io,
    net::{SocketAddr, UdpSocket},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

/// IPv4 and UDP headers of each packet.
const HEADERS: usize = 28;

#[derive(Clone, Copy, Debug)]
pub struct Path {
    pub one_way: Duration,
    /// Average loss in percent.
    pub loss: f64,
    /// Lose everything for this long on average, instead of single packets. Outages come
    /// and go with time, so a sender that falls silent does not prolong one.
    pub outage: Option<Duration>,
}

/// xorshift64*, so that every transport meets the same sequence of losses.
struct Rng(u64);
impl Rng {
    /// Between 0 and 1.
    fn unit(&mut self) -> f64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        let x = self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 11;
        x as f64 / (1u64 << 53) as f64
    }
    fn chance(&mut self, percent: f64) -> bool {
        self.unit() * 100.0 < percent
    }
    /// Exponentially distributed, so the end is never foreseeable.
    fn wait(&mut self, mean: Duration) -> Duration {
        mean.mul_f64(-(1.0 - self.unit()).ln())
    }
}

#[derive(Default)]
pub struct Control {
    /// Losses begin once this is set. The delay applies from the start.
    pub lossy: AtomicBool,
    stop: AtomicBool,
    /// Bytes that entered the relay in either direction since then, as IPv4 packets.
    pub bytes: AtomicU64,
}

pub struct Relay {
    pub addr: SocketAddr,
    pub control: Arc<Control>,
}
impl Relay {
    pub fn start(server: SocketAddr, path: Path, seed: u64) -> io::Result<Self> {
        let front = UdpSocket::bind("127.0.0.1:0")?;
        let back = UdpSocket::bind("127.0.0.1:0")?;
        back.connect(server)?;
        let addr = front.local_addr()?;
        let control = Arc::new(Control::default());
        let client = Arc::new(Mutex::new(None));
        for up in [true, false] {
            let from = if up { &front } else { &back }.try_clone()?;
            let to = if up { &back } else { &front }.try_clone()?;
            // Only to notice the end. Delivery does not depend on it.
            from.set_read_timeout(Some(Duration::from_millis(200)))?;
            let (queue, due) = mpsc::channel::<(Instant, Vec<u8>)>();
            let (control, learned) = (control.clone(), client.clone());
            thread::spawn(move || {
                receive(
                    &from,
                    &control,
                    path,
                    seed + u64::from(up),
                    &queue,
                    |addr| {
                        if up {
                            *learned.lock().unwrap() = Some(addr);
                        }
                    },
                );
            });
            let client = client.clone();
            thread::spawn(move || {
                // The delay is constant, so packets leave in the order they came.
                for (at, packet) in due {
                    thread::sleep(at.saturating_duration_since(Instant::now()));
                    // A closed port is the transport's concern, as on a real network.
                    let _ = if up {
                        to.send(&packet)
                    } else {
                        let client = *client.lock().unwrap();
                        client.map_or(Ok(0), |c| to.send_to(&packet, c))
                    };
                }
            });
        }
        Ok(Self { addr, control })
    }
}
impl Drop for Relay {
    fn drop(&mut self) {
        self.control.stop.store(true, Relaxed);
    }
}

fn receive(
    from: &UdpSocket,
    control: &Control,
    path: Path,
    seed: u64,
    queue: &mpsc::Sender<(Instant, Vec<u8>)>,
    seen: impl Fn(SocketAddr),
) {
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut losing = true;
    let mut flips: Option<Instant> = None;
    let mut buf = [0; 2048];
    while !control.stop.load(Relaxed) {
        let Ok((n, addr)) = from.recv_from(&mut buf) else {
            continue;
        };
        let at = Instant::now() + path.one_way;
        seen(addr);
        if control.lossy.load(Relaxed) {
            control.bytes.fetch_add((n + HEADERS) as u64, Relaxed);
            let lost = if let Some(outage) = path.outage {
                let now = Instant::now();
                let mut at = flips.unwrap_or(now);
                while at <= now {
                    losing = !losing;
                    let up = outage.mul_f64((100.0 - path.loss) / path.loss);
                    at += rng.wait(if losing { outage } else { up });
                }
                flips = Some(at);
                losing
            } else {
                rng.chance(path.loss)
            };
            if lost {
                continue;
            }
        }
        if queue.send((at, buf[..n].to_vec())).is_err() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Sends a packet every `every` and returns which of them arrived.
    fn arrivals(path: Path, count: u32, every: Duration) -> Vec<bool> {
        let server = UdpSocket::bind("127.0.0.1:0").unwrap();
        server
            .set_read_timeout(Some(Duration::from_millis(500)))
            .unwrap();
        let relay = Relay::start(server.local_addr().unwrap(), path, 7).unwrap();
        relay.control.lossy.store(true, Relaxed);
        let client = UdpSocket::bind("127.0.0.1:0").unwrap();
        let (start, to) = (Instant::now(), relay.addr);
        // Read meanwhile, or the server's socket buffer overflows.
        let control = relay.control.clone();
        let sender = thread::spawn(move || {
            for i in 0..count {
                thread::sleep((start + every * i).saturating_duration_since(Instant::now()));
                // On a busy machine the relay may fall behind. Wait for it, or its socket
                // buffer overflows as well.
                while u64::from(i) * 32 > control.bytes.load(Relaxed) + 100 * 32 {
                    thread::sleep(Duration::from_micros(100));
                }
                client.send_to(&i.to_be_bytes(), to).unwrap();
            }
        });
        let (mut got, mut buf) = (vec![false; count as usize], [0; 4]);
        while !sender.is_finished() || got.iter().all(|g| !g) {
            while server.recv(&mut buf).is_ok() {
                assert!(start.elapsed() >= path.one_way);
                got[u32::from_be_bytes(buf) as usize] = true;
            }
        }
        sender.join().unwrap();
        assert_eq!(relay.control.bytes.load(Relaxed), u64::from(count) * 32);
        got
    }
    fn lost(got: &[bool]) -> f64 {
        100.0 * got.iter().filter(|g| !**g).count() as f64 / got.len() as f64
    }

    #[test]
    fn loses_as_much_as_asked_and_delays_the_rest() {
        let path = Path {
            one_way: Duration::from_millis(30),
            loss: 20.0,
            outage: None,
        };
        let got = arrivals(path, 4000, Duration::from_micros(100));
        assert!((15.0..25.0).contains(&lost(&got)), "{} %", lost(&got));
    }
    #[test]
    fn an_outage_takes_neighbors_together() {
        let path = Path {
            one_way: Duration::from_millis(30),
            loss: 20.0,
            outage: Some(Duration::from_millis(20)),
        };
        let got = arrivals(path, 8000, Duration::from_micros(500));
        assert!((10.0..32.0).contains(&lost(&got)), "{} %", lost(&got));
        let runs = got.windows(2).filter(|w| w[0] && !w[1]).count();
        assert!(runs < 100, "{runs} separate outages in 4 s");
    }
}
