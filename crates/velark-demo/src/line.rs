//! A bad line on one computer: a relay between a player and the server that loses, delays
//! and holds up packets. It sees only what a router would, encrypted datagrams.
use std::{
    collections::BTreeMap,
    io,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    time::{Duration, Instant},
};
use tokio::{net::UdpSocket, sync::watch, task::JoinHandle, time::sleep_until};
use velark_sys::{FineTimer, udp};

/// What the line does to packets, the same in both directions. By default nothing.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Weather {
    /// Percent of the packets, chosen by chance.
    pub loss: f64,
    /// Each way, so the round trip gets twice as much longer.
    pub delay: Duration,
    /// Up to this much more, by chance, so packets overtake each other.
    pub jitter: Duration,
    /// Bits a second, or 0 for no limit.
    pub rate: u64,
}
impl Weather {
    pub const BAD: Self = Self {
        loss: 20.0,
        delay: Duration::from_millis(40),
        jitter: Duration::from_millis(10),
        rate: 20_000_000,
    };
}

/// A queue in front of the slow part holds this much. What does not fit is lost.
const QUEUE: Duration = Duration::from_millis(100);
/// IPv4 and UDP headers.
const HEADERS: usize = 28;
const BUFFER: usize = 1 << 20;

/// Runs until it is dropped.
pub struct Line {
    /// Dial this in place of the server.
    pub addr: SocketAddr,
    weather: watch::Sender<Weather>,
    task: JoinHandle<()>,
}
impl Line {
    /// For one player. Several need one each.
    pub async fn start(server: SocketAddr, weather: Weather) -> io::Result<Self> {
        let front = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let any: SocketAddr = match server {
            SocketAddr::V4(_) => (Ipv4Addr::UNSPECIFIED, 0).into(),
            SocketAddr::V6(_) => (Ipv6Addr::UNSPECIFIED, 0).into(),
        };
        let back = UdpSocket::bind(any).await?;
        back.connect(server).await?;
        // The relay should lose only what it is told to. A smaller buffer is no reason to stop.
        let _ = udp::set_receive_buffer(&front, BUFFER);
        let _ = udp::set_receive_buffer(&back, BUFFER);
        let mut seed = [0; 8];
        velark_sys::random(&mut seed)?;
        let addr = front.local_addr()?;
        let (weather, now) = watch::channel(weather);
        let task = tokio::spawn(relay(
            front,
            back,
            now,
            Chance(u64::from_le_bytes(seed) | 1),
        ));
        Ok(Self {
            addr,
            weather,
            task,
        })
    }
    pub fn weather(&self) -> Weather {
        *self.weather.borrow()
    }
    /// From the next packet on.
    pub fn change(&self, weather: Weather) {
        self.weather.send_replace(weather);
    }
}
impl Drop for Line {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn relay(
    front: UdpSocket,
    back: UdpSocket,
    weather: watch::Receiver<Weather>,
    mut chance: Chance,
) {
    // Otherwise a delay of 40 ms on Windows is one of up to 55.
    let _fine = FineTimer::request();
    let mut player = None;
    // The next free moment of the slow part, up and down.
    let mut free = [Instant::now(); 2];
    // By the time that they leave, and counted, since two can leave at once.
    let mut held = BTreeMap::<(Instant, u64), (bool, Vec<u8>)>::new();
    let mut count = 0u64;
    let (mut a, mut b) = (vec![0; 1 << 16], vec![0; 1 << 16]);
    loop {
        let now = Instant::now();
        while let Some(first) = held.first_entry()
            && first.key().0 <= now
        {
            let (up, packet) = first.remove();
            // What the system does not take is lost, as elsewhere.
            let _ = match (up, player) {
                (true, _) => back.try_send(&packet),
                (false, Some(player)) => front.try_send_to(&packet, player),
                (false, None) => Ok(0),
            };
        }
        let next = held.first_key_value().map(|(&(at, _), _)| at);
        let (up, packet) = tokio::select! {
            got = front.recv_from(&mut a) => match got {
                Ok((n, from)) => {
                    // The player dials from another port after a lost session.
                    player = Some(from);
                    (true, &a[..n])
                }
                Err(_) => continue,
            },
            // An error tells that nobody listens. The player will notice.
            got = back.recv(&mut b) => match got {
                Ok(n) => (false, &b[..n]),
                Err(_) => continue,
            },
            () = sleep_until(next.unwrap_or(now).into()), if next.is_some() => continue,
        };
        let now = Instant::now();
        let weather = *weather.borrow();
        if chance.next() * 100.0 < weather.loss {
            continue;
        }
        let mut at = now;
        if weather.rate > 0 {
            let free = &mut free[usize::from(up)];
            let start = now.max(*free);
            if start - now > QUEUE {
                continue;
            }
            let bits = (packet.len() + HEADERS) as f64 * 8.0;
            *free = start + Duration::from_secs_f64(bits / weather.rate as f64);
            at = *free;
        }
        at += weather.delay + weather.jitter.mul_f64(chance.next());
        count += 1;
        held.insert((at, count), (up, packet.to_vec()));
    }
}

/// xorshift64*, good enough for dice that nobody bets on.
struct Chance(u64);
impl Chance {
    /// From 0 to below 1.
    fn next(&mut self) -> f64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        (self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 11) as f64 / (1u64 << 53) as f64
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::{sleep, timeout};

    /// Sends 400 packets through it, at least 1 ms apart. Returns how many came, the shortest
    /// time that one took, and how long the sending took.
    async fn through(weather: Weather) -> (usize, Duration, Duration) {
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let line = Line::start(server.local_addr().unwrap(), weather)
            .await
            .unwrap();
        let player = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let start = Instant::now();
        let send = async {
            for _ in 0..400 {
                let at = start.elapsed().as_micros() as u64;
                let packet = at.to_be_bytes();
                player.send_to(&packet, line.addr).await.unwrap();
                sleep(Duration::from_millis(1)).await;
            }
            start.elapsed()
        };
        let receive = async {
            let (mut count, mut fastest, mut packet) = (0, Duration::MAX, [0; 8]);
            let quiet = Duration::from_secs(1);
            while let Ok(got) = timeout(quiet, server.recv(&mut packet)).await {
                got.unwrap();
                let sent = Duration::from_micros(u64::from_be_bytes(packet));
                fastest = fastest.min(start.elapsed().saturating_sub(sent));
                count += 1;
            }
            (count, fastest)
        };
        let (took, (count, fastest)) = tokio::join!(send, receive);
        (count, fastest, took)
    }

    #[tokio::test]
    async fn a_line_loses_and_delays_what_it_is_told_to() {
        let (count, ..) = through(Weather::default()).await;
        assert_eq!(count, 400);
        let weather = Weather {
            loss: 50.0,
            delay: Duration::from_millis(30),
            ..Weather::default()
        };
        let (count, fastest, _) = through(weather).await;
        // Outside this once in 10^9 runs.
        assert!((139..=261).contains(&count), "{count}");
        assert!(fastest >= weather.delay, "{fastest:?}");
    }

    #[tokio::test]
    async fn a_slow_line_drops_what_does_not_fit() {
        // 36 bytes with headers are 10 ms at this rate.
        let weather = Weather {
            rate: 28_800,
            ..Weather::default()
        };
        let (count, _, took) = through(weather).await;
        // What fits in the time, the queue, and one at each end.
        let most = (took + QUEUE).as_millis() / 10 + 2;
        assert!(count >= 10 && count as u128 <= most, "{count} of {most}");
    }
}
