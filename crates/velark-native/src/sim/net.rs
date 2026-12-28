//! A discrete-event network: impaired links, a shared bottleneck, competing flows.
use crate::time::{Duration, Instant};
use crate::{
    channel::ChannelConfig,
    connection::{Connection, Fatal, Sent, Tuning},
    handshake::Keys,
    wire::{BASE_DATAGRAM, MAX_DATAGRAM},
};
use std::collections::BTreeMap;
use velark_sys::Zeroizing;

pub const MS: Duration = Duration::from_millis(1);

pub struct Rng(pub u64);
impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    pub fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
    pub fn chance(&mut self, percent: f64) -> bool {
        self.unit() * 100.0 < percent
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Loss {
    /// Independent loss, in percent.
    Random(f64),
    /// Gilbert-Elliott: average loss in percent and mean length of a burst.
    Burst(f64, f64),
    /// The same by the clock, like a radio that is gone for a moment: share of the time in
    /// percent and mean length of an outage. A sender that waits sits it out.
    Outage(f64, Duration),
}

#[derive(Clone, Copy, Debug)]
pub struct Link {
    /// One way.
    pub delay: Duration,
    /// Extra delay, uniform per packet, so packets overtake each other.
    pub jitter: Duration,
    pub loss: Loss,
    pub duplicate: f64,
    /// Bytes per second in each direction, with a drop-tail queue.
    pub rate: Option<f64>,
    pub queue: Duration,
    /// The line hands packets on only at certain moments, as many radio links do: the least and the
    /// most time between two of them. Zero for a line that does not.
    pub hold: [Duration; 2],
    /// Larger datagrams vanish.
    pub mtu: usize,
}
impl Link {
    pub fn clean(delay: Duration) -> Self {
        Self {
            delay,
            jitter: Duration::ZERO,
            loss: Loss::Random(0.0),
            duplicate: 0.0,
            rate: None,
            queue: Duration::ZERO,
            hold: [Duration::ZERO; 2],
            mtu: MAX_DATAGRAM,
        }
    }
}

/// One message as it arrived.
#[derive(Clone, Copy, Debug)]
pub struct Got {
    pub channel: u8,
    pub number: u32,
    pub len: usize,
    pub at: Instant,
}

pub enum End {
    Conn(Box<Connection>),
    /// A plain AIMD bulk sender, standing in for a TCP flow.
    Reno(Reno),
    RenoSink {
        bytes: u64,
    },
}

/// Ends `2n` and `2n + 1` talk to each other. Even ends share one bottleneck
/// towards odd ends, and odd ends another one back.
pub struct Net {
    pub now: Instant,
    pub start: Instant,
    pub ends: Vec<End>,
    pub link: Link,
    pub rng: Rng,
    order: u64,
    flying: BTreeMap<(Instant, u64), (usize, Vec<u8>)>,
    busy: [Instant; 2],
    /// When each direction hands packets on next.
    turn: [Instant; 2],
    in_burst: [bool; 2],
    /// The outages of each direction so far, and the last one may lie ahead.
    pub outages: [Vec<(Instant, Instant)>; 2],
    /// Only for these, so that they do not depend on what is sent.
    fates: [Rng; 2],
    pub worst_queue: Duration,
    pub packets: Vec<u64>,
    pub bytes: Vec<u64>,
    /// How many packets of each length every end has sent.
    pub lengths: Vec<BTreeMap<usize, u64>>,
    /// Packets dropped by the bottleneck queue, per sending end.
    pub overflowed: Vec<u64>,
    pub inbox: Vec<Vec<Got>>,
}
impl Net {
    pub fn new(channels: &[ChannelConfig], link: Link, seed: u64) -> Self {
        let now = Instant::now();
        let mut net = Self {
            now,
            start: now,
            ends: vec![],
            link,
            rng: Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1),
            order: 0,
            flying: BTreeMap::new(),
            busy: [now; 2],
            turn: [now; 2],
            in_burst: [false; 2],
            outages: Default::default(),
            fates: [1, 2]
                .map(|way| Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15).rotate_left(way) | 1)),
            worst_queue: Duration::ZERO,
            packets: vec![],
            bytes: vec![],
            lengths: vec![],
            overflowed: vec![],
            inbox: vec![],
        };
        net.add_pair(channels, seed);
        net
    }
    pub fn add_pair(&mut self, channels: &[ChannelConfig], seed: u64) {
        let now = self.now;
        let end = |send: u8, recv: u8| {
            let keys = Keys {
                send: Zeroizing::new([send; 32]),
                recv: Zeroizing::new([recv; 32]),
                transcript: vec![1],
                remote_cid: 7,
            };
            let tuning = Tuning {
                idle: Duration::from_secs(15),
                keepalive: None,
                max_datagram: 1452,
                padding: 0,
                session_queue_bytes: usize::MAX,
            };
            End::Conn(Box::new(Connection::new(
                now, &keys, channels, tuning, seed,
            )))
        };
        self.push(end(1, 2));
        self.push(end(2, 1));
    }
    /// A competing bulk flow. Returns the index of its receiving end.
    pub fn add_reno(&mut self) -> usize {
        self.add_rival(false)
    }
    /// With `cubic` it grows as most systems do today.
    pub fn add_rival(&mut self, cubic: bool) -> usize {
        self.push(End::Reno(Reno {
            cubic: cubic.then_some((self.now, 0.0)),
            ..Reno::new(self.now)
        }));
        self.push(End::RenoSink { bytes: 0 });
        let sink = self.ends.len() - 1;
        self.flush(sink - 1);
        sink
    }
    fn push(&mut self, end: End) {
        self.ends.push(end);
        self.packets.push(0);
        self.bytes.push(0);
        self.lengths.push(BTreeMap::new());
        self.overflowed.push(0);
        self.inbox.push(vec![]);
    }
    pub fn conn(&mut self, end: usize) -> &mut Connection {
        match &mut self.ends[end] {
            End::Conn(c) => c,
            _ => panic!("end {end} is not ours"),
        }
    }
    pub fn sunk(&self, end: usize) -> u64 {
        match &self.ends[end] {
            End::RenoSink { bytes } => *bytes,
            _ => panic!("end {end} is no sink"),
        }
    }
    fn unlucky(&mut self, way: usize, at: Instant) -> bool {
        match self.link.loss {
            Loss::Random(p) => self.rng.chance(p),
            Loss::Burst(average, length) => {
                let leave = 100.0 / length;
                let enter = leave * average / (100.0 - average);
                let flip = if self.in_burst[way] { leave } else { enter };
                self.in_burst[way] ^= self.rng.chance(flip);
                self.in_burst[way]
            }
            Loss::Outage(share, length) => {
                while self.outages[way].last().is_none_or(|o| o.1 <= at) {
                    let mut after = |mean: f64| {
                        Duration::from_secs_f64(-mean * (1.0 - self.fates[way].unit()).ln())
                    };
                    let mean = length.as_secs_f64();
                    let from = self.outages[way].last().map_or(self.start, |o| o.1)
                        + after(mean * (100.0 - share) / share);
                    let until = from + after(mean);
                    self.outages[way].push((from, until));
                }
                self.outages[way].last().is_some_and(|o| o.0 <= at)
            }
        }
    }
    /// When a packet that is there at `at` gets out at the other end.
    fn handed_on(&mut self, way: usize, at: Instant) -> Instant {
        let [least, most] = self.link.hold;
        if most.is_zero() {
            return at;
        }
        while self.turn[way] < at {
            let more = (most - least).as_secs_f64() * self.fates[way].unit();
            self.turn[way] += least + Duration::from_secs_f64(more);
        }
        self.turn[way]
    }
    fn launch(&mut self, from: usize, packet: Vec<u8>) {
        let way = from % 2;
        self.packets[from] += 1;
        self.bytes[from] += packet.len() as u64;
        *self.lengths[from].entry(packet.len()).or_default() += 1;
        let mut leave = self.now;
        if let Some(rate) = self.link.rate {
            let wait = self.busy[way].saturating_duration_since(self.now);
            if wait > self.link.queue {
                self.overflowed[from] += 1;
                return;
            }
            self.worst_queue = self.worst_queue.max(wait);
            leave = self.now + wait + Duration::from_secs_f64(packet.len() as f64 / rate);
            self.busy[way] = leave;
        }
        if packet.len() > self.link.mtu {
            return;
        }
        // Random loss strikes after the queue, as on a radio hop.
        if self.unlucky(way, leave) {
            return;
        }
        let copies = 1 + u64::from(self.rng.chance(self.link.duplicate));
        for _ in 0..copies {
            let jitter = match self.link.jitter.as_nanos() {
                0 => 0,
                j => self.rng.next() % j,
            };
            let at = self.handed_on(way, leave + self.link.delay + Duration::from_nanos(jitter));
            self.order += 1;
            self.flying
                .insert((at, self.order), (from ^ 1, packet.clone()));
        }
    }
    pub fn flush(&mut self, end: usize) {
        let mut out = [0; MAX_DATAGRAM];
        loop {
            let packet = match &mut self.ends[end] {
                End::Conn(c) => c
                    .poll_transmit(self.now, &mut out)
                    .map(|n| out[..n].to_vec()),
                End::Reno(r) => r.poll(self.now),
                End::RenoSink { .. } => None,
            };
            let Some(packet) = packet else { return };
            self.launch(end, packet);
        }
    }
    pub fn send(&mut self, end: usize, channel: u8, payload: &[u8]) -> bool {
        let mut out = [0; MAX_DATAGRAM];
        let now = self.now;
        match self
            .conn(end)
            .send(now, channel, payload, false, &mut out, |_| {})
        {
            Ok(Sent::Datagram(n)) => self.launch(end, out[..n].to_vec()),
            Ok(Sent::Queued) => self.flush(end),
            Err(_) => return false,
        }
        true
    }
    /// Advance to `until`, processing packets and timers in order.
    pub fn run(&mut self, until: Instant) -> Result<(), Fatal> {
        let mut still = 0;
        loop {
            let packet = self.flying.keys().next().map(|(t, _)| *t);
            let mut timer = until + MS;
            for e in &self.ends {
                let at = match e {
                    End::Conn(c) => {
                        assert!(c.due() <= c.next_timeout(), "woken too late");
                        c.next_timeout()
                    }
                    End::Reno(r) => r.timeout(),
                    End::RenoSink { .. } => continue,
                };
                timer = timer.min(at.max(self.now));
            }
            let next = packet.map_or(timer, |p| p.min(timer));
            still = if next == self.now { still + 1 } else { 0 };
            assert!(still < 100_000, "busy without progress");
            if next > until {
                self.now = until;
                return Ok(());
            }
            self.now = next;
            if packet == Some(next) {
                let Some((_, (to, bytes))) = self.flying.pop_first() else {
                    continue;
                };
                self.arrive(to, bytes)?;
                self.flush(to);
            } else {
                for i in 0..self.ends.len() {
                    match &mut self.ends[i] {
                        End::Conn(c) if c.next_timeout() <= next => c.on_timeout(next)?,
                        End::Reno(r) if r.timeout() <= next => r.on_timeout(next),
                        _ => continue,
                    }
                    self.flush(i);
                }
            }
        }
    }
    fn arrive(&mut self, to: usize, mut bytes: Vec<u8>) -> Result<(), Fatal> {
        let now = self.now;
        match &mut self.ends[to] {
            End::Conn(c) => {
                let inbox = &mut self.inbox[to];
                if let Some(plain) = c.open(now, &mut bytes) {
                    c.process(now, plain, |channel, m| {
                        inbox.push(Got {
                            channel,
                            number: number(m),
                            len: m.len(),
                            at: now,
                        })
                    })?;
                }
            }
            End::Reno(r) => r.on_ack(now, u32::from_be_bytes(bytes[..4].try_into().unwrap())),
            End::RenoSink { bytes: total } => {
                *total += bytes.len() as u64;
                bytes.truncate(40);
                self.launch(to, bytes);
            }
        }
        Ok(())
    }
    pub fn run_for(&mut self, d: Duration) {
        self.run(self.now + d).expect("session stays healthy");
    }
}

pub fn numbered(i: u32, len: usize) -> Vec<u8> {
    let mut v = i.to_be_bytes().to_vec();
    v.resize(len.max(4), i as u8);
    v
}
fn number(m: &[u8]) -> u32 {
    let n = u32::from_be_bytes(m[..4].try_into().unwrap());
    assert!(m[4..].iter().all(|b| *b == n as u8), "payload intact");
    n
}

/// Slow start, one halving per round trip of loss, one packet more per round trip.
pub struct Reno {
    next: u32,
    flight: BTreeMap<u32, Instant>,
    window: f64,
    threshold: f64,
    recover: u32,
    rtt: Duration,
    progress: Instant,
    /// Since when it grows again and how large the window was before, as in RFC 9438.
    cubic: Option<(Instant, f64)>,
}
impl Reno {
    fn new(now: Instant) -> Self {
        Self {
            next: 0,
            flight: BTreeMap::new(),
            window: 10.0,
            threshold: f64::MAX,
            recover: 0,
            rtt: 100 * MS,
            progress: now,
            cubic: None,
        }
    }
    fn poll(&mut self, now: Instant) -> Option<Vec<u8>> {
        if self.flight.len() as f64 >= self.window.floor() {
            return None;
        }
        self.flight.insert(self.next, now);
        let mut packet = self.next.to_be_bytes().to_vec();
        packet.resize(BASE_DATAGRAM, 0);
        self.next += 1;
        Some(packet)
    }
    fn on_ack(&mut self, now: Instant, seq: u32) {
        self.progress = now;
        if let Some(at) = self.flight.remove(&seq) {
            self.rtt = (self.rtt * 7 + (now - at)) / 8;
            self.window += if self.window < self.threshold {
                1.0
            } else {
                let reno = 1.0 / self.window;
                self.cubic.map_or(reno, |(since, top)| {
                    let t = (now - since + self.rtt).as_secs_f64();
                    let target = 0.4 * (t - (top * 0.3 / 0.4).cbrt()).powi(3) + top;
                    let target = target.min(self.window * 1.5);
                    ((target - self.window) / self.window).max(reno)
                })
            };
        }
        while let Some((&first, _)) = self.flight.first_key_value()
            && first + 3 <= seq
        {
            self.flight.remove(&first);
            if first >= self.recover {
                self.recover = self.next;
                let keep = if self.cubic.is_some() { 0.7 } else { 0.5 };
                self.cubic = self.cubic.map(|_| (now, self.window));
                self.window = (self.window * keep).max(2.0);
                self.threshold = self.window;
            }
        }
    }
    fn timeout(&self) -> Instant {
        self.progress + self.rtt * 2 + 200 * MS
    }
    fn on_timeout(&mut self, now: Instant) {
        self.progress = now;
        self.flight.clear();
        self.recover = self.next;
        self.threshold = (self.window / 2.0).max(2.0);
        self.window = 2.0;
    }
}
