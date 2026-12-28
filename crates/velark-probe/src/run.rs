//! The client. It drives the measurement and keeps every clock reading it compares.
use crate::{
    measure::{Gaps, Transfer, Voice},
    proto::*,
    report::Results,
};
use std::{
    io,
    net::{IpAddr, SocketAddr},
    time::{Duration, Instant},
};
use tokio::{
    net::UdpSocket,
    time::{Interval, MissedTickBehavior},
};
use velark_native::{Config, ConnId, Identity, PublicKey, net::AsyncSocket};

/// Ticks between two probes, so ten a second.
const PROBE_EVERY: u32 = 5;
/// Ticks between two looks at the local address.
const LOOK_EVERY: u32 = 25;
/// Bulk messages queued before looking at the network again.
const PER_TURN: usize = 32;
const MOST_CHANGES: usize = 100;
/// The parts of a run, by which round trips are told apart.
pub const PHASES: [&str; 3] = ["idle", "during_upload", "during_download"];

pub struct Options {
    pub server: SocketAddr,
    pub key: PublicKey,
    pub identity: Identity,
    pub seconds: u16,
    /// Zero skips the bulk transfers.
    pub bulk_seconds: u16,
}

/// Round trips of one kind. Answers are matched against what was sent, so that a
/// strange peer can neither invent a time nor make this grow.
#[derive(Default)]
pub struct Trips {
    /// When each was sent, in which phase, and whether it came back.
    sent: Vec<(Instant, u8, bool)>,
    /// Milliseconds, by phase.
    pub times: [Vec<f64>; 3],
    /// Answers that overtook an earlier one.
    pub disorder: u32,
    highest: u32,
}
impl Trips {
    /// The head of the next one.
    fn next(&mut self, now: Instant, start: Instant, phase: u8) -> Stamp {
        let seq = self.sent.len() as u32;
        self.sent.push((now, phase, false));
        Stamp {
            seq,
            micros: now.saturating_duration_since(start).as_micros() as u64,
            phase,
        }
    }
    fn back(&mut self, data: &[u8], now: Instant) {
        let Some(stamp) = Stamp::read(data) else {
            return;
        };
        let Some((at, phase, seen)) = self.sent.get_mut(stamp.seq as usize) else {
            return;
        };
        if std::mem::replace(seen, true) {
            return;
        }
        let ms = now.saturating_duration_since(*at).as_secs_f64() * 1000.0;
        self.times[usize::from(*phase).min(2)].push(ms);
        self.disorder += u32::from(stamp.seq < self.highest);
        self.highest = self.highest.max(stamp.seq);
    }
    pub fn sent_in(&self, phase: usize) -> usize {
        self.sent
            .iter()
            .filter(|s| usize::from(s.1) == phase)
            .count()
    }
    fn all_back(&self) -> bool {
        self.sent.iter().all(|s| s.2)
    }
}

/// Everything that a run has seen so far.
pub struct Seen {
    pub pings: Trips,
    pub plain: Trips,
    pub events: Trips,
    pub voice: Voice,
    pub voice_sent: u32,
    pub gaps: Gaps,
    /// From the server, once voice stopped.
    pub report: Option<Report>,
    pub uploaded: Option<(u64, u64)>,
    pub download: Transfer,
    pub download_done: bool,
    /// Addresses of this client that the server saw it move to.
    pub migrations: u32,
    /// Largest datagram reached, up and down.
    pub datagram_up: usize,
    pub datagram_down: usize,
    /// What happened to the network, with seconds since the start.
    pub changes: Vec<(f64, String)>,
}

struct Client {
    socket: AsyncSocket,
    id: ConnId,
    server: SocketAddr,
    plain: UdpSocket,
    tick: Interval,
    ticks: u32,
    start: Instant,
    welcome: Option<(u16, Token)>,
    local: Option<IpAddr>,
    phase: u8,
    probing: bool,
    talking: bool,
    uploading: bool,
    seen: Seen,
}

/// Only for the test behind routers: ports given in the environment.
fn told(name: &str, i: usize) -> Option<u16> {
    std::env::var(name).ok()?.split_whitespace().nth(i)?.parse().ok()
}
fn own(server: SocketAddr, i: usize) -> SocketAddr {
    let mut at = any(server);
    at.set_port(told("PROBE_FROM", i).unwrap_or(0));
    at
}

/// The address this device would send to `server` from, without sending anything.
fn local_ip(server: SocketAddr) -> Option<IpAddr> {
    let socket = std::net::UdpSocket::bind(any(server)).ok()?;
    socket.connect(server).ok()?;
    Some(socket.local_addr().ok()?.ip())
}
/// Every address of the server's family, any port.
fn any(server: SocketAddr) -> SocketAddr {
    match server {
        SocketAddr::V4(_) => ([0; 4], 0).into(),
        SocketAddr::V6(_) => ([0; 8], 0).into(),
    }
}

impl Client {
    async fn connect(options: &Options) -> io::Result<Self> {
        let mut config = Config::new(options.identity.clone(), channels());
        config.idle_timeout = IDLE;
        config.keepalive = Some(Duration::from_secs(1));
        let server = options.server;
        let (socket, id) = AsyncSocket::connect(own(server, 0), server, options.key, config).await?;
        let mut tick = tokio::time::interval(FRAME);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        Ok(Self {
            socket,
            id,
            server,
            // Not connected, so that each send takes whatever route there is then.
            plain: UdpSocket::bind(own(server, 1)).await?,
            tick,
            ticks: 0,
            start: Instant::now(),
            welcome: None,
            local: local_ip(server),
            phase: 0,
            probing: false,
            talking: false,
            uploading: false,
            seen: Seen {
                pings: Trips::default(),
                plain: Trips::default(),
                events: Trips::default(),
                voice: Voice::default(),
                voice_sent: 0,
                gaps: Gaps::default(),
                report: None,
                uploaded: None,
                download: Transfer::default(),
                download_done: false,
                migrations: 0,
                datagram_up: 0,
                datagram_down: 0,
                changes: vec![],
            },
        })
    }

    fn note(&mut self, what: String) {
        let at = self.start.elapsed().as_secs_f64();
        eprintln!("{at:7.1} s  {what}");
        if self.seen.changes.len() < MOST_CHANGES {
            self.seen.changes.push((at, what));
        }
    }

    /// Wait for one thing to happen and deal with it.
    async fn step(&mut self) -> io::Result<()> {
        let mut inbox = vec![];
        let mut echo = [0; PING_LEN + 1];
        tokio::select! {
            r = self.socket.recv(|e| inbox.push(In::from(e))) => r?,
            // Without a network this fails, and the next probe tries again.
            Ok((n, from)) = self.plain.recv_from(&mut echo) => {
                self.plain_back(&echo[..n], from);
            }
            _ = self.tick.tick() => self.tick().await,
        }
        for event in inbox {
            match event {
                In::Message(_, channel, data, at) => self.message(channel, &data, at),
                In::Closed(_, reason) => {
                    let why = format!("the session ended: {reason:?}");
                    return Err(io::Error::new(io::ErrorKind::ConnectionAborted, why));
                }
                In::Connected(_) => {}
            }
        }
        if self.uploading {
            let chunk = [0; CHUNK];
            for _ in 0..PER_TURN {
                if self.socket.send(self.id, BULK, &chunk).await.is_err() {
                    break;
                }
            }
        }
        Ok(())
    }
    /// Run until `done` or for `limit`, and return whether it was done.
    async fn until(&mut self, limit: Duration, done: fn(&Seen) -> bool) -> io::Result<bool> {
        let end = Instant::now() + limit;
        while !done(&self.seen) && Instant::now() < end {
            self.step().await?;
        }
        Ok(done(&self.seen))
    }
    async fn run_for(&mut self, time: Duration) -> io::Result<()> {
        self.until(time, |_| false).await.map(drop)
    }
    /// Send, waiting while the queue is full.
    async fn send(&mut self, channel: u8, data: &[u8]) -> io::Result<()> {
        let end = Instant::now() + IDLE;
        loop {
            match self.socket.send(self.id, channel, data).await {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock && Instant::now() < end => {
                    self.step().await?;
                }
                result => return result,
            }
        }
    }

    async fn tick(&mut self) {
        self.ticks = self.ticks.wrapping_add(1);
        let now = Instant::now();
        if self.talking {
            let mut frame = [0; VOICE_LEN];
            Stamp {
                seq: self.seen.voice_sent,
                micros: now.saturating_duration_since(self.start).as_micros() as u64,
                phase: 0,
            }
            .write(&mut frame);
            if self.socket.send(self.id, VOICE, &frame).await.is_ok() {
                self.seen.voice_sent += 1;
            }
        }
        if self.probing && self.ticks.is_multiple_of(PROBE_EVERY) {
            self.probe(now).await;
        }
        if let Some(stats) = self.socket.endpoint().stats(self.id) {
            self.seen.datagram_up = self.seen.datagram_up.max(stats.datagram_size);
        }
        if self.ticks.is_multiple_of(LOOK_EVERY) {
            let local = local_ip(self.server);
            if local != self.local {
                let what = match (self.local, local) {
                    (_, None) => "this device lost its route to the server",
                    (None, _) => "this device has a route to the server again",
                    _ => "the local address changed",
                };
                self.local = local;
                self.note(what.into());
            }
        }
    }
    /// One ping over the session and, at the same moment, one plain echo.
    async fn probe(&mut self, now: Instant) {
        let Some((port, token)) = self.welcome else {
            return;
        };
        let mut ping = [0; PING_LEN];
        let stamp = self.seen.pings.next(now, self.start, self.phase);
        stamp.write(&mut ping);
        // A ping that cannot be sent counts as lost, as it would be.
        let _ = self.socket.send(self.id, PING, &ping).await;

        let mut plain = [0; PING_LEN];
        plain[..TOKEN_LEN].copy_from_slice(&token);
        let stamp = self.seen.plain.next(Instant::now(), self.start, self.phase);
        stamp.write(&mut plain[TOKEN_LEN..]);
        let to = SocketAddr::new(self.server.ip(), told("PROBE_ECHO", 0).unwrap_or(port));
        let _ = self.plain.send_to(&plain, to).await;

        if self.talking {
            let mut event = [0; Stamp::LEN];
            let stamp = self.seen.events.next(Instant::now(), self.start, 0);
            stamp.write(&mut event);
            let _ = self.socket.send(self.id, EVENTS, &event).await;
        }
    }
    fn plain_back(&mut self, data: &[u8], from: SocketAddr) {
        let Some((port, token)) = self.welcome else {
            return;
        };
        if from.port() == told("PROBE_ECHO", 0).unwrap_or(port)
            && data.len() == PING_LEN
            && let Some(rest) = data.strip_prefix(&token)
        {
            self.seen.plain.back(rest, Instant::now());
        }
    }

    fn message(&mut self, channel: u8, data: &[u8], at: Instant) {
        if let Some(gap) = self.seen.gaps.arrived(at) {
            let ms = gap.as_millis();
            self.note(format!("traffic stood still for {ms} ms"));
        }
        match channel {
            PING => self.seen.pings.back(data, at),
            EVENTS => self.seen.events.back(data, at),
            VOICE => {
                if let Some(stamp) = Stamp::read(data) {
                    self.seen.voice.arrived(at, stamp.micros);
                }
            }
            BULK => match data.first() {
                Some(0) => self.seen.download.arrived(at, data.len()),
                _ => self.seen.download_done = true,
            },
            CONTROL => match Control::decode(data) {
                Some(Control::Welcome { echo_port, token }) => {
                    self.welcome = Some((echo_port, token));
                }
                Some(Control::Voice(report)) => self.seen.report = Some(report),
                Some(Control::Uploaded { bytes, micros }) => {
                    self.seen.uploaded = Some((bytes, micros));
                }
                Some(Control::Status {
                    migrations,
                    datagram,
                }) => {
                    let down = &mut self.seen.datagram_down;
                    *down = (*down).max(datagram.into());
                    if migrations > self.seen.migrations {
                        self.seen.migrations = migrations;
                        self.note("the server followed this client to a new address".into());
                    }
                }
                _ => {}
            },
            _ => {}
        }
    }

    async fn measure(&mut self, seconds: u16, bulk_seconds: u16) -> io::Result<()> {
        self.send(CONTROL, &Control::Start { seconds }.encode())
            .await?;
        let end = Instant::now() + Duration::from_secs(10);
        while self.welcome.is_none() {
            if Instant::now() > end {
                return Err(io::Error::other("the server did not answer"));
            }
            self.step().await?;
        }
        eprintln!("measuring round trips, voice and events for {seconds} s");
        (self.probing, self.talking) = (true, true);
        self.run_for(Duration::from_secs(seconds.into())).await?;
        self.talking = false;
        // Let the last frames arrive before asking for the count.
        self.run_for(Duration::from_millis(500)).await?;
        self.send(CONTROL, &Control::Finish.encode()).await?;
        self.until(IDLE, |s| s.report.is_some()).await?;
        self.until(Duration::from_secs(10), |s| s.events.all_back())
            .await?;
        if bulk_seconds > 0 {
            self.bulk(Duration::from_secs(bulk_seconds.into())).await?;
        }
        self.probing = false;
        self.run_for(Duration::from_secs(1)).await
    }
    async fn bulk(&mut self, time: Duration) -> io::Result<()> {
        eprintln!("uploading for {} s", time.as_secs());
        (self.phase, self.uploading) = (1, true);
        self.run_for(time).await?;
        self.uploading = false;
        // The end mark follows the data, so the answer covers all of it.
        self.send(BULK, &[1]).await?;
        self.until(IDLE * 2, |s| s.uploaded.is_some()).await?;
        eprintln!("downloading for {} s", time.as_secs());
        self.phase = 2;
        let ms = time.as_millis() as u32;
        self.send(CONTROL, &Control::Download { ms }.encode())
            .await?;
        self.until(time + IDLE * 2, |s| s.download_done).await?;
        Ok(())
    }
}

/// Measure, and return what was seen even if the session ended early.
pub async fn run(options: Options) -> io::Result<Results> {
    let began = Instant::now();
    let mut client = Client::connect(&options).await?;
    let connected = began.elapsed();
    client.start = Instant::now();
    let failed = client
        .measure(options.seconds, options.bulk_seconds)
        .await
        .err();
    let _ = client.socket.close(client.id, 0).await;
    Ok(Results {
        server: options.server,
        connected,
        bulk: options.bulk_seconds > 0,
        failed: failed.map(|e| e.to_string()),
        seen: client.seen,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_answers_to_what_was_sent_count() {
        let start = Instant::now();
        let mut trips = Trips::default();
        let mut head = [[0; Stamp::LEN]; 2];
        for (phase, head) in head.iter_mut().enumerate() {
            trips.next(start, start, phase as u8).write(head);
        }
        let later = start + Duration::from_millis(30);
        trips.back(&head[1], later);
        trips.back(&head[1], later);
        trips.back(&[0xff; Stamp::LEN], later);
        trips.back(&[0; 3], later);
        assert!(!trips.all_back());
        trips.back(&head[0], later);
        assert_eq!(trips.times, [vec![30.0], vec![30.0], vec![]]);
        assert_eq!((trips.sent_in(0), trips.disorder), (1, 1));
        assert!(trips.all_back());
    }
}
