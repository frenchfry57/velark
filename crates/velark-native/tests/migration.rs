//! Sessions that change address, and attempts to abuse that.
use std::{
    net::SocketAddr,
    time::{Duration, Instant},
};
use velark_native::*;

const RELIABLE: u8 = 2;
const DATA_OVERHEAD: usize = 25;

fn addr(host: u8, port: u16) -> SocketAddr {
    ([192, 0, 2, host], port).into()
}
fn channels() -> Vec<ChannelConfig> {
    vec![ChannelConfig::latest(1), ChannelConfig::reliable(RELIABLE)]
}

type Packet = (SocketAddr, Vec<u8>);
struct Peer {
    end: Endpoint,
    got: Vec<Vec<u8>>,
    conn: Option<ConnId>,
    closed: bool,
}
impl Peer {
    fn new(now: Instant, config: Config) -> Self {
        Self {
            end: Endpoint::new(now, config).unwrap(),
            got: vec![],
            conn: None,
            closed: false,
        }
    }
    fn on(got: &mut Vec<Vec<u8>>, conn: &mut Option<ConnId>, closed: &mut bool, e: Event<'_>) {
        match e {
            Event::Message { payload, .. } => got.push(payload.to_vec()),
            Event::Connected { conn: c, .. } => *conn = Some(c),
            Event::Closed { .. } => *closed = true,
        }
    }
    fn feed(&mut self, now: Instant, from: SocketAddr, data: &[u8]) -> Vec<Packet> {
        let mut out = [0; MAX_DATAGRAM];
        let mut data = data.to_vec();
        let (got, conn, closed) = (&mut self.got, &mut self.conn, &mut self.closed);
        let reply = self.end.receive(now, from, &mut data, &mut out, |e| {
            Self::on(got, conn, closed, e)
        });
        let mut sent: Vec<_> = reply
            .map(|n| (from, out[..n].to_vec()))
            .into_iter()
            .collect();
        sent.extend(self.drain(now));
        sent
    }
    fn drain(&mut self, now: Instant) -> Vec<Packet> {
        let mut out = [0; MAX_DATAGRAM];
        std::iter::from_fn(|| {
            let (n, to) = self.end.poll_transmit(now, &mut out)?;
            Some((to, out[..n].to_vec()))
        })
        .collect()
    }
    fn tick(&mut self, now: Instant) -> Vec<Packet> {
        let (got, conn, closed) = (&mut self.got, &mut self.conn, &mut self.closed);
        self.end.on_timeout(now, |e| Self::on(got, conn, closed, e));
        self.drain(now)
    }
    fn send(&mut self, now: Instant, channel: u8, data: &[u8]) -> Vec<Packet> {
        let mut out = [0; MAX_DATAGRAM];
        let id = self.conn.unwrap();
        match self.end.send(now, id, channel, data, &mut out).unwrap() {
            (Sent::Datagram(n), to) => vec![(to, out[..n].to_vec())],
            (Sent::Queued, _) => self.drain(now),
        }
    }
}

struct World {
    now: Instant,
    client: Peer,
    server: Peer,
    /// Where the client sends from and can be reached.
    home: SocketAddr,
    server_addr: SocketAddr,
}
impl World {
    fn new() -> Self {
        let now = Instant::now();
        let (c, s) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let key = s.public();
        let server = Config::new(s, channels()).allow(c.public());
        let mut w = Self {
            now,
            client: Peer::new(now, Config::new(c, channels())),
            server: Peer::new(now, server),
            home: addr(1, 1000),
            server_addr: addr(9, 7000),
        };
        w.client.end.connect(now, w.server_addr, key).unwrap();
        let first = w.client.drain(now);
        w.settle(first, vec![]);
        assert!(w.client.conn.is_some() && w.server.conn.is_some());
        w
    }
    /// Deliver until silence. Packets to an address that is not `home` vanish.
    fn settle(&mut self, mut to_server: Vec<Packet>, mut to_client: Vec<Packet>) {
        while !(to_server.is_empty() && to_client.is_empty()) {
            let mut next = vec![];
            for (_, d) in to_server.drain(..) {
                next.extend(self.server.feed(self.now, self.home, &d));
            }
            for (to, d) in to_client.drain(..) {
                if to == self.home {
                    to_server.extend(self.client.feed(self.now, self.server_addr, &d));
                }
            }
            to_client = next;
        }
    }
    fn wait(&mut self, time: Duration) {
        let end = self.now + time;
        while self.now < end {
            self.now += Duration::from_millis(5);
            let (a, b) = (self.client.tick(self.now), self.server.tick(self.now));
            self.settle(a, b);
        }
    }
    fn seen_at(&self) -> SocketAddr {
        self.server.end.address(self.server.conn.unwrap()).unwrap()
    }
    fn migrations(&self) -> u64 {
        let id = self.server.conn.unwrap();
        self.server.end.stats(id).unwrap().migrations
    }
    fn works(&mut self) {
        self.client.got.clear();
        self.server.got.clear();
        let up = self.client.send(self.now, RELIABLE, b"up");
        let down = self.server.send(self.now, RELIABLE, b"down");
        self.settle(up, down);
        self.wait(Duration::from_millis(50));
        assert_eq!(self.server.got, [b"up"]);
        assert_eq!(self.client.got, [b"down"]);
    }
}

#[test]
fn a_moved_client_keeps_its_session_and_loses_no_reliable_data() {
    let mut w = World::new();
    w.works();
    // Everything in both directions disappears while the network changes.
    for i in 0..30u8 {
        w.client.send(w.now, RELIABLE, &[i; 700]);
        w.server.send(w.now, RELIABLE, &[i; 700]);
        w.now += Duration::from_millis(10);
    }
    w.client.got.clear();
    w.server.got.clear();
    w.home = addr(2, 2000);
    w.client.end.path_changed(w.now, w.client.conn.unwrap());
    let first = w.client.drain(w.now);
    w.settle(first, vec![]);
    assert_eq!(
        (w.seen_at(), w.migrations()),
        (w.home, 1),
        "no timer needed"
    );
    w.wait(Duration::from_millis(500));
    let all: Vec<_> = (0..30u8).map(|i| vec![i; 700]).collect();
    assert_eq!(w.client.got, all);
    assert_eq!(w.server.got, all);
    w.works();
    // And back again.
    w.home = addr(1, 1000);
    w.client.end.path_changed(w.now, w.client.conn.unwrap());
    let first = w.client.drain(w.now);
    w.settle(first, vec![]);
    w.works();
    assert_eq!(w.migrations(), 2);
}

#[test]
fn an_unnoticed_nat_change_heals_with_the_next_packet() {
    let mut w = World::new();
    w.home = addr(1, 1001);
    w.works();
    assert_eq!((w.seen_at(), w.migrations()), (w.home, 1));
}

#[test]
fn lost_challenges_are_repeated() {
    let mut w = World::new();
    w.home = addr(2, 2000);
    w.client.end.path_changed(w.now, w.client.conn.unwrap());
    let first = w.client.drain(w.now);
    for (_, d) in first {
        w.server.feed(w.now, w.home, &d);
    }
    assert_eq!(w.migrations(), 0);
    w.wait(Duration::from_secs(2));
    assert_eq!((w.seen_at(), w.migrations()), (w.home, 1));
}

#[test]
fn a_copied_packet_cannot_redirect_a_session() {
    let mut w = World::new();
    let victim = addr(66, 6666);
    for i in 0..50u8 {
        let up = w.client.send(w.now, 1, &[i; 100]);
        // The copy from the forged source wins the race against the original.
        for (_, d) in &up {
            let sent = w.server.feed(w.now, victim, d);
            let bytes =
                |to| -> usize { sent.iter().filter(|p| p.0 == to).map(|p| p.1.len()).sum() };
            assert!(bytes(victim) <= DATA_OVERHEAD + 9, "no amplification");
            w.settle(vec![], sent);
        }
        w.settle(up, vec![]);
        assert_eq!(w.seen_at(), w.home);
        let down = w.server.send(w.now, 1, b"private");
        assert!(down.iter().all(|p| p.0 == w.home));
        w.settle(vec![], down);
        w.wait(Duration::from_millis(5));
    }
    assert_eq!(w.migrations(), 0);
    w.works();
}

#[test]
fn a_challenge_counts_only_when_answered_from_its_own_address() {
    let mut w = World::new();
    let (victim, other) = (addr(66, 6666), addr(67, 6667));
    let up = w.client.send(w.now, 1, b"x");
    let challenge = w.server.feed(w.now, victim, &up[0].1);
    let (_, challenge) = challenge.iter().find(|p| p.0 == victim).unwrap();
    // The attacker forwards the challenge and the client answers it honestly.
    let answer = w.client.feed(w.now, w.server_addr, challenge);
    assert!(!answer.is_empty());
    for (i, (_, d)) in answer.iter().enumerate() {
        let from = if i % 2 == 0 { w.home } else { other };
        w.server.feed(w.now, from, d);
    }
    assert_eq!((w.seen_at(), w.migrations()), (w.home, 0));
}

#[test]
fn forged_old_and_replayed_packets_get_no_challenge() {
    let mut w = World::new();
    let elsewhere = addr(66, 6666);
    let old = w.client.send(w.now, 1, b"old").remove(0).1;
    let new = w.client.send(w.now, 1, b"new").remove(0).1;
    let mut forged = new.clone();
    *forged.last_mut().unwrap() ^= 1;
    assert!(w.server.feed(w.now, elsewhere, &forged).is_empty());
    let home = w.home;
    w.server.feed(w.now, home, &new);
    for d in [&new, &old] {
        let sent = w.server.feed(w.now, elsewhere, d);
        assert!(sent.iter().all(|p| p.0 == w.home));
    }
    assert_eq!(w.migrations(), 0);
}

#[test]
fn servers_and_unfinished_sessions_cannot_move() {
    let mut w = World::new();
    let down = w.server.send(w.now, 1, b"x").remove(0).1;
    let sent = w.client.feed(w.now, addr(66, 6666), &down);
    assert!(sent.is_empty() && w.client.got.is_empty());

    // The first authentic packet must come from the address that got the response. That
    // is what proves an address to a server which did not ask for a cookie.
    let now = w.now;
    for quick in [0, 50] {
        let (c, s) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let key = s.public();
        let mut client = Peer::new(now, Config::new(c.clone(), channels()));
        let mut config = Config::new(s, channels()).allow(c.public());
        config.quick_handshakes_per_second = quick;
        let mut server = Peer::new(now, config);
        client.end.connect(now, w.server_addr, key).unwrap();
        let mut packets = client.drain(now);
        let mut rounds = 0;
        while client.conn.is_none() {
            let reply = server.feed(now, w.home, &packets[0].1);
            packets = client.feed(now, w.server_addr, &reply[0].1);
            rounds += 1;
        }
        assert_eq!(rounds, if quick == 0 { 2 } else { 1 });
        assert!(server.feed(now, addr(66, 6666), &packets[0].1).is_empty());
        assert!(server.conn.is_none());
        server.feed(now, w.home, &packets[0].1);
        assert!(server.conn.is_some());
    }
}

#[test]
fn a_client_can_move_during_the_handshake() {
    let now = Instant::now();
    for quick in [0, 50] {
        let (c, s) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let mut client = Peer::new(now, Config::new(c.clone(), channels()));
        let mut config = Config::new(s.clone(), channels()).allow(c.public());
        config.quick_handshakes_per_second = quick;
        let mut server = Peer::new(now, config);
        let to = addr(9, 7000);
        let id = client.end.connect(now, to, s.public()).unwrap();
        let init = client.drain(now).remove(0).1;
        let reply = server.feed(now, addr(1, 1), &init).remove(0).1;
        if quick == 0 {
            client.feed(now, to, &reply);
        }
        // Otherwise the response went to the old address and got lost.
        client.end.path_changed(now, id);
        let mut packets = client.drain(now);
        while client.conn.is_none() {
            let reply = server.feed(now, addr(2, 2), &packets[0].1);
            packets = client.feed(now, to, &reply[0].1);
        }
        server.feed(now, addr(2, 2), &packets[0].1);
        assert!(server.conn.is_some());
    }
}

#[test]
fn silence_is_reported_only_while_a_reply_is_owed() {
    let mut w = World::new();
    let id = w.client.conn.unwrap();
    w.wait(Duration::from_millis(100));
    assert_eq!(w.client.end.unanswered_since(id), None);
    let sent = w.now;
    let up = w.client.send(w.now, 1, b"a");
    w.now += Duration::from_millis(3);
    w.client.send(w.now, 1, b"b");
    assert_eq!(w.client.end.unanswered_since(id), Some(sent));
    w.settle(up, vec![]);
    w.wait(Duration::from_millis(50));
    assert_eq!(w.client.end.unanswered_since(id), None);
}
