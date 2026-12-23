//! Handshakes that carry a message, and tokens that skip the address check.
use std::{
    net::SocketAddr,
    time::{Duration, Instant},
};
use velark_native::*;

const INIT: usize = 1200;
type Datagram = (SocketAddr, Vec<u8>);

#[derive(Debug, PartialEq, Clone)]
enum Got {
    Connected,
    Message(u8, Vec<u8>),
    Closed(CloseReason),
}
use Got::*;

fn addr(host: u8, port: u16) -> SocketAddr {
    ([192, 0, 2, host], port).into()
}
fn say(text: &str) -> Got {
    Message(1, text.into())
}

struct Peer {
    end: Endpoint,
    addr: SocketAddr,
    got: Vec<Got>,
    conn: Option<ConnId>,
    /// Answer every message with this one.
    answer: Option<&'static [u8]>,
}
impl Peer {
    fn new(now: Instant, addr: SocketAddr, config: Config) -> Self {
        Self {
            end: Endpoint::new(now, config).unwrap(),
            addr,
            got: vec![],
            conn: None,
            answer: None,
        }
    }
    fn take(&mut self) -> Vec<Got> {
        std::mem::take(&mut self.got)
    }
    fn feed(&mut self, now: Instant, from: SocketAddr, data: &[u8]) -> Vec<Datagram> {
        let mut out = [0; MAX_DATAGRAM];
        let (got, conn) = (&mut self.got, &mut self.conn);
        let mut asked = false;
        let mut data = data.to_vec();
        let reply = self
            .end
            .receive(now, from, &mut data, &mut out, |e| match e {
                Event::Connected { conn: id, .. } => {
                    *conn = Some(id);
                    got.push(Connected);
                }
                Event::Message {
                    channel, payload, ..
                } => {
                    asked = true;
                    got.push(Message(channel, payload.to_vec()));
                }
                Event::Closed { reason, .. } => got.push(Closed(reason)),
            });
        let mut sent: Vec<_> = reply
            .map(|n| (from, out[..n].to_vec()))
            .into_iter()
            .collect();
        if let (true, Some(text)) = (asked, self.answer) {
            sent.push(self.message(now, 1, text));
        }
        sent.extend(self.drain(now));
        sent
    }
    fn message(&mut self, now: Instant, channel: u8, data: &[u8]) -> Datagram {
        let mut out = [0; MAX_DATAGRAM];
        let id = self.conn.unwrap();
        match self.end.send(now, id, channel, data, &mut out).unwrap() {
            (Sent::Datagram(n), to) => (to, out[..n].to_vec()),
            (Sent::Queued, _) => panic!("queued"),
        }
    }
    fn drain(&mut self, now: Instant) -> Vec<Datagram> {
        let mut out = [0; MAX_DATAGRAM];
        let mut sent = vec![];
        while let Some((n, to)) = self.end.poll_transmit(now, &mut out) {
            sent.push((to, out[..n].to_vec()));
        }
        sent
    }
    fn tick(&mut self, now: Instant) {
        let got = &mut self.got;
        self.end.on_timeout(now, |e| {
            if let Event::Closed { reason, .. } = e {
                got.push(Closed(reason));
            }
        });
    }
}

struct World {
    now: Instant,
    client: Peer,
    server: Peer,
    keys: (Identity, Identity),
}
fn channels(early: bool) -> Vec<ChannelConfig> {
    vec![
        ChannelConfig::reliable(1).early(early),
        ChannelConfig::reliable(2),
    ]
}
impl World {
    fn new(server_takes_early: bool) -> Self {
        let now = Instant::now();
        let keys = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let config = Config::new(keys.0.clone(), channels(true));
        let server = Self::server_config(&keys, server_takes_early);
        let mut server = Peer::new(now, addr(9, 9), server);
        server.answer = Some(b"yes");
        Self {
            now,
            client: Peer::new(now, addr(1, 1), config),
            server,
            keys,
        }
    }
    fn server_config((c, s): &(Identity, Identity), early: bool) -> Config {
        Config::new(s.clone(), channels(early)).allow(c.public())
    }
    fn dial(&mut self, token: Option<ResumeToken>, early: Option<&[u8]>) -> Vec<Datagram> {
        let to = self.server.addr;
        let early = early.map(|data| (1, data));
        let peer = self.keys.1.public();
        let id = self
            .client
            .end
            .connect_early(self.now, to, peer, token, early);
        self.client.conn = Some(id.unwrap());
        self.client.drain(self.now)
    }
    /// Deliver one flight to the server and return its answer.
    fn up(&mut self, flight: &[Datagram]) -> Vec<Datagram> {
        let from = self.client.addr;
        let up = flight
            .iter()
            .flat_map(|(_, d)| self.server.feed(self.now, from, d));
        up.collect()
    }
    fn down(&mut self, flight: &[Datagram]) -> Vec<Datagram> {
        let from = self.server.addr;
        let down = flight
            .iter()
            .flat_map(|(_, d)| self.client.feed(self.now, from, d));
        down.collect()
    }
    fn settle(&mut self, mut flight: Vec<Datagram>) {
        while !flight.is_empty() {
            let back = self.up(&flight);
            flight = self.down(&back);
        }
    }
    /// A finished session, as the source of a token.
    fn token(&mut self) -> ResumeToken {
        let first = self.dial(None, None);
        self.settle(first);
        let id = self.client.conn.unwrap();
        assert_eq!(
            (self.client.take(), self.server.take()),
            (vec![Connected], vec![Connected])
        );
        self.client.end.resume_token(id).unwrap()
    }
}

#[test]
fn a_token_and_an_early_message_need_a_single_round_trip() {
    let mut w = World::new(true);
    let token = w.token();
    let first = w.dial(Some(token), Some(b"now?"));
    assert_eq!(first.len(), 1);
    let back = w.up(&first);
    assert_eq!(w.server.take(), [Connected, say("now?")]);
    let rest = w.down(&back);
    assert_eq!(w.client.take(), [Connected, say("yes")]);
    w.settle(rest);
    assert_eq!((w.client.take(), w.server.take()), (vec![], vec![]));
    // The session goes on as usual, and its token is a new one.
    let (_, more) = w.client.message(w.now, 1, b"more");
    w.up(&[(w.server.addr, more)]);
    assert_eq!(w.server.take(), [say("more")]);
    assert_ne!(
        w.client.end.resume_token(w.client.conn.unwrap()),
        Some(token)
    );
}

#[test]
fn without_a_token_the_message_travels_with_the_second_flight() {
    let mut w = World::new(true);
    let first = w.dial(None, Some(b"now?"));
    // What cannot be accepted yet is not exposed either.
    let cookie = w.up(&first);
    assert_eq!((w.server.take(), w.server.end.sessions()), (vec![], 0));
    assert!(cookie[0].1.len() < 60);
    let second = w.down(&cookie);
    let back = w.up(&second);
    assert_eq!(w.server.take(), [Connected, say("now?")]);
    w.down(&back);
    assert_eq!(w.client.take(), [Connected, say("yes")]);
}

#[test]
fn a_server_that_does_not_take_early_messages_gets_an_ordinary_one() {
    let mut w = World::new(false);
    let first = w.dial(None, Some(b"later"));
    w.settle(first);
    assert_eq!(w.server.take(), [Connected, say("later")]);
    assert_eq!(w.client.take(), [Connected, say("yes")]);
}

#[test]
fn a_recorded_handshake_is_never_delivered_twice() {
    for with_token in [false, true] {
        let mut w = World::new(true);
        let token = with_token.then(|| w.token());
        let mut flight = w.dial(token, Some(b"pay"));
        if !with_token {
            let cookie = w.up(&flight);
            flight = w.down(&cookie);
        }
        let recorded = flight[0].1.clone();
        assert_eq!(recorded.len(), INIT);
        let back = w.up(&flight);
        // A repeat before the client has confirmed gets the same answer again.
        let again = w.up(&flight);
        assert_eq!(again[0], back[0]);
        let rest = w.down(&back);
        w.settle(rest);
        assert_eq!(w.server.take(), [Connected, say("pay")]);

        // From the same address, at once and later, and from elsewhere.
        let elsewhere = addr(7, 7);
        for (wait, from) in [(0, w.client.addr), (9, w.client.addr), (0, elsewhere)] {
            w.now += Duration::from_secs(wait);
            for (_, reply) in w.server.feed(w.now, from, &recorded) {
                // While its cookie lasts, a recording can at most open a session that
                // nobody can use and that says nothing to the application.
                if reply.len() == 94 {
                    continue;
                }
                // Later it earns a cookie. Put into the recording, it proves the address
                // but does not belong to the message inside.
                assert_eq!(reply.len(), 49);
                let mut forged = recorded.clone();
                forged[16..52].copy_from_slice(&reply[13..]);
                assert_eq!(w.server.feed(w.now, from, &forged), []);
            }
        }
        for _ in 0..12 {
            w.now += Duration::from_millis(500);
            w.server.tick(w.now);
        }
        assert_eq!(w.server.take(), []);
        // A restarted server knows nothing, and does not trust its old cookies.
        let config = World::server_config(&w.keys, true);
        let mut restarted = Peer::new(w.now, w.server.addr, config);
        let replies = restarted.feed(w.now, w.client.addr, &recorded);
        assert!(replies.iter().all(|(_, d)| d.len() == 49));
        assert_eq!((w.server.take(), restarted.take()), (vec![], vec![]));
    }
}

#[test]
fn a_token_works_once_and_only_for_its_address() {
    let mut w = World::new(true);
    let token = w.token();
    let home = w.client.addr;
    // The same host behind another address has to prove it.
    w.client.addr = addr(2, 1);
    let first = w.dial(Some(token), Some(b"a"));
    assert_eq!(w.up(&first)[0].1.len(), 49);
    w.client.addr = home;
    let first = w.dial(Some(token), Some(b"b"));
    let back = w.up(&first);
    assert_eq!(w.server.take(), [Connected, say("b")]);
    let rest = w.down(&back);
    w.settle(rest);
    w.client.take();
    // A second use still connects, only slower.
    let first = w.dial(Some(token), Some(b"c"));
    let cookie = w.up(&first);
    assert_eq!((cookie[0].1.len(), w.server.take()), (49, vec![]));
    let rest = w.down(&cookie);
    w.settle(rest);
    assert_eq!(w.server.take(), [Connected, say("c")]);
    assert_eq!(w.client.take(), [Connected, say("yes")]);
}

#[test]
fn an_answer_to_a_client_that_vanished_is_given_up() {
    let mut w = World::new(true);
    let token = w.token();
    let first = w.dial(Some(token), Some(b"hello?"));
    w.up(&first);
    assert_eq!(w.server.take(), [Connected, say("hello?")]);
    let sessions = w.server.end.sessions();
    for _ in 0..60 {
        w.now += Duration::from_millis(100);
        w.server.tick(w.now);
        w.server.drain(w.now);
    }
    assert_eq!(w.server.take(), [Closed(CloseReason::HandshakeTimeout)]);
    assert_eq!(w.server.end.sessions(), sessions - 1);
}

#[test]
fn lost_flights_are_repeated() {
    let mut w = World::new(true);
    let token = w.token();
    w.dial(Some(token), Some(b"hi"));
    let mut lost = 0;
    let mut flight = vec![];
    for _ in 0..100 {
        w.now += Duration::from_millis(50);
        let got = &mut w.client.got;
        w.client.end.on_timeout(w.now, |e| {
            if let Event::Closed { reason, .. } = e {
                got.push(Closed(reason));
            }
        });
        flight.extend(w.client.drain(w.now));
        if !flight.is_empty() && lost < 3 {
            // First the request is lost, then the answer to it.
            lost += 1;
            if lost > 1 {
                w.up(&flight);
            }
            flight.clear();
            continue;
        }
        let next = std::mem::take(&mut flight);
        w.settle(next);
        w.server.tick(w.now);
        let late = w.server.drain(w.now);
        flight = w.down(&late);
    }
    assert_eq!(lost, 3);
    assert_eq!(w.server.take(), [Connected, say("hi")]);
    assert_eq!(w.client.take(), [Connected, say("yes")]);
}

#[test]
fn an_early_message_must_fit_and_its_channel_must_allow_it() {
    let w = World::new(true);
    let mut end = w.client.end;
    let mut dial = |channel, len| {
        let data = vec![0; len];
        let early = Some((channel, &data[..]));
        end.connect_early(w.now, addr(9, 9), w.keys.1.public(), None, early)
    };
    assert_eq!(dial(1, MAX_EARLY + 1), Err(SendError::TooLarge));
    assert_eq!(dial(2, 1), Err(SendError::UnknownChannel));
    assert_eq!(dial(3, 1), Err(SendError::UnknownChannel));
    assert!(dial(1, MAX_EARLY).is_ok());
}

#[test]
fn altered_handshakes_deliver_nothing() {
    let mut w = World::new(true);
    let token = w.token();
    let sessions = w.server.end.sessions();
    let first = w.dial(Some(token), Some(b"x"));
    for i in (0..INIT).step_by(7) {
        let mut bad = first[0].1.clone();
        bad[i] ^= 1;
        w.server.feed(w.now, w.client.addr, &bad);
    }
    assert_eq!(
        (w.server.take(), w.server.end.sessions()),
        (vec![], sessions)
    );
}

/// A stranger who saw a token at the same address, a client taken off the list, and a
/// client that dials the wrong key all get nothing through, and spoil nothing.
#[test]
fn a_wrong_or_revoked_key_delivers_nothing() {
    let mut w = World::new(true);
    let token = w.token();
    let stranger = Identity::generate().unwrap();
    let (right, home) = (w.keys.1.public(), w.client.addr);
    let sessions = w.server.end.sessions();
    let early = Some((1, &b"mine"[..]));
    let mut other = Peer::new(w.now, home, Config::new(stranger.clone(), channels(true)));
    other
        .end
        .connect_early(w.now, w.server.addr, right, Some(token), early)
        .unwrap();
    for (_, d) in other.drain(w.now) {
        assert_eq!(w.server.feed(w.now, home, &d), []);
    }
    let wrong = stranger.public();
    w.client
        .end
        .connect_early(w.now, w.server.addr, wrong, Some(token), early)
        .unwrap();
    for (_, d) in w.client.drain(w.now) {
        assert_eq!(w.server.feed(w.now, home, &d), []);
    }
    assert_eq!(
        (w.server.take(), w.server.end.sessions()),
        (vec![], sessions)
    );
    // The attempts did not use up the token.
    let first = w.dial(Some(token), Some(b"still"));
    w.up(&first);
    assert_eq!(w.server.take(), [Connected, say("still")]);

    // Revoked: the server restarts without this client on its list.
    let config = Config::new(w.keys.1.clone(), channels(true)).allow(stranger.public());
    w.server = Peer::new(w.now, w.server.addr, config);
    let first = w.dial(None, Some(b"let me in"));
    w.settle(first);
    assert_eq!((w.server.take(), w.server.end.sessions()), (vec![], 0));
}

/// Someone who sees the client's nonce can forge cookies. The client must still
/// recognize the answer to an earlier attempt, and never deliver twice.
#[test]
fn forged_cookies_do_not_derail_a_handshake() {
    let mut w = World::new(true);
    let first = w.dial(None, Some(b"once"));
    let cookie = w.up(&first);
    let genuine = w.down(&cookie);
    let mut forged = cookie[0].1.clone();
    forged[20] ^= 1;
    let useless = w.down(&[(w.client.addr, forged)]);
    assert_ne!(useless[0].1, genuine[0].1);
    let back = w.up(&genuine);
    // The server only answers the forgery with another cookie, or the same response.
    let extra = w.up(&useless);
    assert!(extra.iter().all(|(_, d)| d.len() < 100));
    let rest = w.down(&back);
    w.settle(rest);
    let rest = w.down(&extra);
    w.settle(rest);
    assert_eq!(w.server.take(), [Connected, say("once")]);
    assert_eq!(w.client.take(), [Connected, say("yes")]);
}

/// One dial can produce several valid handshakes: whoever watches the network can
/// request another cookie for it at any time, and hold back what the client sends.
/// However they are kept and ordered, the message inside is delivered once.
#[test]
fn several_handshakes_of_one_dial_deliver_once() {
    // Another cookie for the client's current attempt, and what the client makes of it.
    fn provoke(w: &mut World, init: &[u8]) -> Vec<Datagram> {
        w.now += Duration::from_millis(1100);
        let mut bare = init.to_vec();
        bare[16..52].fill(0);
        let cookie = w.up(&[(w.server.addr, bare)]);
        assert_eq!(cookie[0].1.len(), 49);
        w.down(&cookie)
    }
    for with_token in [false, true] {
        for held_first in [false, true] {
            // Up to the lifetime of what each handshake shows: a token lasts an hour.
            for wait in [0, 3, 8, 12, 1800] {
                let mut w = World::new(true);
                let token = with_token.then(|| w.token());
                let mut one = w.dial(token, Some(b"pay"));
                if !with_token {
                    let cookie = w.up(&one);
                    one = w.down(&cookie);
                }
                let two = provoke(&mut w, &one[0].1.clone());
                assert_ne!(one[0].1, two[0].1);
                let (used, held) = if held_first { (two, one) } else { (one, two) };
                let back = w.up(&used);
                let rest = w.down(&back);
                w.settle(rest);
                let case = format!("token {with_token}, first held {held_first}, {wait} s");
                assert_eq!(w.server.take(), [Connected, say("pay")], "{case}");
                w.now += Duration::from_secs(wait);
                w.server.tick(w.now);
                w.server.take();
                w.up(&held);
                let got = w.server.take();
                assert!(!got.contains(&say("pay")), "delivered twice: {case}");
            }
        }
    }
}

/// The client moves to another network before it hears back, and has to dial again from
/// there although its message already arrived.
#[test]
fn a_move_during_the_handshake_does_not_repeat_the_message() {
    let mut w = World::new(true);
    let first = w.dial(None, Some(b"pay"));
    let cookie = w.up(&first);
    let init = w.down(&cookie);
    w.up(&init);
    assert_eq!(w.server.take(), [Connected, say("pay")]);
    // The answer never makes it back.
    w.client.addr = addr(3, 3);
    let id = w.client.conn.unwrap();
    w.client.end.path_changed(w.now, id);
    let again = w.client.drain(w.now);
    assert_eq!(again[0].1.len(), INIT);
    w.settle(again);
    assert_eq!(w.client.take(), [Connected]);
    assert_eq!(w.server.take(), [Connected]);
    let (_, more) = w.client.message(w.now, 1, b"more");
    w.up(&[(w.server.addr, more)]);
    assert_eq!(w.server.take(), [say("more")]);
}
