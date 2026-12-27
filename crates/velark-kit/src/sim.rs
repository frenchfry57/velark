//! Several hubs over a simulated network that delays, reorders, repeats and loses. The same
//! seed gives the same losses. Time is simulated too, so minutes pass in an instant.
use crate::{
    event::{Event, Reason},
    hello::Limits,
    hub::{Action, Hub},
    part::Role,
    wire::{Channel, channels, session_waiting},
};
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    time::{Duration, Instant},
};
use velark_native::{
    CloseReason, Config, ConnId, Endpoint, Event as Engine, Identity, MAX_DATAGRAM, PublicKey, Sent,
};

mod memory;
mod tamper;

/// Changes what a node sends: a message comes in, and any number of them go out.
pub type Tamper = Box<dyn FnMut(&mut Vec<(Channel, Vec<u8>)>)>;

/// The seeds of a test that tries `count` of them. `SEED_TIMES=100` tries a hundred times as
/// many, and `SEED_FROM` others. A test that fails shows the seed as the last one it named.
pub fn seeds(count: u64) -> impl Iterator<Item = u64> {
    let number = |name| std::env::var(name).ok().map(|v| v.parse::<u64>().unwrap());
    let from = number("SEED_FROM").unwrap_or(1);
    let count = count * number("SEED_TIMES").unwrap_or(1);
    (from..from + count).inspect(|seed| println!("seed {seed}"))
}

pub struct Link {
    pub delay: Duration,
    /// Up to this much more, which reorders.
    pub jitter: Duration,
    /// In percent, as well as `repeat`.
    pub loss: u64,
    pub repeat: u64,
}
impl Link {
    pub fn good() -> Self {
        Self {
            delay: Duration::from_millis(20),
            jitter: Duration::ZERO,
            loss: 0,
            repeat: 0,
        }
    }
    pub fn bad(loss: u64) -> Self {
        Self {
            jitter: Duration::from_millis(40),
            loss,
            repeat: 5,
            ..Self::good()
        }
    }
}

/// A bottleneck: so many bytes a second, and a queue that drops what does not fit.
#[derive(Clone, Copy)]
pub struct Pipe {
    pub rate: u64,
    pub queue: u64,
    free: Option<Instant>,
}
impl Pipe {
    pub fn new(rate: u64, queue: u64) -> Self {
        Self {
            rate,
            queue,
            free: None,
        }
    }
    /// When a packet that comes at `at` has passed, if it was not dropped.
    fn pass(&mut self, at: Instant, bytes: usize) -> Option<Instant> {
        let start = self.free.map_or(at, |free| free.max(at));
        let waiting = (start - at).as_secs_f64() * self.rate as f64;
        if waiting as u64 + bytes as u64 > self.queue {
            return None;
        }
        let done = start + Duration::from_secs_f64(bytes as f64 / self.rate as f64);
        self.free = Some(done);
        Some(done)
    }
}

pub struct SimNode {
    /// Bottlenecks of this node, towards the network and from it, and extra delay each way.
    pub up: Option<Pipe>,
    pub down: Option<Pipe>,
    pub extra: Duration,
    pub hub: Hub,
    pub events: Vec<Event>,
    end: Endpoint,
    addr: SocketAddr,
    wake: Option<Instant>,
    /// Set once the node will dial no more.
    pub stopped: Option<Reason>,
    /// Peers that may be sent more room messages at once.
    pub wide: usize,
    /// A handshake took too long, and nobody has dialed again.
    pub gave_up: bool,
}

/// Node 0 is the server and accepts all the others.
pub struct World {
    pub now: Instant,
    pub nodes: Vec<SimNode>,
    pub link: Link,
    /// Bytes that anybody sent, lost or not.
    pub posted: u64,
    key: PublicKey,
    /// What each node was made from, to start one anew.
    configs: Vec<Config>,
    /// The node whose messages are changed, and how.
    pub tamper: Option<(usize, Tamper)>,
    wire: BTreeMap<(Instant, u64), (usize, SocketAddr, Vec<u8>)>,
    serial: u64,
    dice: u64,
    /// Packets and bytes that all nodes have sent.
    pub sent: (u64, u64),
}
impl World {
    pub fn new(seed: u64, clients: usize, link: Link) -> Self {
        let now = Instant::now();
        let ids: Vec<_> = (0..=clients)
            .map(|_| Identity::generate().unwrap())
            .collect();
        let keys: Vec<_> = ids.iter().map(Identity::public).collect();
        let configs: Vec<Config> = (ids.into_iter().enumerate())
            .map(|(i, id)| {
                let role = if i == 0 { Role::Server } else { Role::Client };
                let mut config = Config::new(id, channels(role));
                config.session_queue_bytes = session_waiting(role);
                if i == 0 {
                    config.allowed_peers.extend(&keys[1..]);
                }
                config
            })
            .collect();
        let nodes = configs.iter().enumerate().map(|(i, config)| SimNode {
            hub: Hub::new(
                if i == 0 { Role::Server } else { Role::Client },
                &Limits::default(),
            ),
            events: vec![],
            end: Endpoint::new(now, config.clone()).unwrap(),
            addr: ([10, 0, 0, 1], 1000 + i as u16).into(),
            wake: None,
            stopped: None,
            wide: 0,
            gave_up: false,
            up: None,
            down: None,
            extra: Duration::ZERO,
        });
        Self {
            now,
            nodes: nodes.collect(),
            configs,
            link,
            posted: 0,
            key: keys[0],
            wire: BTreeMap::new(),
            serial: 0,
            sent: (0, 0),
            dice: seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1,
            tamper: None,
        }
    }
    /// The sessions of a node end at once, as if its network had been gone for long. The
    /// others are not told and find out by themselves.
    pub fn lose(&mut self, i: usize) {
        let now = self.now;
        let n = &mut self.nodes[i];
        n.end = Endpoint::new(now, self.configs[i].clone()).unwrap();
        // A dial that was under way goes with the endpoint.
        if n.hub.all_conns().is_empty() {
            n.hub.failed(now, Reason::Lost);
        }
        for conn in n.hub.all_conns() {
            n.hub.closed(now, conn, CloseReason::Idle);
        }
    }
    /// The server dies without a word and starts again, knowing nothing.
    pub fn restart_server(&mut self, limits: &Limits) {
        let now = self.now;
        let n = &mut self.nodes[0];
        n.end = Endpoint::new(now, self.configs[0].clone()).unwrap();
        n.hub = Hub::new(Role::Server, limits);
    }
    pub fn dial(&mut self, client: usize) -> ConnId {
        let seed = self.dice.wrapping_add(client as u64);
        self.nodes[client].hub.seed(seed);
        let to = self.nodes[0].addr;
        let dialed = self.nodes[client].end.connect(self.now, to, self.key);
        dialed.unwrap()
    }

    fn roll(&mut self, below: u64) -> u64 {
        self.dice ^= self.dice << 13;
        self.dice ^= self.dice >> 7;
        self.dice ^= self.dice << 17;
        (self.dice >> 8) % below.max(1)
    }
    fn post(&mut self, from: SocketAddr, to: SocketAddr, data: &[u8]) {
        let Some(i) = self.nodes.iter().position(|n| n.addr == to) else {
            return;
        };
        self.sent = (self.sent.0 + 1, self.sent.1 + data.len() as u64);
        let sender = self.nodes.iter().position(|n| n.addr == from);
        let mut through = self.now;
        self.posted += data.len() as u64;
        if let Some(s) = sender {
            if let Some(pipe) = &mut self.nodes[s].up {
                let Some(done) = pipe.pass(through, data.len()) else {
                    return;
                };
                through = done;
            }
            through += self.nodes[s].extra;
        }
        if let Some(pipe) = &mut self.nodes[i].down {
            let Some(done) = pipe.pass(through, data.len()) else {
                return;
            };
            through = done;
        }
        through += self.nodes[i].extra;
        for copy in 0..2 {
            let chance = [100 - self.link.loss, self.link.repeat][copy];
            if self.roll(100) >= chance {
                break;
            }
            let extra = self.roll(self.link.jitter.as_micros() as u64 + 1);
            let at = through + self.link.delay + Duration::from_micros(extra);
            self.serial += 1;
            self.wire
                .insert((at, self.serial), (i, from, data.to_vec()));
        }
    }
    /// Let a node do everything it wants to do now.
    pub fn serve(&mut self, i: usize) {
        let now = self.now;
        let (server, key) = (self.nodes[0].addr, self.key);
        let mut out = [0; MAX_DATAGRAM];
        let mut leaving = vec![];
        let n = &mut self.nodes[i];
        let (hub, gave_up) = (&mut n.hub, &mut n.gave_up);
        n.end.on_timeout(now, |e| tell(hub, gave_up, now, e));
        n.hub.measure(now, |conn| n.end.stats(conn));
        n.wake = n.hub.tick(now);
        loop {
            while let Some(action) = n.hub.action() {
                match action {
                    Action::Admit(key, true) => n.end.allow(key),
                    Action::Admit(key, false) => n.end.revoke(&key),
                    Action::Send(conn, channel, message) => {
                        let mut sends = vec![(channel, message)];
                        let mut honest = true;
                        if let Some((_, f)) = self.tamper.as_mut().filter(|t| t.0 == i) {
                            honest = false;
                            f(&mut sends);
                        }
                        for (channel, message) in sends {
                            match n.end.send(now, conn, channel as u8, &message, &mut out) {
                                Ok((Sent::Datagram(k), to)) => {
                                    leaving.push((to, out[..k].to_vec()));
                                }
                                Err(e) if honest => n.hub.refused(conn, channel, e),
                                _ => {}
                            }
                        }
                    }
                    Action::Close(conn, code) => n.end.close(conn, code),
                    Action::Look(conn, attempt) => {
                        n.hub.looked(conn, attempt, n.end.address(conn));
                    }
                    Action::Dial => {
                        if n.end.connect(now, server, key).is_none() {
                            n.hub.failed(now, Reason::Lost);
                        }
                    }
                    Action::Stop(reason) => n.stopped = Some(reason),
                    Action::Widen(conn, channel, segments) => {
                        let wide = n.end.set_window(conn, channel as u8, segments);
                        n.wide += usize::from(wide);
                    }
                }
            }
            while let Some((k, to)) = n.end.poll_transmit(now, &mut out) {
                leaving.push((to, out[..k].to_vec()));
            }
            // Sessions that we closed are reported here.
            let (hub, gave_up, mut any) = (&mut n.hub, &mut n.gave_up, false);
            n.end.on_timeout(now, |e| {
                any = true;
                tell(hub, gave_up, now, e);
            });
            // A timer that was late may want to send, and is not set again before that.
            while let Some((k, to)) = n.end.poll_transmit(now, &mut out) {
                any = true;
                leaving.push((to, out[..k].to_vec()));
            }
            if !any {
                break;
            }
        }
        n.events.extend(n.hub.take_events());
        let from = n.addr;
        for (to, data) in leaving {
            self.post(from, to, &data);
        }
    }
    /// `run`, in which clients dial again. A handshake ends after five seconds, and with a
    /// fifth of all datagrams lost about one in a hundred thousand is not done by then.
    pub fn meet(&mut self, most: Duration, mut done: impl FnMut(&mut Self) -> bool) -> bool {
        self.run(most, |w| {
            for i in 1..w.nodes.len() {
                if std::mem::take(&mut w.nodes[i].gave_up) {
                    w.dial(i);
                }
            }
            done(w)
        })
    }
    /// Run until `done`, or for `most`. Returns whether it was done.
    pub fn run(&mut self, most: Duration, mut done: impl FnMut(&mut Self) -> bool) -> bool {
        let end = self.now + most;
        loop {
            for i in 0..self.nodes.len() {
                self.serve(i);
            }
            if done(self) {
                return true;
            }
            if self.now >= end {
                return false;
            }
            let timers = (self.nodes.iter())
                .flat_map(|n| [n.wake, n.end.next_timeout()])
                .flatten();
            let arrival = self.wire.first_key_value().map(|((at, _), _)| *at);
            let next = timers.chain(arrival).min().unwrap_or(end);
            // Time always moves, even if a timer is overdue.
            self.now = next.max(self.now + Duration::from_micros(50)).min(end);
            while let Some(e) = self.wire.first_entry()
                && e.key().0 <= self.now
            {
                let (i, from, mut data) = e.remove();
                self.arrive(i, from, &mut data);
            }
        }
    }
    fn arrive(&mut self, i: usize, from: SocketAddr, data: &mut [u8]) {
        let (now, mut out) = (self.now, [0; MAX_DATAGRAM]);
        let n = &mut self.nodes[i];
        let (hub, gave_up) = (&mut n.hub, &mut n.gave_up);
        let reply = n
            .end
            .receive(now, from, data, &mut out, |e| tell(hub, gave_up, now, e));
        if let Some(k) = reply {
            let addr = n.addr;
            self.post(addr, from, &out[..k]);
        }
    }
}
fn tell(hub: &mut Hub, gave_up: &mut bool, now: Instant, event: Engine<'_>) {
    match event {
        Engine::Connected { conn, peer } => hub.connected(now, conn, peer),
        Engine::Message {
            conn,
            channel,
            payload,
        } => hub.message(now, conn, channel, payload),
        Engine::Closed { conn, reason } => {
            *gave_up |= reason == CloseReason::HandshakeTimeout;
            hub.closed(now, conn, reason);
        }
    }
}

mod tests {
    use super::*;
    use crate::hello::PATIENCE;

    const LONG: Duration = Duration::from_secs(30);

    fn met(w: &mut World) -> bool {
        let clients = w.nodes.len() - 1;
        w.nodes[0].events.len() >= clients && w.nodes[1..].iter().all(|n| !n.events.is_empty())
    }
    fn world(seed: u64, clients: usize, link: Link) -> World {
        let mut w = World::new(seed, clients, link);
        for i in 1..=clients {
            w.dial(i);
        }
        w
    }
    fn ended(w: &World, node: usize) -> Option<Reason> {
        w.nodes[node].events.iter().find_map(|e| match e {
            Event::Disconnected { reason, .. } => Some(*reason),
            _ => None,
        })
    }

    /// One of before that ends the session over more messages than it knows of.
    #[test]
    fn only_who_can_take_it_is_sent_more_at_once() {
        let mut w = World::new(1, 2, Link::good());
        w.nodes[1].hub.without_features();
        w.dial(1);
        w.dial(2);
        assert!(w.run(LONG, met));
        assert_eq!(
            w.nodes.iter().map(|n| n.wide).collect::<Vec<_>>(),
            [2, 0, 1]
        );
    }

    #[test]
    fn everyone_says_hello_on_a_terrible_link() {
        for seed in crate::sim::seeds(39) {
            let mut w = world(seed, 5, Link::bad(20));
            assert!(w.meet(LONG, met), "seed {seed}");
            for n in &w.nodes {
                assert!(
                    n.events
                        .iter()
                        .all(|e| matches!(e, Event::Connected { .. }))
                );
                assert!(n.hub.agreed().iter().all(|a| a.version == 1));
            }
            assert_eq!(w.nodes[0].hub.agreed().len(), 5);
        }
    }

    #[test]
    fn hello_takes_one_round_trip_after_the_handshake() {
        let mut w = world(1, 1, Link::good());
        let start = w.now;
        assert!(w.run(LONG, |w| !w.nodes[1].events.is_empty()));
        assert!(
            w.now - start < Duration::from_millis(85),
            "{:?}",
            w.now - start
        );
    }

    #[test]
    fn a_wrong_version_is_refused_and_newer_ones_are_not() {
        for (version, fine) in [(0, false), (1, true), (9, true)] {
            for odd in [0, 1] {
                let mut w = World::new(3, 1, Link::good());
                w.nodes[odd].hub.speak(version);
                w.dial(1);
                assert_eq!(w.run(LONG, met), fine, "version {version}");
                let left = w.nodes.iter().all(|n| n.hub.sessions() == 1);
                assert_eq!(left, fine);
                assert!(fine || w.nodes.iter().all(|n| n.events.is_empty()));
            }
        }
    }

    #[test]
    fn nonsense_ends_the_session_of_its_sender_only() {
        let hello = [1, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        let nonsense: [(Channel, &[u8]); 9] = [
            (Channel::Control, b""),
            (Channel::Control, &hello),
            (Channel::Control, &[2]),
            (Channel::Control, &[3]),
            (Channel::Control, &[0xff; 100]),
            (Channel::Bulk, &hello),
            (Channel::Calls, &[0x20, 1]),
            (Channel::Voice, &[0x40]),
            (Channel::Messages, &[0x10]),
        ];
        for (channel, message) in nonsense {
            let mut w = world(5, 2, Link::good());
            assert!(w.run(LONG, met));
            w.nodes[1].hub.inject(channel, message);
            assert!(w.run(LONG, |w| ended(w, 1).is_some()), "{message:?}");
            assert_eq!(ended(&w, 0), Some(Reason::Violation), "{message:?}");
            assert_eq!(ended(&w, 1), Some(Reason::Violation));
            assert_eq!(ended(&w, 2), None);
            assert_eq!(w.nodes[0].hub.sessions(), 1);
        }
    }

    #[test]
    fn whoever_skips_the_hello_is_cut_off() {
        // A client that finishes the handshake of the engine and then says nothing.
        let mut w = world(7, 1, Link::good());
        assert!(w.run(LONG, |w| w.nodes[1].hub.sessions() == 1));
        let mut mute = Hub::new(Role::Client, &Limits::default());
        std::mem::swap(&mut mute, &mut w.nodes[1].hub);
        assert!(w.run(PATIENCE * 2, |w| w.nodes[0].hub.sessions() == 1));
        let start = w.now;
        assert!(w.run(PATIENCE * 2, |w| w.nodes[0].hub.sessions() == 0));
        assert!(w.now - start <= PATIENCE + Duration::from_secs(1));
        assert!(w.nodes[0].events.is_empty());
    }

    #[test]
    fn a_peer_that_takes_nothing_is_dropped_before_it_fills_the_memory() {
        let mut w = world(11, 2, Link::good());
        assert!(w.run(LONG, met));
        w.link.loss = 100;
        for _ in 0..100 {
            w.nodes[0].hub.inject(Channel::Messages, &[0x10; 60_000]);
        }
        assert!(w.run(Duration::from_secs(1), |w| ended(w, 0).is_some()));
        assert_eq!(ended(&w, 0), Some(Reason::Slow));
        assert_eq!(w.nodes[0].hub.sessions(), 0);
    }

    #[test]
    fn a_peer_that_vanishes_is_reported_lost() {
        let mut w = world(9, 1, Link::good());
        assert!(w.run(LONG, met));
        w.link.loss = 100;
        assert!(w.run(LONG, |w| (0..2).all(|i| ended(w, i).is_some())));
        assert_eq!(
            (ended(&w, 0), ended(&w, 1)),
            (Some(Reason::Lost), Some(Reason::Lost))
        );
        assert!(w.nodes.iter().all(|n| n.hub.sessions() == 0));
    }

    #[test]
    fn a_full_media_queue_keeps_the_session_alive() {
        let mut w = World::new(1, 1, Link::good());
        let conn = w.dial(1);
        assert!(w.run(LONG, met));
        for channel in [Channel::Voice, Channel::State, Channel::Video] {
            w.nodes[1]
                .hub
                .refused(conn, channel, velark_native::SendError::Full);
        }
        assert!(!w.run(Duration::from_millis(200), |w| ended(w, 1).is_some()));
        w.nodes[1]
            .hub
            .refused(conn, Channel::Bulk, velark_native::SendError::Full);
        assert!(w.run(LONG, |w| ended(w, 1).is_some()));
        assert_eq!(ended(&w, 1), Some(Reason::Slow));
    }
}
