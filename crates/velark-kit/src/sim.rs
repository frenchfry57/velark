//! Several hubs over a simulated network that delays, reorders, repeats and loses. The same
//! seed gives the same losses. Time is simulated too, so minutes pass in an instant.
use crate::{
    event::Event,
    hello::Limits,
    hub::{Action, Hub},
    wire::channels,
};
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    time::{Duration, Instant},
};
use velark_native::{
    Config, ConnId, Endpoint, Event as Engine, Identity, MAX_DATAGRAM, PublicKey, Sent,
};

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

pub struct SimNode {
    pub hub: Hub,
    pub events: Vec<Event>,
    end: Endpoint,
    addr: SocketAddr,
    wake: Option<Instant>,
}

/// Node 0 is the server and accepts all the others.
pub struct World {
    pub now: Instant,
    pub nodes: Vec<SimNode>,
    pub link: Link,
    key: PublicKey,
    wire: BTreeMap<(Instant, u64), (usize, SocketAddr, Vec<u8>)>,
    serial: u64,
    dice: u64,
}
impl World {
    pub fn new(seed: u64, clients: usize, link: Link) -> Self {
        let now = Instant::now();
        let ids: Vec<_> = (0..=clients)
            .map(|_| Identity::generate().unwrap())
            .collect();
        let keys: Vec<_> = ids.iter().map(Identity::public).collect();
        let nodes = ids.into_iter().enumerate().map(|(i, id)| {
            let mut config = Config::new(id, channels());
            if i == 0 {
                config.allowed_peers.extend(&keys[1..]);
            }
            SimNode {
                hub: Hub::new(&Limits::default()),
                events: vec![],
                end: Endpoint::new(now, config).unwrap(),
                addr: ([10, 0, 0, 1], 1000 + i as u16).into(),
                wake: None,
            }
        });
        Self {
            now,
            nodes: nodes.collect(),
            link,
            key: keys[0],
            wire: BTreeMap::new(),
            serial: 0,
            dice: seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1,
        }
    }
    pub fn dial(&mut self, client: usize) -> ConnId {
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
        for copy in 0..2 {
            let chance = [100 - self.link.loss, self.link.repeat][copy];
            if self.roll(100) >= chance {
                break;
            }
            let extra = self.roll(self.link.jitter.as_micros() as u64 + 1);
            let at = self.now + self.link.delay + Duration::from_micros(extra);
            self.serial += 1;
            self.wire
                .insert((at, self.serial), (i, from, data.to_vec()));
        }
    }
    /// Let a node do everything it wants to do now.
    fn serve(&mut self, i: usize) {
        let now = self.now;
        let mut out = [0; MAX_DATAGRAM];
        let mut leaving = vec![];
        let n = &mut self.nodes[i];
        let hub = &mut n.hub;
        n.end.on_timeout(now, |e| tell(hub, now, e));
        n.wake = n.hub.tick(now);
        loop {
            while let Some(action) = n.hub.action() {
                match action {
                    Action::Send(conn, channel, message) => {
                        match n.end.send(now, conn, channel as u8, &message, &mut out) {
                            Ok((Sent::Datagram(k), to)) => leaving.push((to, out[..k].to_vec())),
                            Ok(_) => {}
                            Err(e) => n.hub.refused(conn, e),
                        }
                    }
                    Action::Close(conn, code) => n.end.close(conn, code),
                }
            }
            while let Some((k, to)) = n.end.poll_transmit(now, &mut out) {
                leaving.push((to, out[..k].to_vec()));
            }
            // Sessions that we closed are reported here.
            let (hub, mut any) = (&mut n.hub, false);
            n.end.on_timeout(now, |e| {
                any = true;
                tell(hub, now, e);
            });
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
        let hub = &mut n.hub;
        let reply = n
            .end
            .receive(now, from, data, &mut out, |e| tell(hub, now, e));
        if let Some(k) = reply {
            let addr = n.addr;
            self.post(addr, from, &out[..k]);
        }
    }
}
fn tell(hub: &mut Hub, now: Instant, event: Engine<'_>) {
    match event {
        Engine::Connected { conn, peer } => hub.connected(now, conn, peer),
        Engine::Message {
            conn,
            channel,
            payload,
        } => hub.message(now, conn, channel, payload),
        Engine::Closed { conn, reason } => {
            hub.closed(now, conn, reason);
        }
    }
}

mod tests {
    use super::*;
    use crate::{event::Reason, hello::PATIENCE, wire::Channel};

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

    #[test]
    fn everyone_says_hello_on_a_terrible_link() {
        for seed in 1..40 {
            let mut w = world(seed, 5, Link::bad(20));
            assert!(w.run(LONG, met), "seed {seed}");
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
        let mut mute = Hub::new(&Limits::default());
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
}
