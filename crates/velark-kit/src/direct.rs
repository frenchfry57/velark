//! Two clients that the server introduces to each other, and the direct way between them.
//!
//! The server only passes addresses on. Each client binds a socket of its own for the
//! attempt, learns from the server how that one looks from outside, and tries to reach the
//! other. What comes out is a node like any other, with the client as its only peer.
use crate::{
    event::Event,
    handle::{Back, Handle},
    hello::{Agreed, DIRECT},
    part::{Out, Part, PeerId, Role, Violation},
    wire::{Channel, Reader},
};
use std::{
    collections::{BTreeMap, HashSet},
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::{Duration, Instant},
};
use tokio::{net::UdpSocket, sync::oneshot, time::sleep};
use velark_direct::{Candidate, Outcome, Punch, Side};
use velark_native::PublicKey;

/// Server to client: you may meet somebody.
const MEET: u8 = 0x60;
/// Client to server: I want to, and this is where I am.
const HERE: u8 = 0x61;
/// Server to client: the other wants to as well, and is there.
const THERE: u8 = 0x62;
/// Either way: nothing will come of it.
const OFF: u8 = 0x63;

/// How long both have to agree.
pub(crate) const PATIENCE: Duration = Duration::from_secs(30);
/// Introductions at once that one client may be part of.
const MOST: usize = 8;

/// Why a server could not introduce two clients.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum IntroduceError {
    /// One of them has left, or both are the same.
    Gone,
    /// One of them is of a version that does not know this.
    Unsupported,
    /// One of them has too many introductions or sessions at the moment.
    Busy,
    /// The node has stopped, or is not a server.
    Closed,
}
impl std::fmt::Display for IntroduceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Gone => "one of the two is not here",
            Self::Unsupported => "one of the two is too old for this",
            Self::Busy => "one of the two has too much going on",
            Self::Closed => "the node has stopped or is not a server",
        })
    }
}
impl std::error::Error for IntroduceError {}

/// Why there is no direct way. What both do through the server is not affected.
#[derive(Debug)]
#[non_exhaustive]
pub enum MeetError {
    /// The other refused, left or did not answer in time, or the server is gone.
    Declined,
    /// Their routers let nothing through.
    NoWay,
    /// Not a node that dialed a server.
    NotAClient,
    /// The socket for the attempt failed.
    Io(io::Error),
}
impl std::fmt::Display for MeetError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Declined => f.write_str("the other did not come"),
            Self::NoWay => f.write_str("there is no direct way"),
            Self::NotAClient => f.write_str("only a client can meet another"),
            Self::Io(e) => e.fmt(f),
        }
    }
}
impl std::error::Error for MeetError {}
impl From<io::Error> for MeetError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

/// The server suggests a direct connection to another client. Give it to `Node::meet`.
/// That tells the other your addresses, so it is for the application to decide.
#[derive(Clone, PartialEq, Eq)]
pub struct Introduction {
    pub(crate) attempt: u32,
    pub(crate) secret: [u8; 32],
    key: PublicKey,
    hosts: bool,
    back: Back,
}
impl std::fmt::Debug for Introduction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Introduction")
            .field("key", &self.key)
            .field("hosts", &self.hosts)
            .finish_non_exhaustive()
    }
}
impl Introduction {
    /// Who it is. Only the owner of this key can be at the other end.
    pub fn key(&self) -> PublicKey {
        self.key
    }
    /// Whether our side of the new connection is the server, which owns the rooms.
    pub fn hosts(&self) -> bool {
        self.hosts
    }
    /// Do not wait for us. Not answering has the same result after half a minute.
    pub fn refuse(self) {
        if let Some(handle) = &self.back.0 {
            let attempt = self.attempt;
            let _ = handle.try_with(move |parts, _, out| parts.direct.refuse(attempt, out));
        }
    }
    pub(crate) fn attach(&mut self, handle: &Handle) {
        self.back = Back(Some(handle.clone()));
    }
}

/// Where a socket is: its own address, and the one that the server sees.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Place {
    pub local: SocketAddr,
    pub public: SocketAddr,
}

/// One of the two, as the server knows it.
struct Guest {
    peer: PeerId,
    key: PublicKey,
    public: Option<SocketAddr>,
    place: Option<Place>,
}
struct Attempt {
    until: Instant,
    /// The one that hosts comes first.
    guests: [Guest; 2],
}
/// An introduction that a client has heard of.
struct Heard {
    until: Instant,
    from: PeerId,
    place: Option<oneshot::Sender<Place>>,
}

pub(crate) struct Direct {
    role: Role,
    able: HashSet<PeerId>,
    /// In the order they end, since all last equally long.
    attempts: BTreeMap<u32, Attempt>,
    heard: BTreeMap<u32, Heard>,
    next: u32,
}
impl Direct {
    pub fn new(role: Role) -> Self {
        Self {
            role,
            able: HashSet::new(),
            attempts: BTreeMap::new(),
            heard: BTreeMap::new(),
            next: 0,
        }
    }

    // ---- server ----

    pub fn introduce(
        &mut self,
        now: Instant,
        guests: [(PeerId, PublicKey); 2],
        out: &mut Out,
    ) -> Result<(), IntroduceError> {
        let [(a, a_key), (b, b_key)] = guests;
        if a_key == b_key {
            return Err(IntroduceError::Gone);
        }
        if !self.able.contains(&a) || !self.able.contains(&b) {
            return Err(IntroduceError::Unsupported);
        }
        let busy = |peer| {
            let with = |t: &&Attempt| t.guests.iter().any(|g| g.peer == peer);
            self.attempts.values().filter(with).count() >= MOST
        };
        // Numbers that come back only after billions, so one in use means a server that
        // did nothing else.
        if busy(a) || busy(b) || self.attempts.contains_key(&self.next) {
            return Err(IntroduceError::Busy);
        }
        let secret = velark_direct::secret().ok_or(IntroduceError::Busy)?;
        let attempt = self.next;
        self.next = self.next.wrapping_add(1);
        for (to, other, hosts) in [(a, b_key, true), (b, a_key, false)] {
            let mut message = start(MEET, attempt);
            message.push(hosts.into());
            message.extend(other);
            message.extend(secret);
            out.send(to, Channel::Control, message);
        }
        let guests = guests.map(|(peer, key)| Guest {
            peer,
            key,
            public: None,
            place: None,
        });
        let until = now + PATIENCE;
        self.attempts.insert(attempt, Attempt { until, guests });
        Ok(())
    }

    /// The owner of `key` has shown us the socket for an attempt, in a session of its own.
    /// Returns whether it is part of it.
    pub fn looked(&mut self, key: PublicKey, attempt: u32, from: SocketAddr) -> bool {
        let guests = self.attempts.get_mut(&attempt).map(|a| &mut a.guests);
        let guest = guests.and_then(|g| g.iter_mut().find(|g| g.key == key));
        if let Some(guest) = guest {
            guest.public = Some(from);
            return true;
        }
        false
    }

    fn here(&mut self, from: PeerId, attempt: u32, local: SocketAddr, out: &mut Out) {
        // It may have ended while this was on its way.
        let Some(a) = self.attempts.get_mut(&attempt) else {
            return out.send(from, Channel::Control, start(OFF, attempt));
        };
        let Some(guest) = a.guests.iter_mut().find(|g| g.peer == from) else {
            return;
        };
        let Some(public) = guest.public else {
            return self.end(attempt, None, out);
        };
        guest.place = Some(Place {
            // The other will send there, so not to wherever somebody likes.
            local: if plausible(local, public) {
                local
            } else {
                public
            },
            public,
        });
        let [Some(first), Some(second)] = [a.guests[0].place, a.guests[1].place] else {
            return;
        };
        for (guest, other) in a.guests.iter().zip([second, first]) {
            let mut message = start(THERE, attempt);
            write(other.local, &mut message);
            write(other.public, &mut message);
            out.send(guest.peer, Channel::Control, message);
        }
        self.attempts.remove(&attempt);
    }

    /// Tell both, but not the one who knows.
    fn end(&mut self, attempt: u32, knows: Option<PeerId>, out: &mut Out) {
        if let Some(a) = self.attempts.remove(&attempt) {
            for guest in a.guests.iter().filter(|g| Some(g.peer) != knows) {
                out.send(guest.peer, Channel::Control, start(OFF, attempt));
            }
        }
    }

    // ---- client ----

    /// Tell the server where we are. The place of the other comes back, or nothing.
    pub fn go(
        &mut self,
        attempt: u32,
        local: SocketAddr,
        out: &mut Out,
    ) -> oneshot::Receiver<Place> {
        let (sender, place) = oneshot::channel();
        if let Some(heard) = self.heard.get_mut(&attempt)
            && heard.place.is_none()
        {
            heard.place = Some(sender);
            let mut message = start(HERE, attempt);
            write(local, &mut message);
            out.send(heard.from, Channel::Control, message);
        }
        place
    }
    pub fn refuse(&mut self, attempt: u32, out: &mut Out) {
        if let Some(heard) = self.heard.remove(&attempt) {
            out.send(heard.from, Channel::Control, start(OFF, attempt));
        }
    }
}

impl Part for Direct {
    fn came(&mut self, _: Instant, peer: PeerId, agreed: &Agreed, _: &mut Out) {
        if agreed.features & DIRECT != 0 {
            self.able.insert(peer);
        }
    }

    fn receive(
        &mut self,
        now: Instant,
        from: PeerId,
        kind: u8,
        body: &[u8],
        out: &mut Out,
    ) -> Result<(), Violation> {
        let mut r = Reader(body);
        let attempt = r.u32().ok_or(Violation)?;
        match (self.role, kind) {
            (Role::Server, HERE) => {
                let local = read(&mut r).ok_or(Violation)?;
                self.here(from, attempt, local, out);
            }
            (Role::Server, OFF) => {
                let guests = self.attempts.get(&attempt).map(|a| &a.guests);
                if guests.is_some_and(|g| g.iter().any(|g| g.peer == from)) {
                    self.end(attempt, Some(from), out);
                }
            }
            (Role::Client, MEET) => {
                let hosts = match r.u8() {
                    Some(0) => false,
                    Some(1) => true,
                    _ => return Err(Violation),
                };
                let key = r.array().ok_or(Violation)?;
                let secret = r.array().ok_or(Violation)?;
                if self.heard.contains_key(&attempt) || self.heard.len() >= MOST {
                    return Err(Violation);
                }
                let heard = Heard {
                    until: now + PATIENCE,
                    from,
                    place: None,
                };
                self.heard.insert(attempt, heard);
                out.event(Event::Introduced(Introduction {
                    attempt,
                    secret,
                    key,
                    hosts,
                    back: Back::default(),
                }));
            }
            (Role::Client, THERE) => {
                let local = read(&mut r).ok_or(Violation)?;
                let public = read(&mut r).ok_or(Violation)?;
                if let Some(sender) = self.heard.remove(&attempt).and_then(|h| h.place) {
                    // Nobody waits any more if the application gave up.
                    let _ = sender.send(Place { local, public });
                }
            }
            // Dropping its sender tells the application.
            (Role::Client, OFF) => drop(self.heard.remove(&attempt)),
            _ => return Err(Violation),
        }
        match r.0 {
            [] => Ok(()),
            _ => Err(Violation),
        }
    }

    fn tick(&mut self, now: Instant, out: &mut Out) -> Option<Instant> {
        while let Some((&attempt, a)) = self.attempts.first_key_value()
            && a.until <= now
        {
            self.end(attempt, None, out);
        }
        self.heard.retain(|_, h| h.until > now);
        let attempts = self.attempts.values().map(|a| a.until);
        attempts.chain(self.heard.values().map(|h| h.until)).min()
    }

    fn gone(&mut self, _: Instant, peer: PeerId, out: &mut Out) {
        self.able.remove(&peer);
        self.heard.retain(|_, h| h.from != peer);
        let with = |a: &Attempt| a.guests.iter().any(|g| g.peer == peer);
        let over: Vec<u32> = (self.attempts.iter())
            .filter(|(_, a)| with(a))
            .map(|(&id, _)| id)
            .collect();
        for attempt in over {
            self.end(attempt, Some(peer), out);
        }
    }
}

/// Whether a socket that we see at `public` can have this address itself.
fn plausible(local: SocketAddr, public: SocketAddr) -> bool {
    let inside = match local.ip() {
        // Those of RFC 1918, and of providers that share one address among customers.
        IpAddr::V4(ip) => ip.is_private() || matches!(ip.octets(), [100, 64..=127, ..]),
        IpAddr::V6(ip) => ip.is_unique_local(),
    };
    local.is_ipv4() == public.is_ipv4() && (inside || local.ip() == public.ip())
}

fn start(kind: u8, attempt: u32) -> Vec<u8> {
    let mut message = vec![kind];
    message.extend(attempt.to_be_bytes());
    message
}
/// The family, the address and the port.
pub(crate) fn write(addr: SocketAddr, out: &mut Vec<u8>) {
    match addr.ip() {
        IpAddr::V4(ip) => {
            out.push(4);
            out.extend(ip.octets());
        }
        IpAddr::V6(ip) => {
            out.push(6);
            out.extend(ip.octets());
        }
    }
    out.extend(addr.port().to_be_bytes());
}
pub(crate) fn read(r: &mut Reader<'_>) -> Option<SocketAddr> {
    let ip: IpAddr = match r.u8()? {
        4 => Ipv4Addr::from(r.array::<4>()?).into(),
        6 => Ipv6Addr::from(r.array::<16>()?).into(),
        _ => return None,
    };
    Some(SocketAddr::new(ip, r.u16()?))
}

/// Try all ways to the other at once. `None` if none of them works.
pub(crate) async fn punch(
    socket: &UdpSocket,
    introduction: &Introduction,
    ours: Place,
    theirs: Place,
) -> Option<SocketAddr> {
    let candidate = |p: Place| Candidate {
        local: p.local,
        public: Some(p.public),
    };
    let side = if introduction.hosts { Side::A } else { Side::B };
    let secret = introduction.secret;
    let mut punch = Punch::new(side, secret, &[candidate(ours)], &[candidate(theirs)])?;
    let start = Instant::now();
    let mut buffer = [0; 2048];
    loop {
        // What cannot be sent counts as lost.
        for check in punch.tick(start.elapsed()) {
            let _ = socket.send_to(&check.data, check.to).await;
        }
        let Some(next) = punch.next_tick() else { break };
        let rest = next.saturating_sub(start.elapsed());
        tokio::select! {
            got = socket.recv_from(&mut buffer) => match got {
                Ok((n, from)) => {
                    let answer = punch.receive(start.elapsed(), ours.local, from, &buffer[..n]);
                    if let Some(answer) = answer {
                        let _ = socket.send_to(&answer.data, answer.to).await;
                    }
                }
                // Mostly word that an earlier check met a closed port.
                Err(_) => sleep(Duration::from_millis(1)).await,
            },
            () = sleep(rest) => {}
        }
    }
    match punch.outcome() {
        Outcome::Direct(pair) => Some(pair.peer),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: PeerId = PeerId(1);
    const B: PeerId = PeerId(2);
    const C: PeerId = PeerId(3);

    fn addr(s: &str) -> SocketAddr {
        s.parse().unwrap()
    }
    fn agreed(features: u32) -> Agreed {
        Agreed {
            version: 1,
            features,
            message: 1024,
            calls: 1,
            state_keys: 1,
            state_bytes: 1,
        }
    }
    /// Three clients of a server. The third is not part of anything.
    fn server() -> (Direct, Out, Instant) {
        let (mut d, mut out, now) = (Direct::new(Role::Server), Out::default(), Instant::now());
        for peer in [A, B, C] {
            d.came(now, peer, &agreed(DIRECT), &mut out);
        }
        (d, out, now)
    }
    fn guests() -> [(PeerId, PublicKey); 2] {
        [(A, [1; 32]), (B, [2; 32])]
    }
    fn sent(out: &mut Out) -> Vec<(PeerId, Vec<u8>)> {
        let sends = out.sends.drain(..);
        sends
            .map(|(peer, channel, message)| {
                assert_eq!(channel, Channel::Control);
                (peer, message)
            })
            .collect()
    }
    fn here(attempt: u32, local: &str) -> Vec<u8> {
        let mut body = attempt.to_be_bytes().to_vec();
        write(addr(local), &mut body);
        body
    }

    #[test]
    fn each_learns_where_the_other_is() {
        let (mut d, mut out, now) = server();
        d.introduce(now, guests(), &mut out).unwrap();
        let meet = sent(&mut out);
        assert_eq!((meet[0].0, meet[1].0), (A, B));
        // Who hosts, the key of the other, and the same secret.
        assert_eq!(meet[0].1[5..38], [&[1][..], &[2; 32]].concat());
        assert_eq!(meet[1].1[5..38], [&[0][..], &[1; 32]].concat());
        assert_eq!(meet[0].1[38..], meet[1].1[38..]);
        assert_eq!(meet[0].1.len(), 70);

        // One that has no part in it learns and changes nothing.
        assert!(!d.looked([3; 32], 0, addr("9.9.9.9:9")));
        let body = here(0, "10.0.0.9:9");
        d.receive(now, C, HERE, &body, &mut out).unwrap();
        d.receive(now, C, OFF, &0u32.to_be_bytes(), &mut out)
            .unwrap();
        assert!(sent(&mut out).is_empty());

        assert!(d.looked([1; 32], 0, addr("5.5.5.5:50")));
        assert!(d.looked([2; 32], 0, addr("6.6.6.6:60")));
        let body = here(0, "10.0.0.1:10");
        d.receive(now, A, HERE, &body, &mut out).unwrap();
        assert!(sent(&mut out).is_empty());
        // An address of somebody else is not passed on.
        let body = here(0, "8.8.8.8:53");
        d.receive(now, B, HERE, &body, &mut out).unwrap();
        let there = sent(&mut out);
        let place = |message: &[u8]| {
            assert_eq!(message[0], THERE);
            let mut r = Reader(&message[5..]);
            (read(&mut r).unwrap(), read(&mut r).unwrap())
        };
        let b = (addr("6.6.6.6:60"), addr("6.6.6.6:60"));
        assert_eq!((there[0].0, place(&there[0].1)), (A, b));
        let a = (addr("10.0.0.1:10"), addr("5.5.5.5:50"));
        assert_eq!((there[1].0, place(&there[1].1)), (B, a));
        assert!(d.attempts.is_empty());
    }

    #[test]
    fn an_introduction_ends_for_both() {
        let ends: [fn(&mut Direct, Instant, &mut Out); 4] = [
            |d, now, out| d.receive(now, A, OFF, &[0; 4], out).unwrap(),
            |d, now, out| d.gone(now, A, out),
            |d, now, out| assert_eq!(d.tick(now + PATIENCE, out), None),
            // Without showing its socket first.
            |d, now, out| {
                let body = here(0, "10.0.0.1:1");
                d.receive(now, A, HERE, &body, out).unwrap();
            },
        ];
        for (i, end) in ends.into_iter().enumerate() {
            let (mut d, mut out, now) = server();
            d.introduce(now, guests(), &mut out).unwrap();
            assert_eq!(d.tick(now, &mut out), Some(now + PATIENCE));
            sent(&mut out);
            end(&mut d, now, &mut out);
            let off = sent(&mut out);
            assert!(off.contains(&(B, start(OFF, 0))), "{i}");
            assert_eq!(off.len(), if i < 2 { 1 } else { 2 }, "{i}");
            assert!(d.attempts.is_empty());
            // Whoever comes late is told.
            let body = here(0, "10.0.0.1:1");
            d.receive(now, B, HERE, &body, &mut out).unwrap();
            assert_eq!(sent(&mut out), [(B, start(OFF, 0))]);
        }
    }

    #[test]
    fn introductions_have_limits() {
        let (mut d, mut out, now) = server();
        let old = PeerId(4);
        d.came(now, old, &agreed(0), &mut out);
        let [a, b] = guests();
        let with_old = d.introduce(now, [a, (old, [4; 32])], &mut out);
        assert_eq!(with_old, Err(IntroduceError::Unsupported));
        let itself = d.introduce(now, [a, a], &mut out);
        assert_eq!(itself, Err(IntroduceError::Gone));
        for _ in 0..MOST {
            d.introduce(now, [a, b], &mut out).unwrap();
        }
        let more = d.introduce(now, [(C, [3; 32]), b], &mut out);
        assert_eq!(more, Err(IntroduceError::Busy));
    }

    #[test]
    fn only_whole_messages_of_the_right_side_count() {
        let mut meet = start(MEET, 7)[1..].to_vec();
        meet.push(1);
        meet.extend([5; 64]);
        let mut there = here(7, "10.0.0.1:1");
        write(addr("[2001:db8::1]:2"), &mut there);
        let good = [
            (Role::Client, MEET, meet),
            (Role::Client, THERE, there),
            (Role::Client, OFF, vec![0; 4]),
            (Role::Server, HERE, here(7, "10.0.0.1:1")),
            (Role::Server, OFF, vec![0; 4]),
        ];
        for (role, kind, body) in good {
            let read = |role, body: &[u8]| {
                let mut d = Direct::new(role);
                d.receive(Instant::now(), A, kind, body, &mut Out::default())
                    .is_ok()
            };
            assert!(read(role, &body), "{kind:#x}");
            for n in 0..body.len() {
                assert!(!read(role, &body[..n]), "{kind:#x} of {n}");
            }
            assert!(!read(role, &[&body[..], &[0]].concat()), "{kind:#x}");
            let other = match role {
                Role::Server => Role::Client,
                Role::Client => Role::Server,
            };
            assert_eq!(read(other, &body), kind == OFF, "{kind:#x}");
        }
        // Neither an address family nor a yes or no.
        let mut d = Direct::new(Role::Server);
        let mut body = here(7, "10.0.0.1:1");
        body[4] = 5;
        let mut out = Out::default();
        assert!(d.receive(Instant::now(), A, HERE, &body, &mut out).is_err());
    }

    #[test]
    fn a_server_cannot_pile_up_introductions() {
        let (mut d, mut out, now) = (Direct::new(Role::Client), Out::default(), Instant::now());
        let meet = |attempt: u32| {
            let mut body = attempt.to_be_bytes().to_vec();
            body.push(0);
            body.extend([5; 64]);
            body
        };
        for i in 0..MOST as u32 {
            d.receive(now, A, MEET, &meet(i), &mut out).unwrap();
        }
        assert!(d.receive(now, A, MEET, &meet(99), &mut out).is_err());
        // They end by themselves, a little after those of the server at the latest.
        assert_eq!(d.tick(now + PATIENCE, &mut out), None);
        d.receive(now, A, MEET, &meet(99), &mut out).unwrap();
    }

    #[test]
    fn a_local_address_has_to_make_sense() {
        let fine = |local, public| plausible(addr(local), addr(public));
        assert!(fine("192.168.1.2:5", "7.7.7.7:9"));
        assert!(fine("100.64.0.1:5", "7.7.7.7:9"));
        assert!(fine("7.7.7.7:5", "7.7.7.7:9"));
        assert!(fine("[fd00::1]:5", "[2001:db8::1]:9"));
        assert!(!fine("7.7.7.8:5", "7.7.7.7:9"));
        assert!(!fine("127.0.0.1:5", "7.7.7.7:9"));
        assert!(!fine("[fd00::1]:5", "7.7.7.7:9"));
        assert!(!fine("[::1]:5", "[2001:db8::1]:9"));
    }
}
