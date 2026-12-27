//! Random operations on a server and its clients, on a network that loses, repeats, damages
//! and misdirects datagrams, with peers that hold the keys but send nonsense. A seed decides
//! everything that happens, so a failure can be repeated.
//!
//! `cargo test -p velark-native --lib fuzz` runs a short round. To search further:
//! `FUZZ_SECS=600 FUZZ_SEED=1000 cargo test --release -p velark-native --lib fuzz -- --nocapture`
//! `FUZZ_SEED=1234 FUZZ_COUNT=1 ...` repeats seed 1234. Set the environment variables
//! `CARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS` and `CARGO_PROFILE_RELEASE_OVERFLOW_CHECKS` to
//! `true` for a release run that still checks.
use super::*;
use crate::{
    channel::Mode,
    handshake::{Extension, Initiator},
    sim::net::Rng,
    wire::{
        ACK_WORDS, Ack, Data, F_CLOSE, F_LAZY, F_PATH_CHALLENGE, F_PATH_RESPONSE, F_PING,
        F_REBUILT, MAX_FRAGMENT, MAX_SEGMENT, Shard, Writer,
    },
};
use std::{
    cell::Cell,
    collections::{BTreeMap, VecDeque},
};

/// Seeds that found a fault once. They run with every test. A seed stops meaning the same when
/// the fuzzer changes, so each of these faults has a test of its own too.
const REGRESSIONS: &[u64] = &[
    500_349,    // cookie taken for a dial past its time
    440,        // early message sent again after a revocation
    3199,       // old acknowledgement read as new after a change of keys
    20_000_936, // endpoint slept past a sum
];

const NODES: usize = 4;
const MS: time::Duration = time::Duration::from_millis(1);
/// Starts the payload of an early message, and of no other.
const EARLY: u8 = 0xea;

struct Dice(Rng);
impl Dice {
    fn below(&mut self, n: usize) -> usize {
        ((self.0.next() >> 8) % n.max(1) as u64) as usize
    }
    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }
    fn of<T: Copy>(&mut self, choices: &[T]) -> T {
        choices[self.below(choices.len())]
    }
    fn bytes(&mut self, n: usize) -> Vec<u8> {
        (0..n).map(|_| self.0.next() as u8).collect()
    }
}

/// A session of one node.
type At = (usize, ConnId);

/// What the application knows about a session.
#[derive(Default)]
struct Seen {
    connected: bool,
    closed: bool,
    /// Frames that no honest peer sends went in, one way or the other.
    tainted: bool,
    /// The session at the other end.
    partner: Option<At>,
    /// Accepted messages by channel, without the early one.
    sent: BTreeMap<u8, Vec<Vec<u8>>>,
    /// How many of the partner's were delivered here, and which.
    got: BTreeMap<u8, (usize, Vec<bool>)>,
}

struct Node {
    end: Endpoint,
    addr: SocketAddr,
    key: PublicKey,
    identity: Identity,
    large: bool,
    token: Option<ResumeToken>,
}

struct Datagram {
    to: usize,
    from: SocketAddr,
    bytes: Vec<u8>,
}

#[derive(Default, Debug)]
struct Counts {
    steps: u64,
    connected: u64,
    delivered: u64,
    early: u64,
    closed: u64,
    protocol: u64,
    forged: u64,
    reliable_checked: u64,
    /// Of the sessions still open at the end: what the network made them do.
    rebuilt: u64,
    moved: u64,
    large: u64,
}
/// What some session of a run was made to do.
#[derive(Default)]
struct Reached {
    rebuilt: HashSet<At>,
    moved: HashSet<At>,
    large: HashSet<At>,
}
impl Counts {
    fn add(&mut self, o: &Counts) {
        self.steps += o.steps;
        self.connected += o.connected;
        self.delivered += o.delivered;
        self.early += o.early;
        self.closed += o.closed;
        self.protocol += o.protocol;
        self.forged += o.forged;
        self.reliable_checked += o.reliable_checked;
        self.rebuilt += o.rebuilt;
        self.moved += o.moved;
        self.large += o.large;
    }
}

enum Got {
    Connected(ConnId),
    Message(ConnId, u8, Vec<u8>),
    Closed(ConnId, CloseReason),
}
fn own(e: Event<'_>) -> Got {
    match e {
        Event::Connected { conn, .. } => Got::Connected(conn),
        Event::Message {
            conn,
            channel,
            payload,
        } => Got::Message(conn, channel, payload.to_vec()),
        Event::Closed { conn, reason } => Got::Closed(conn, reason),
    }
}

struct World {
    dice: Dice,
    now: time::Instant,
    channels: Vec<ChannelConfig>,
    nodes: Vec<Node>,
    seen: HashMap<At, Seen>,
    wire: VecDeque<Datagram>,
    /// Datagrams to send again much later.
    old: Vec<(usize, SocketAddr, Vec<u8>)>,
    /// By node. Two with one key are two endpoints, and each may take the same handshake.
    early_got: HashSet<(usize, Vec<u8>)>,
    early_sent: u64,
    /// Peers send nonsense.
    hostile: bool,
    /// How often in a hundred the network harms a datagram. Sessions of a mild one live
    /// long enough to reach deeper states.
    harm: usize,
    gentle: bool,
    /// Nothing is damaged any more.
    healing: bool,
    mtu: usize,
    counts: Counts,
    reached: Reached,
    /// An id came round again. It names two sessions, so nothing can be told apart.
    void: bool,
}

fn address(node: usize, moves: usize) -> SocketAddr {
    ([10, node as u8, (moves >> 8) as u8, moves as u8], 4000).into()
}

fn channel(d: &mut Dice, id: u8) -> ChannelConfig {
    let base = match d.below(3) {
        0 => ChannelConfig::unordered(id),
        1 => ChannelConfig::latest(id),
        _ => ChannelConfig::reliable(id),
    };
    let max = d.of(&[10, 300, 1200, 5000, 70_000, 200_000]);
    let mut c = base
        .priority(d.of(&[0, 128, 128, 255]))
        .max_message(max)
        .queue_bytes(max.max(d.of(&[1, 3000, 100_000, 1_000_000])))
        .early(d.chance(40))
        .patience(d.of(&[0, 0, 1, 8]))
        .repair(d.chance(75));
    if c.mode == Mode::Reliable {
        c = c
            .window(d.of(&[1, 2, 4, 32, 128, 2048]))
            .accept(d.of(&[0, 0, 8, 300]))
            .ordered(d.chance(70));
    } else if d.chance(40) {
        c = c.max_age(MS * d.of(&[0, 1, 30, 200, 100_000]));
    }
    c
}

impl World {
    fn new(seed: u64) -> Self {
        let mut dice = Dice(Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1));
        // Spread neighbouring seeds apart.
        for _ in 0..8 {
            dice.0.next();
        }
        let d = &mut dice;
        let count = 1 + d.below(5) as u8;
        let channels: Vec<_> = (0..count).map(|i| channel(d, i * 60)).collect();
        let start = time::Instant::now();
        let identities: Vec<_> = (0..NODES)
            .map(|i| Identity::from_private([i as u8 + 1; 32]))
            .collect();
        // Now and then two clients share a key, as two programs of one user may.
        let shared = d.chance(25);
        let harm = d.of(&[1, 5, 18, 18, 40]);
        // In a gentle world sessions are left in peace, long enough to fill windows, find
        // larger datagrams and change keys.
        let gentle = harm == 1;
        let hostile = !gentle && d.chance(70);
        let mut nodes = vec![];
        for i in 0..NODES {
            let identity = identities[if shared && i == 3 { 1 } else { i }].clone();
            let mut config = Config::new(identity.clone(), channels.clone());
            config.allowed_peers.insert(identities[0].public());
            if i == 0 {
                config.allowed_peers.insert(identities[1].public());
                if d.chance(70) {
                    config.allowed_peers.insert(identities[2].public());
                }
            }
            config.max_sessions = d.of(&[2, 4, 8, 1024]);
            config.max_half_open = d.of(&[1, 2, 4, 64]);
            config.max_sessions_per_peer = d.of(&[0, 1, 2, 4]);
            config.max_strangers = d.of(&[0, 1, 4]);
            config.max_strangers_per_host = d.of(&[0, 1, 8]);
            config.handshakes_per_second = d.of(&[1, 4, 200, 200]);
            config.quick_handshakes_per_second = d.of(&[0, 1, 50]);
            config.padding = d.of(&[0, 0, 1, 64, 1200]);
            config.idle_timeout = MS * d.of(&[200, 1000, 5000, 15_000, 60_000]);
            if gentle {
                config.idle_timeout = MS * 60_000;
                config.max_sessions = 1024;
                config.session_queue_bytes = usize::MAX;
                config.handshakes_per_second = 200;
            }
            config.keepalive = d.of(&[None, Some(MS), Some(MS * 70), Some(MS * 5000)]);
            config.max_datagram = d.of(&[1200, 1300, 1452, 4000, MAX_DATAGRAM]);
            config.session_queue_bytes = d.of(&[500, 5000, 300_000, usize::MAX, usize::MAX]);
            let key = identity.public();
            let mut end = Endpoint::new(start, config).unwrap();
            end.dice.set(Some(d.0.next() | 1));
            let large = d.chance(50);
            if large {
                end.allow_large_datagrams();
            }
            nodes.push(Node {
                end,
                addr: address(i, 0),
                key,
                identity,
                large,
                token: None,
            });
        }
        let mtu = match gentle {
            true => MAX_DATAGRAM,
            false => d.of(&[1200, 1452, 1500, MAX_DATAGRAM]),
        };
        Self {
            dice,
            now: start,
            channels,
            nodes,
            seen: HashMap::new(),
            wire: VecDeque::new(),
            old: Vec::new(),
            early_got: HashSet::new(),
            early_sent: 0,
            hostile,
            harm,
            gentle,
            healing: false,
            mtu,
            counts: Counts::default(),
            reached: Reached::default(),
            void: false,
        }
    }

    // ---- what the endpoints hand out ----

    /// The other end of each session, as far as both ends have one.
    fn pair_up(&mut self) {
        for n in 0..NODES {
            let found: Vec<_> = self.nodes[n]
                .end
                .entries
                .iter()
                .flatten()
                .filter_map(|e| match &e.kind {
                    Kind::Open(s) => Some((e.id, ConnId(s.conn.remote_cid()), s.peer)),
                    Kind::Dialing(_) => None,
                })
                .collect();
            for (id, remote, peer) in found {
                if let Some((_, known)) = self.seen.get(&(n, id)).and_then(|s| s.partner) {
                    // The id of a session that ended before anybody heard of it came round again.
                    self.void |= known != remote;
                    continue;
                }
                // Two clients may share a key, but only one of them dialed with this id.
                let other = (0..NODES).find(|&m| {
                    let theirs = self.nodes[m].end.entry(remote).map(|e| &e.kind);
                    let back = matches!(theirs, Some(Kind::Open(s)) if s.conn.remote_cid() == id.0);
                    m != n && self.nodes[m].key == peer && back
                });
                // The server of an early message is live while its client is still dialing.
                let other = other.or_else(|| {
                    (0..NODES).find(|&m| {
                        let theirs = self.nodes[m].end.entry(remote).map(|e| &e.kind);
                        let dialing = matches!(theirs, Some(Kind::Dialing(_)));
                        m != n && self.nodes[m].key == peer && dialing
                    })
                });
                let other = other.or_else(|| {
                    (0..NODES).find(|&m| {
                        m != n && self.nodes[m].key == peer && self.seen.contains_key(&(m, remote))
                    })
                });
                if let Some(m) = other {
                    self.seen.entry((n, id)).or_default().partner = Some((m, remote));
                }
            }
        }
    }

    fn handle(&mut self, n: usize, events: Vec<Got>) {
        self.pair_up();
        for e in events {
            match e {
                Got::Connected(id) => {
                    let s = self.seen.entry((n, id)).or_default();
                    // Only sixteen bits of an id change when a slot is used again.
                    self.void |= s.closed;
                    assert!(!s.connected || s.closed, "connected twice: {n} {id:?}");
                    s.connected = true;
                    self.counts.connected += 1;
                    if let Some(token) = self.nodes[n].end.resume_token(id) {
                        self.nodes[n].token = Some(token);
                    }
                }
                // With a reused id there is no telling whose end this is.
                Got::Closed(..) if self.void => {}
                Got::Closed(id, reason) => {
                    let s = self.seen.get_mut(&(n, id)).expect("closed unannounced");
                    assert!(!std::mem::replace(&mut s.closed, true), "closed twice");
                    self.counts.closed += 1;
                    if reason == CloseReason::Protocol {
                        // Honest peers break no rules, however bad the network.
                        assert!(s.tainted, "protocol violation between honest peers: {n}");
                        self.counts.protocol += 1;
                    }
                }
                Got::Message(id, channel, payload) if !self.void => {
                    self.message((n, id), channel, payload);
                }
                Got::Message(..) => {}
            }
        }
    }

    fn message(&mut self, at: At, channel: u8, payload: Vec<u8>) {
        let cfg = self.channels.iter().find(|c| c.id == channel);
        let cfg = cfg.expect("message on an unknown channel");
        let (mode, ordered) = (cfg.mode, cfg.ordered);
        assert!(payload.len() <= cfg.max_message, "longer than the channel");
        self.counts.delivered += 1;
        let s = self.seen.get(&at).expect("message without a session");
        assert!(s.connected && !s.closed, "message outside a session");
        if s.tainted {
            return;
        }
        if payload.first() == Some(&EARLY) {
            self.counts.early += 1;
            assert!(
                self.early_got.insert((at.0, payload)),
                "early message twice"
            );
            return;
        }
        let Some(from) = s.partner else {
            panic!("message from nobody at {at:?} on {channel}");
        };
        let sent = self.seen.get(&from).and_then(|s| s.sent.get(&channel));
        let sent = sent.cloned().unwrap_or_default();
        let (count, which) = self
            .seen
            .get_mut(&at)
            .map(|s| s.got.entry(channel).or_default())
            .expect("just looked");
        which.resize(sent.len(), false);
        match mode {
            Mode::Reliable if ordered => {
                assert_eq!(
                    sent.get(*count),
                    Some(&payload),
                    "reliable order on {channel} at {at:?}, message {count}"
                );
                *count += 1;
            }
            Mode::Latest => {
                // `count` is one past the newest delivered.
                let i = (*count..sent.len()).find(|&i| sent[i] == payload);
                *count = 1 + i.expect("latest went back, or was never sent");
            }
            _ => {
                let i = (0..sent.len()).find(|&i| !which[i] && sent[i] == payload);
                which[i.expect("delivered twice, or never sent")] = true;
                *count += 1;
            }
        }
    }

    // ---- driving ----

    fn put(&mut self, n: usize, to: SocketAddr, bytes: Vec<u8>) {
        let node = &self.nodes[n];
        let most = if node.large {
            node.end.config.max_datagram
        } else {
            BASE_DATAGRAM
        };
        assert!(bytes.len() <= most.max(BASE_DATAGRAM), "{}", bytes.len());
        if bytes.len() > self.mtu {
            return;
        }
        // The second byte of the address tells the node, wherever it has moved.
        let std::net::IpAddr::V4(ip) = to.ip() else {
            return;
        };
        let dest = usize::from(ip.octets()[1]);
        if dest >= NODES || self.nodes[dest].addr != to {
            return;
        }
        let from = node.addr;
        self.wire.push_back(Datagram {
            to: dest,
            from,
            bytes,
        });
    }

    fn transmit(&mut self, n: usize) {
        let mut out = [0; MAX_DATAGRAM];
        for count in 0.. {
            assert!(count < 30_000, "never done sending");
            let Some((len, to)) = self.nodes[n].end.poll_transmit(self.now, &mut out) else {
                break;
            };
            self.put(n, to, out[..len].to_vec());
        }
    }

    /// Run timers and send until the endpoint has nothing left to do now.
    fn drive(&mut self, n: usize) {
        for round in 0.. {
            let mut events = vec![];
            let now = self.now;
            self.nodes[n].end.on_timeout(now, |e| events.push(own(e)));
            self.handle(n, events);
            self.transmit(n);
            if self.nodes[n].end.next_timeout().is_none_or(|t| t > now) {
                break;
            }
            assert!(
                round < 8,
                "busy loop: the next timer is never in the future"
            );
        }
        self.timers_never_late(n);
    }

    fn timers_never_late(&self, n: usize) {
        let end = &self.nodes[n].end;
        for (i, e) in end.entries.iter().enumerate() {
            let Some(e) = e else { continue };
            let exact = match &e.kind {
                Kind::Dialing(d) => d.deadline.min(d.retry_at),
                Kind::Open(s) if !s.usable() => s.opened + HANDSHAKE_TIMEOUT,
                Kind::Open(s) => match s.half_open {
                    Some(_) => s.conn.next_timeout().min(s.opened + HANDSHAKE_TIMEOUT),
                    None => s.conn.next_timeout(),
                },
            };
            assert!(end.due[i] <= exact, "timer of a session is late on {n}");
            assert!(
                end.block_due[i / TIMER_BLOCK] <= end.due[i],
                "block is late"
            );
            assert!(end.wake <= end.block_due[i / TIMER_BLOCK], "wake is late");
        }
    }

    fn check(&self) {
        for node in &self.nodes {
            let end = &node.end;
            let free: HashSet<_> = end.free.iter().map(|i| usize::from(*i)).collect();
            assert_eq!(free.len(), end.free.len(), "slot freed twice");
            assert!(
                end.entries.len() <= end.config.max_sessions,
                "session limit"
            );
            assert_eq!(end.due.len(), end.entries.len());
            let (mut half_open, mut strangers, mut queued) = (0, 0, 0);
            let mut peers: HashMap<PublicKey, usize> = HashMap::new();
            for (i, e) in end.entries.iter().enumerate() {
                assert_eq!(e.is_none(), free.contains(&i), "slot {i}");
                let Some(e) = e else { continue };
                assert_eq!(e.id.index(), i);
                queued += usize::from(e.queued);
                let Kind::Open(s) = &e.kind else { continue };
                s.conn.check();
                if let Some(h) = &s.half_open {
                    half_open += 1;
                    assert_eq!(end.attempts.get(&h.attempt), Some(&e.id), "attempt lost");
                }
                if s.inbound {
                    strangers += usize::from(!end.is_allowed(&s.peer));
                    if s.usable() {
                        *peers.entry(s.peer).or_default() += 1;
                    }
                }
            }
            assert_eq!(end.attempts.len(), half_open, "attempts without a session");
            assert!(half_open <= end.config.max_half_open, "half-open limit");
            assert!(strangers <= end.config.max_strangers, "stranger limit");
            let most = end.config.max_sessions_per_peer.max(1);
            assert!(peers.values().all(|n| *n <= most), "sessions of one peer");
            let listed = end.active.iter().filter(|id| end.entry(**id).is_some());
            assert_eq!(listed.count(), queued, "queued flags");
        }
    }

    fn sample(&mut self) {
        for n in 0..NODES {
            for id in self.ids(n) {
                let Some(s) = self.nodes[n].end.stats(id) else {
                    continue;
                };
                if s.packets_rebuilt + s.messages_rebuilt > 0 {
                    self.reached.rebuilt.insert((n, id));
                }
                if s.migrations > 0 {
                    self.reached.moved.insert((n, id));
                }
                if s.datagram_size > BASE_DATAGRAM {
                    self.reached.large.insert((n, id));
                }
            }
        }
    }

    // ---- operations ----

    fn ids(&self, n: usize) -> Vec<ConnId> {
        let entries = self.nodes[n].end.entries.iter().flatten();
        entries.map(|e| e.id).collect()
    }
    fn some_session(&mut self) -> Option<At> {
        for _ in 0..NODES {
            let n = self.dice.below(NODES);
            let ids = self.ids(n);
            if !ids.is_empty() {
                return Some((n, ids[self.dice.below(ids.len())]));
            }
        }
        None
    }

    fn payload(&mut self, cfg: &ChannelConfig) -> Vec<u8> {
        let max = cfg.max_message;
        let d = &mut self.dice;
        let mut len = match d.below(8) {
            0 => d.below(10),
            1 => d.of(&[299, 300, 301, 1077, 1078, 1079, 1119, 1120, 1121]),
            2 => d.of(&[1400, 1401, 2240, 2241, 4800]),
            3 if d.chance(20) => max - d.below(2),
            4 => max + 1,
            _ => d.below(1200),
        };
        // Short ones could not be told apart where they may be missing or out of order.
        if !(cfg.mode == Mode::Reliable && cfg.ordered) {
            len = len.max(8);
        }
        let mut p = d.bytes(len.min(16));
        p.resize(len, len as u8);
        if let Some(b) = p.first_mut() {
            *b &= 0x7f;
        }
        p
    }

    fn send(&mut self, (n, id): At) {
        let i = self.dice.below(self.channels.len());
        let cfg = self.channels[i].clone();
        let payload = self.payload(&cfg);
        let mut out = [0; MAX_DATAGRAM];
        let result = self.nodes[n]
            .end
            .send(self.now, id, cfg.id, &payload, &mut out);
        match result {
            Ok((sent, to)) => {
                assert!(payload.len() <= cfg.max_message);
                let s = self.seen.entry((n, id)).or_default();
                s.sent.entry(cfg.id).or_default().push(payload);
                if let Sent::Datagram(len) = sent {
                    self.put(n, to, out[..len].to_vec());
                }
            }
            Err(SendError::TooLarge) => assert!(payload.len() > cfg.max_message),
            Err(SendError::UnknownChannel) => panic!("channel {} is unknown", cfg.id),
            Err(SendError::Full | SendError::NotConnected) => {}
        }
    }

    fn connect(&mut self) {
        let client = 1 + self.dice.below(NODES - 1);
        let (from, to) = match self.dice.chance(90) {
            true => (client, 0),
            false => (0, client),
        };
        let (addr, key) = (self.nodes[to].addr, self.nodes[to].key);
        let early = self.channels.iter().find(|c| c.early);
        let early = early.map(|c| (c.id, c.max_message.min(MAX_EARLY)));
        let id = if self.dice.chance(50) {
            self.nodes[from].end.connect(self.now, addr, key)
        } else {
            let token = self.nodes[from].token.filter(|_| self.dice.chance(60));
            let early = early.filter(|(_, most)| *most >= 10 && self.dice.chance(70));
            let message = early.map(|(channel, most)| {
                self.early_sent += 1;
                let mut m = vec![EARLY];
                m.extend_from_slice(&self.early_sent.to_be_bytes());
                m.resize(9 + self.dice.below(most - 9), 7);
                (channel, m)
            });
            let early = message.as_ref().map(|(c, m)| (*c, &m[..]));
            let dialed = self.nodes[from]
                .end
                .connect_early(self.now, addr, key, token, early);
            dialed.ok()
        };
        if let Some(id) = id {
            let old = self.seen.insert((from, id), Seen::default());
            let twin = (0..NODES).any(|m| {
                let same = m != from && self.nodes[m].key == self.nodes[from].key;
                same && self.seen.contains_key(&(m, id))
            });
            self.void |= old.is_some() || twin;
        }
        self.drive(from);
    }

    /// A dial with anything in it, which may be repeated and is never confirmed.
    fn rogue_dial(&mut self) {
        let n = 1 + self.dice.below(NODES - 1);
        let d = &mut self.dice;
        let cid = d.below(1 << 30) as u32;
        let mut nonce = [0; 8];
        nonce.copy_from_slice(&d.bytes(8));
        let channel = match d.chance(80) {
            true => self.channels[d.below(self.channels.len())].id,
            false => d.below(256) as u8,
        };
        self.early_sent += 1;
        let mut message = vec![EARLY];
        message.extend_from_slice(&self.early_sent.to_be_bytes());
        message.resize(9 + d.below(MAX_EARLY - 9), 3);
        let extension = d.chance(70).then(|| Extension {
            token: self.nodes[n].token.filter(|_| d.chance(50)),
            early: d
                .chance(70)
                .then(|| (channel, Zeroizing::new(message.clone()))),
        });
        let server = self.nodes[0].key;
        let Some(mut dial) =
            Initiator::new(&self.nodes[n].identity, &server, cid, nonce, extension)
        else {
            return;
        };
        // The server may answer with a cookie first.
        for _ in 0..2 {
            let mut init = dial.packet.to_vec();
            if self.dice.chance(30) {
                self.old.push((0, self.nodes[n].addr, init.clone()));
            }
            let mut out = [0; MAX_DATAGRAM];
            let mut events = vec![];
            let from = self.nodes[n].addr;
            let now = self.now;
            let reply = self.nodes[0]
                .end
                .receive(now, from, &mut init, &mut out, |e| events.push(own(e)));
            // What comes of a rogue dial has no partner to compare with.
            for e in &events {
                if let Got::Message(_, _, m) = e {
                    assert_eq!(m, &message, "another early message");
                }
            }
            self.handle(0, events);
            let Some(len) = reply else { break };
            if !dial.cookie(&out[..len]) {
                break;
            }
        }
        self.drive(0);
    }

    fn receive(&mut self, mut p: Datagram) {
        let mut out = [0; MAX_DATAGRAM];
        let mut events = vec![];
        let now = self.now;
        let reply = self.nodes[p.to]
            .end
            .receive(now, p.from, &mut p.bytes, &mut out, |e| {
                events.push(own(e));
            });
        self.handle(p.to, events);
        if let Some(len) = reply {
            self.put(p.to, p.from, out[..len].to_vec());
        }
        if self.dice.chance(95) || self.healing {
            self.drive(p.to);
        } else {
            self.transmit(p.to);
        }
    }

    fn network(&mut self) {
        if self.wire.is_empty() {
            return;
        }
        for _ in 0..1 + self.dice.below(12) {
            let i = match self.dice.chance(85) {
                true => 0,
                false => self.dice.below(self.wire.len()),
            };
            let Some(mut p) = self.wire.remove(i) else {
                return;
            };
            if self.dice.chance(3) {
                self.old.push((p.to, p.from, p.bytes.clone()));
            }
            let fate = match self.dice.chance(self.harm) {
                true => self.dice.below(18),
                false => 99,
            };
            match fate {
                // Lost.
                0..=7 => continue,
                // Repeated.
                8..=11 => self.wire.push_back(Datagram {
                    bytes: p.bytes.clone(),
                    ..p
                }),
                // Damaged.
                12..=14 => {
                    let n = p.bytes.len();
                    match self.dice.below(4) {
                        0 => p.bytes.truncate(self.dice.below(n)),
                        1 => p
                            .bytes
                            .extend(std::iter::repeat_n(0, 1 + self.dice.below(40))),
                        _ => {
                            for _ in 0..1 + self.dice.below(3) {
                                let at = match self.dice.chance(50) {
                                    true => self.dice.below(n.min(20)),
                                    false => self.dice.below(n),
                                };
                                p.bytes[at] ^= 1 << self.dice.below(8);
                            }
                        }
                    }
                }
                // Sent from somewhere else, delivered elsewhere, or named for another session.
                15 => p.from = address(1 + self.dice.below(NODES - 1), self.dice.below(4)),
                16 => p.to = self.dice.below(NODES),
                17 => {
                    if let Some((n, id)) = self.some_session()
                        && p.bytes.len() >= 5
                    {
                        p.to = n;
                        p.bytes[1..5].copy_from_slice(&id.0.to_be_bytes());
                    }
                }
                _ => {}
            }
            self.receive(p);
        }
    }

    fn replay(&mut self) {
        if self.old.is_empty() {
            return;
        }
        let i = self.dice.below(self.old.len());
        let (to, mut from, bytes) = self.old[i].clone();
        if self.dice.chance(30) {
            from = address(self.dice.below(NODES), self.dice.below(4));
        }
        self.receive(Datagram { to, from, bytes });
        if self.old.len() > 40 {
            self.old.swap_remove(i);
        }
    }

    fn time(&mut self) {
        match self.dice.below(100) {
            0..=54 => self.now += time::Duration::from_micros(self.dice.below(4000) as u64),
            55..=69 => self.now += MS * self.dice.below(200) as u32,
            70..=94 => {
                let next = self.nodes.iter().filter_map(|n| n.end.next_timeout()).min();
                if let Some(t) = next {
                    // No timer may hide behind an endless jump.
                    self.now = self.now.max(t.min(self.now + MS * 130_000));
                }
            }
            95..=98 => self.now += MS * (500 + self.dice.below(6000) as u32),
            _ if self.gentle && self.dice.chance(80) => {}
            _ => self.now += MS * (100_000 + self.dice.below(40_000) as u32),
        }
        for n in 0..NODES {
            // Sometimes a program is busy elsewhere and lets its timers wait.
            if self.dice.chance(92) {
                self.drive(n);
            }
        }
    }

    fn move_node(&mut self) {
        let n = self.dice.below(NODES);
        self.nodes[n].addr = address(n, 1 + self.dice.below(3));
        if self.dice.chance(60) {
            for id in self.ids(n) {
                self.nodes[n].end.path_changed(self.now, id);
            }
            self.drive(n);
        }
    }

    // ---- the hostile peer ----

    fn hostile_frame(&mut self, victim: &At, w: &mut Writer<'_>, pn: u64, back: u8) {
        let i = self.dice.below(self.channels.len());
        let cfg = self.channels[i].clone();
        let channel = match self.dice.chance(95) {
            true => cfg.id,
            false => cfg.id.wrapping_add(1),
        };
        let expects = match self.nodes[victim.0].end.entry(victim.1).map(|e| &e.kind) {
            Some(Kind::Open(s)) => s.conn.expects(cfg.id),
            _ => 0,
        };
        let d = &mut self.dice;
        let near = |d: &mut Dice| match d.below(6) {
            0 => (expects as u32).wrapping_add(d.below(4) as u32),
            1 => (expects as u32).wrapping_add(d.of(&[31, 32, 127, 128, 299, 300, 2047, 2048])),
            2 => (expects as u32).wrapping_sub(d.below(100) as u32),
            3 => d.0.next() as u32,
            _ => (expects as u32).wrapping_add(d.below(40) as u32),
        };
        match d.below(16) {
            0..=7 => {
                let reliable = cfg.mode == Mode::Reliable;
                let mode = match (cfg.mode, cfg.ordered) {
                    _ if d.chance(3) => 1 + d.below(6) as u8,
                    (Mode::Reliable, false) => d.of(&[5, 5, 6]),
                    (mode, _) => mode as u8,
                };
                let count = match d.below(4) {
                    0 => d.of(&[0, 1, 2, 63, 64, 65, 127, 128, 129, 1023, 1024, 1025]),
                    1 => d.below(65536) as u16,
                    _ => 2 + d.below(4) as u16,
                };
                let edge = [0, 1, 299, 300, 301, 1119, 1120];
                let (shard, len) = match d.below(if reliable { 3 } else { 4 }) {
                    0 | 1 => (None, d.of(&edge)),
                    2 if reliable => {
                        let total = d.of(&[1121, 1122, 1250, 1399, 1400, 1401, 0, 1120]);
                        let second = d.chance(50);
                        let half = match second {
                            false => usize::from(total).div_ceil(2),
                            true => usize::from(total) / 2,
                        };
                        let len = match d.chance(90) {
                            true => half,
                            false => d.of(&edge),
                        };
                        (Some(Shard::Half { second, total }), len)
                    }
                    2 => {
                        let index = match d.chance(80) {
                            true => d.below(usize::from(count.max(1))) as u16,
                            false => d.below(65536) as u16,
                        };
                        let len = match d.chance(80) && index.wrapping_add(1) != count {
                            true => MAX_FRAGMENT,
                            false => d.of(&edge),
                        };
                        (Some(Shard::Data { index, count }), len)
                    }
                    _ => {
                        let row = d.of(&[0, 1, 2, 63, 64, 255]);
                        let last_len = d.of(&[0, 1, 5, 1120, 1121, 65535]);
                        let shard = Shard::Parity {
                            row,
                            count,
                            last_len,
                        };
                        (Some(shard), MAX_FRAGMENT)
                    }
                };
                let len = match reliable && shard.is_none() && d.chance(10) {
                    true => MAX_SEGMENT,
                    false => len,
                };
                let short = d.chance(50);
                let payload = d.bytes(len);
                let frame = Data {
                    mode,
                    channel,
                    seq: near(d),
                    short,
                    shard,
                    more: reliable && d.chance(30),
                    payload: &payload,
                };
                let with_len = d.chance(90);
                if w.room() > frame.header_len(with_len) + len {
                    frame.write(w, with_len);
                }
            }
            8 => {
                // Acknowledgements of anything, sent or not.
                let mut words = [0; ACK_WORDS];
                for word in &mut words {
                    *word = match d.below(3) {
                        0 => 0,
                        1 => u64::MAX,
                        _ => d.0.next(),
                    };
                }
                let ack = Ack {
                    largest: match d.below(3) {
                        0 => d.0.next() as u32,
                        _ => d.below(3000) as u32,
                    },
                    short: false,
                    delay_us: d.of(&[0, 100, 25_000, u32::MAX]),
                    words,
                    len: 1 + d.below(ACK_WORDS),
                };
                if w.room() > 64 {
                    ack.write(1 + d.below(256) as u64, w);
                }
            }
            9 | 10 => {
                // A sum whose only packet never came, so that its content is taken as frames.
                let mut inner = [0; MAX_DATAGRAM];
                let mut frames = Writer {
                    buf: &mut inner,
                    at: 0,
                    end: 600,
                };
                for _ in 0..1 + self.dice.below(3) {
                    if self.dice.chance(80) {
                        self.hostile_data_small(&mut frames);
                    } else {
                        frames.put(&self.dice.bytes(frames.room().min(5)));
                    }
                }
                let n = frames.at;
                let row = self.dice.below(128) as u8;
                if w.room() > 700 {
                    let newest = pn.saturating_sub(u64::from(back));
                    crate::shield::forged_sum(row, newest, back, &inner[..n], w);
                }
            }
            11 => {
                if w.room() > 8 {
                    w.put(&[F_REBUILT]);
                    w.put(&d.bytes(2));
                    w.put(&d.of(&[1u16, 3, 0xffff, 0]).to_be_bytes());
                }
            }
            12 => {
                if w.room() > 12 {
                    w.put(&[d.of(&[F_PATH_CHALLENGE, F_PATH_RESPONSE])]);
                    w.put(&d.bytes(8));
                }
            }
            13 => {
                if w.room() > 2 {
                    w.put(&[d.of(&[F_PING, F_LAZY])]);
                }
            }
            14 if d.chance(10) => {
                if w.room() > 4 {
                    w.put(&[F_CLOSE, 0, 7]);
                }
            }
            _ => {
                let n = d.below(40).min(w.room());
                let junk = d.bytes(n);
                w.put(&junk);
            }
        }
    }

    /// A small whole frame, which may hide in a sum.
    fn hostile_data_small(&mut self, w: &mut Writer<'_>) {
        let i = self.dice.below(self.channels.len());
        let cfg = &self.channels[i];
        let d = &mut self.dice;
        let n = d.below(40);
        let payload = d.bytes(n);
        let frame = Data {
            mode: match (cfg.mode, cfg.ordered) {
                (Mode::Reliable, false) => d.of(&[5, 6]),
                (mode, _) => mode as u8,
            },
            channel: cfg.id,
            seq: d.below(50) as u32,
            short: d.chance(50),
            shard: None,
            more: cfg.mode == Mode::Reliable && d.chance(20),
            payload: &payload,
        };
        if w.room() > frame.header_len(true) + payload.len() {
            frame.write(w, true);
        }
    }

    /// The peer of some session sends a well sealed packet with anything inside.
    fn attack(&mut self) {
        let Some((n, id)) = self.some_session() else {
            return;
        };
        self.pair_up();
        let Some((m, other)) = self.seen.get(&(n, id)).and_then(|s| s.partner) else {
            return;
        };
        // A dial can leave a second session behind, whose keys its peer does not have.
        if self.seen.get(&(m, other)).and_then(|s| s.partner) != Some((n, id)) {
            return;
        }
        for _ in 0..1 + self.dice.below(6) {
            let mut plain = [0; MAX_DATAGRAM];
            let most = match self.dice.chance(90) {
                true => BASE_DATAGRAM - 25,
                false => MAX_DATAGRAM - 25,
            };
            let mut w = Writer {
                buf: &mut plain,
                at: 0,
                end: most,
            };
            let pn = match self.nodes[n].end.entry(id).map(|e| &e.kind) {
                Some(Kind::Open(s)) => s.conn.received(),
                _ => return,
            };
            let back = 1 + self.dice.below(3) as u8;
            for _ in 0..1 + self.dice.below(8) {
                self.hostile_frame(&(n, id), &mut w, pn, back);
            }
            let mut len = w.at;
            if self.dice.chance(10) && len > 0 {
                let at = self.dice.below(len);
                plain[at] ^= 1 << self.dice.below(8);
            }
            if self.dice.chance(5) {
                len = self.dice.below(len + 1);
            }
            let now = self.nodes[m].end.clock.read(self.now);
            let from = self.nodes[m].addr;
            let Some(Kind::Open(s)) = self.nodes[m].end.entry_mut(other).map(|e| &mut e.kind)
            else {
                return;
            };
            let mut out = [0; MAX_DATAGRAM];
            let sealed = s.conn.forge(now, &plain[..len], &mut out);
            for at in [(n, id), (m, other)] {
                self.seen.entry(at).or_default().tainted = true;
            }
            self.counts.forged += 1;
            self.receive(Datagram {
                to: n,
                from,
                bytes: out[..sealed].to_vec(),
            });
        }
    }

    fn step(&mut self) {
        self.counts.steps += 1;
        let mut what = self.dice.below(100);
        // Mostly talk and listen.
        if self.gentle && what >= 80 && self.dice.chance(90) {
            what %= 73;
        }
        match what {
            0..=19 => {
                if let Some(at) = self.some_session() {
                    let burst = match self.dice.chance(3) {
                        true => 300,
                        false => 1 + self.dice.below(6),
                    };
                    for _ in 0..burst {
                        self.send(at);
                    }
                    if self.dice.chance(90) {
                        self.drive(at.0);
                    }
                }
            }
            20..=57 => self.network(),
            58..=72 => self.time(),
            73..=77 => self.connect(),
            78 => self.rogue_dial(),
            79..=81 => self.replay(),
            82 => self.move_node(),
            83..=89 if self.hostile => self.attack(),
            90 if self.dice.chance(40) => {
                if let Some((n, id)) = self.some_session() {
                    self.nodes[n].end.close(id, self.dice.below(100) as u16);
                    if self.dice.chance(80) {
                        self.drive(n);
                    }
                }
            }
            91 if self.dice.chance(15) => {
                let n = self.dice.below(NODES);
                let key = self.nodes[self.dice.below(NODES)].key;
                match self.dice.chance(50) {
                    true => self.nodes[n].end.revoke(&key),
                    false => self.nodes[n].end.allow(key),
                }
                self.drive(n);
            }
            92 => {
                if let Some((n, id)) = self.some_session() {
                    let c = &self.channels[self.dice.below(self.channels.len())];
                    let accepts = c.window.max(c.accept).max(1);
                    let segments = 1 + self.dice.below(accepts);
                    let channel = c.id;
                    self.nodes[n].end.set_window(id, channel, segments);
                    self.drive(n);
                }
            }
            93 if self.dice.chance(20) => {
                self.mtu = self.dice.of(&[1200, 1300, 1452, MAX_DATAGRAM]);
            }
            _ => self.network(),
        }
    }

    /// The network behaves for a while.
    fn calm(&mut self, most: time::Duration, mut done: impl FnMut(&Self) -> bool) {
        let end = self.now + most;
        let mut still = 0;
        while self.now < end && !done(self) {
            // What arrives now goes out a millisecond later.
            let flight: Vec<_> = self.wire.drain(..).collect();
            let busy = !flight.is_empty();
            self.now += MS;
            for p in flight {
                self.receive(p);
            }
            for n in 0..NODES {
                self.drive(n);
            }
            if !busy && self.wire.is_empty() {
                let next = self.nodes.iter().filter_map(|n| n.end.next_timeout()).min();
                match next {
                    Some(t) => self.now = self.now.max(t.min(end)),
                    None => return,
                }
            }
            still += 1;
            assert!(still < 2_000_000, "no end to the traffic");
        }
    }

    /// Reliable messages between two sessions that stay open and saw no nonsense.
    fn missing(&self) -> Option<String> {
        // What arrives is no longer recorded then.
        if self.void {
            return None;
        }
        for (at, s) in &self.seen {
            if s.closed || s.tainted || !self.open(*at) {
                continue;
            }
            let Some(p) = s.partner else { continue };
            let Some(other) = self.seen.get(&p) else {
                continue;
            };
            if other.closed || other.tainted || other.partner != Some(*at) || !self.open(p) {
                continue;
            }
            for c in self.channels.iter().filter(|c| c.mode == Mode::Reliable) {
                let sent = s.sent.get(&c.id).map_or(0, Vec::len);
                let got = other.got.get(&c.id).map_or(0, |g| g.0);
                if got != sent {
                    return Some(format!(
                        "{got} of {sent} messages on {} from {at:?}: {:?} {:?}",
                        c.id,
                        self.nodes[at.0].end.stats(at.1),
                        self.nodes[p.0].end.stats(p.1),
                    ));
                }
            }
        }
        None
    }
    fn open(&self, (n, id): At) -> bool {
        matches!(
            self.nodes[n].end.entry(id).map(|e| &e.kind),
            Some(Kind::Open(s)) if !s.conn.closing()
        )
    }

    /// Heal the network and see that everything arrives, ends and can start again.
    fn finish(&mut self) {
        self.healing = true;
        self.mtu = MAX_DATAGRAM;
        for n in 0..NODES {
            self.drive(n);
        }
        self.calm(MS * 150_000, |w| w.missing().is_none());
        self.check();
        // A session with nothing left to say may still be waiting for an idle peer.
        if let Some(missing) = self.missing() {
            panic!("reliable messages never arrived: {missing}");
        }
        self.counts.reliable_checked += self
            .seen
            .values()
            .flat_map(|s| s.got.values())
            .map(|g| g.0 as u64)
            .sum::<u64>();

        for n in 0..NODES {
            for id in self.ids(n) {
                self.nodes[n].end.close(id, 0);
            }
            self.drive(n);
        }
        self.calm(MS * 90_000, |w| {
            w.nodes.iter().all(|n| n.end.sessions() == 0)
        });
        for n in 0..NODES {
            self.drive(n);
        }
        self.check();
        for (n, node) in self.nodes.iter().enumerate() {
            assert_eq!(node.end.sessions(), 0, "sessions left on {n}");
            assert!(node.end.closed.is_empty());
        }
        for ((n, id), s) in &self.seen {
            assert!(
                !s.connected || s.closed || self.void,
                "no end reported for {id:?} on {n}"
            );
        }

        // Whatever happened, a known client gets in and is heard.
        // Old requests still under way may take the few places there are for half-open
        // sessions. Those end by themselves.
        self.wire.clear();
        self.now += MS * 6000;
        for n in 0..NODES {
            self.drive(n);
        }
        self.wire.clear();
        let (server, key) = (self.nodes[0].addr, self.nodes[0].key);
        let client = self.nodes[1].key;
        self.nodes[0].end.allow(client);
        self.nodes[1].end.allow(key);
        let id = self.nodes[1].end.connect(self.now, server, key);
        let id = id.expect("a session can be opened");
        self.seen.insert((1, id), Seen::default());
        self.drive(1);
        self.calm(MS * 6000, |w| w.seen[&(1, id)].connected);
        assert!(self.seen[&(1, id)].connected, "no new session");
        if self.void {
            return;
        }
        let before = self.counts.delivered;
        let c = self.channels[0].clone();
        let mut out = [0; MAX_DATAGRAM];
        let hello = [1; 10];
        match self.nodes[1].end.send(self.now, id, c.id, &hello, &mut out) {
            Ok((sent, to)) => {
                let s = self.seen.get_mut(&(1, id)).unwrap();
                s.sent.entry(c.id).or_default().push(hello.to_vec());
                if let Sent::Datagram(len) = sent {
                    self.put(1, to, out[..len].to_vec());
                }
            }
            // A session budget may be smaller than any message.
            Err(e) => panic!("cannot send on a new session: {e:?}"),
        }
        self.drive(1);
        self.calm(MS * 6000, |w| w.counts.delivered > before);
        assert!(
            self.void || self.counts.delivered > before,
            "the new session is deaf"
        );
    }
}

thread_local! {
    static STEP: Cell<u64> = const { Cell::new(0) };
}

fn run(seed: u64) -> Counts {
    let mut w = World::new(seed);
    let steps = 200 + w.dice.below(1800);
    for step in 0..steps {
        STEP.set(step as u64);
        w.step();
        if w.void {
            return w.counts;
        }
        if step % 8 == 0 || cfg!(not(debug_assertions)) {
            w.check();
        }
        w.sample();
    }
    w.finish();
    w.counts.rebuilt = w.reached.rebuilt.len() as u64;
    w.counts.moved = w.reached.moved.len() as u64;
    w.counts.large = w.reached.large.len() as u64;
    w.counts
}

fn guarded(seed: u64, total: &mut Counts) {
    match std::panic::catch_unwind(|| run(seed)) {
        Ok(counts) => total.add(&counts),
        Err(e) => {
            eprintln!(
                "fuzz failed at step {}. Repeat it with FUZZ_SEED={seed} FUZZ_COUNT=1",
                STEP.get()
            );
            std::panic::resume_unwind(e);
        }
    }
}

#[test]
fn fuzz_endpoints() {
    let number = |name| std::env::var(name).ok().map(|s| s.parse::<u64>().unwrap());
    let from = number("FUZZ_SEED");
    let (secs, count) = (number("FUZZ_SECS"), number("FUZZ_COUNT"));
    let mut total = Counts::default();
    if from.is_none() && secs.is_none() && count.is_none() {
        REGRESSIONS.iter().for_each(|s| guarded(*s, &mut total));
    }
    let from = from.unwrap_or(1);
    let started = time::Instant::now();
    let mut seeds = 0;
    loop {
        let more = match (secs, count) {
            (_, Some(n)) => seeds < n,
            (Some(s), None) => started.elapsed().as_secs() < s,
            (None, None) => seeds < 2,
        };
        if !more {
            break;
        }
        guarded(from + seeds, &mut total);
        seeds += 1;
    }
    eprintln!(
        "fuzz: seeds {from}..{}, {:?} in {:?}",
        from + seeds,
        total,
        started.elapsed()
    );
    assert!(secs.is_some() || count.is_some() || total.delivered > 100);
}
