//! Sans-I/O endpoint: session table, handshakes and packet demultiplexing.
use crate::{
    channel::ChannelConfig,
    connection::{CloseReason, Connection, Fatal, MAX_CHANNELS, SendError, Sent, Stats, Tuning},
    goodbye::Goodbyes,
    handshake::{
        COOKIE_REPLY, CookieJar, Extension, Identity, Init, Initiator, MAX_EARLY, PublicKey,
        Response, ResumeToken, Spent, TokenJar, token_id,
    },
    time::{Clock, Duration, Instant},
    wire::{
        BASE_DATAGRAM, F_PATH_CHALLENGE, MAX_DATAGRAM, PKT_COOKIE, PKT_DATA, PKT_DATA_SHORT,
        PKT_INIT, PKT_RESPONSE, PathToken,
    },
};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    net::{IpAddr, SocketAddr},
    time,
};
use velark_sys::{Zeroizing, random};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const HANDSHAKE_RETRY: Duration = Duration::from_millis(150);
/// The longest pause between two tries. If it kept doubling, five would be all.
const HANDSHAKE_SLOWEST: Duration = Duration::from_millis(500);
/// Seconds after a dial's message arrived in which another INIT of it may be valid: the
/// client can ask for cookies until its handshake times out, and one lasts 10 seconds.
const DIAL_LIFETIME: u32 = 20;
/// An address can be probed with at most this many cookies per attempt.
const MAX_COOKIES: u8 = 8;
/// Half-open sessions of one dial. There is more than one only if the client moves meanwhile.
const MAX_PER_DIAL: usize = 4;
const MAX_IDLE: time::Duration = time::Duration::from_secs(60);
/// One summary deadline per block of session slots.
const TIMER_BLOCK: usize = 32;

/// Opaque session handle, valid until its [`Event::Closed`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ConnId(u32);
impl ConnId {
    fn index(self) -> usize {
        (self.0 & 0xffff) as usize
    }
}
/// For the way through another language, and back.
impl From<ConnId> for u32 {
    fn from(id: ConnId) -> Self {
        id.0
    }
}
/// A number that no session has is no danger: it is treated like one that ended.
impl From<u32> for ConnId {
    fn from(id: u32) -> Self {
        Self(id)
    }
}

/// Endpoint settings. Defaults accept nobody and define no channels.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Config {
    /// The key pair of this endpoint.
    pub identity: Identity,
    /// Client keys that may connect. [`Endpoint::allow`] adds more later.
    pub allowed_peers: HashSet<PublicKey>,
    /// The channels of every session. The peer needs the same.
    pub channels: Vec<ChannelConfig>,
    /// Outgoing payload bytes retained across all channels of one session, including
    /// repair copies. Defaults to `usize::MAX` (only channel limits apply).
    /// A send that cannot fit even after replacing unreliable messages on its own
    /// channel returns [`SendError::Full`]. Set at least as high as the largest
    /// message you want to queue. This is a local limit and needs no negotiation.
    pub session_queue_bytes: usize,
    /// Sessions of every kind, including unfinished handshakes. At most 65535.
    pub max_sessions: usize,
    /// Inbound sessions whose client has not yet proved possession of the keys.
    pub max_half_open: usize,
    /// Inbound sessions at the same time with one key.
    pub max_sessions_per_peer: usize,
    /// Inbound sessions with keys that are not in `allowed_peers`, including unfinished
    /// ones. They connect like others, except that their early messages are ignored, and the
    /// application decides what they may do: see [`Endpoint::allow`]. 0, the default,
    /// admits none. Keep it well below `max_sessions`, so that known clients find room.
    pub max_strangers: usize,
    /// The same from one address, or from one /64 network of IPv6. New keys cost nothing,
    /// so `max_sessions_per_peer` does not hold strangers back.
    /// Unfinished ones that have not proved their address do not count.
    pub max_strangers_per_host: usize,
    /// Inbound handshakes that may reach public-key cryptography each second.
    pub handshakes_per_second: u32,
    /// How many of these may skip the proof that the client receives at its address, which
    /// saves it a round trip. Further ones first have to return a cookie, and so do all
    /// while a quarter of `max_half_open` or `max_sessions` waits for such clients, or the
    /// server is nearly full. Forged addresses can cost no more than that. 0 always asks.
    pub quick_handshakes_per_second: u32,
    /// Hide the length of messages: datagrams of up to 1200 bytes that carry any grow to a
    /// multiple of this. The length of encrypted voice depends on what is said, if its
    /// bitrate varies. 0, the default, adds nothing. At most 1200. The peer need not know.
    pub padding: usize,
    /// Between 1 ms and 60 s.
    pub idle_timeout: time::Duration,
    /// Send a probe after this much silence, 1 ms to 60 s. Keeps NAT bindings alive.
    pub keepalive: Option<time::Duration>,
    /// Largest datagram for bulk data, 1200 to [`MAX_DATAGRAM`]. A reliable channel with a
    /// backlog looks for the largest size up to this that the path carries. The default
    /// suits ordinary networks. More helps where every link has jumbo frames. Only the
    /// Tokio driver goes beyond 1200, see [`Endpoint::allow_large_datagrams`].
    pub max_datagram: usize,
}
impl Config {
    /// The defaults, which let nobody connect. Change the fields, or use [`Config::allow`].
    pub fn new(identity: Identity, channels: Vec<ChannelConfig>) -> Self {
        Self {
            identity,
            allowed_peers: HashSet::new(),
            channels,
            session_queue_bytes: usize::MAX,
            max_sessions: 1024,
            max_half_open: 64,
            max_sessions_per_peer: 4,
            max_strangers: 0,
            max_strangers_per_host: 8,
            handshakes_per_second: 200,
            quick_handshakes_per_second: 50,
            padding: 0,
            idle_timeout: time::Duration::from_secs(15),
            keepalive: Some(time::Duration::from_secs(5)),
            max_datagram: 1452,
        }
    }
    /// Let the holder of this key connect.
    pub fn allow(mut self, peer: PublicKey) -> Self {
        self.allowed_peers.insert(peer);
        self
    }
    /// Payload bytes one session can be made to hold by its peer.
    pub fn receive_memory_per_session(&self) -> usize {
        self.channels
            .iter()
            .map(ChannelConfig::receive_memory)
            .sum()
    }
    fn check(&self) -> Result<(), ConfigError> {
        let mut ids = HashSet::new();
        if self.channels.len() > MAX_CHANNELS
            || !self.channels.iter().all(|c| c.valid() && ids.insert(c.id))
        {
            return Err(ConfigError::Channels);
        }
        if !(1..=0xffff).contains(&self.max_sessions)
            || !(BASE_DATAGRAM..=MAX_DATAGRAM).contains(&self.max_datagram)
            || self.padding > BASE_DATAGRAM
            || self.idle_timeout < time::Duration::from_millis(1)
            || self.idle_timeout > MAX_IDLE
            || self
                .keepalive
                .is_some_and(|k| k < time::Duration::from_millis(1) || k > MAX_IDLE)
        {
            return Err(ConfigError::Limits);
        }
        Ok(())
    }
}

/// Why an endpoint could not be made from a [`Config`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConfigError {
    /// Duplicate ids, too many channels, or inconsistent limits.
    Channels,
    /// A limit is outside its documented range.
    Limits,
    /// The operating system's random source failed.
    Random,
}
impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Channels => "invalid channel configuration",
            Self::Limits => "limit out of range",
            Self::Random => "random source unavailable",
        })
    }
}
impl std::error::Error for ConfigError {}

/// Something for the application. Payloads borrow the receive buffer.
#[derive(Debug, PartialEq, Eq)]
pub enum Event<'a> {
    /// The peer proved possession of this static key and the session keys.
    Connected {
        /// The session.
        conn: ConnId,
        /// The key of the peer.
        peer: PublicKey,
    },
    /// A message arrived on a channel.
    Message {
        /// The session.
        conn: ConnId,
        /// The channel that it was sent on.
        channel: u8,
        /// What the peer sent, only until the callback returns.
        payload: &'a [u8],
    },
    /// The last event of a session, also of one that never got as far as `Connected`.
    Closed {
        /// The session.
        conn: ConnId,
        /// Why it ended.
        reason: CloseReason,
    },
}

/// So many per second, with as many at once after a quiet second. What was used comes back
/// bit by bit. If all of it came back at once, whoever is there at that moment would take
/// it, and those who wait between two tries might never get any.
#[derive(Clone, Copy)]
struct Allowance(
    /// When all of it is there again.
    Instant,
);
impl Allowance {
    fn left(self, now: Instant, per_second: u32) -> bool {
        const SECOND: Duration = Duration::from_secs(1);
        per_second > 0 && self.0.saturating_duration_since(now) + SECOND / per_second <= SECOND
    }
    fn take(&mut self, now: Instant, per_second: u32) -> bool {
        let left = self.left(now, per_second);
        if left {
            self.0 = self.0.max(now) + Duration::from_secs(1) / per_second;
        }
        left
    }
}

/// When something left, if it did so only once.
#[derive(Clone, Copy)]
enum Once {
    Never,
    At(Instant),
    Repeated,
}
impl Once {
    fn again(&mut self, now: Instant) {
        *self = match self {
            Self::Never => Self::At(now),
            _ => Self::Repeated,
        };
    }
    fn since(self, now: Instant) -> Option<Duration> {
        match self {
            Self::At(at) => Some(now.saturating_duration_since(at)),
            _ => None,
        }
    }
}

struct Dialing {
    initiator: Initiator,
    peer: PublicKey,
    deadline: Instant,
    retry_at: Instant,
    retry: Duration,
    cookies: u8,
    due: bool,
    /// When the packet left, as long as it did so once. Of several nobody knows which one was
    /// answered.
    sent: Once,
}
struct Session {
    conn: Connection,
    peer: PublicKey,
    opened: Instant,
    /// Present until the client's first authentic packet arrives.
    half_open: Option<HalfOpen>,
    /// Accepted here rather than dialed. Only such a peer may change its address.
    inbound: bool,
    /// An address the peer appeared at but has not yet proved to receive at.
    probe: Option<Probe>,
    token: Option<ResumeToken>,
}
struct Probe {
    addr: SocketAddr,
    token: PathToken,
    due: bool,
}
struct HalfOpen {
    attempt: Attempt,
    response: Response,
    /// The client has not shown that it receives at its address.
    quick: bool,
    /// The application knows of the session because an early message came with it.
    announced: bool,
    /// When the response left.
    sent: Once,
}
impl Session {
    /// Ready for the application, even if the client has yet to confirm the keys.
    fn usable(&self) -> bool {
        self.half_open.as_ref().is_none_or(|h| h.announced)
    }
}
type Attempt = (SocketAddr, u32, [u8; 8]);

enum Kind {
    Dialing(Box<Dialing>),
    Open(Box<Session>),
}
struct Entry {
    id: ConnId,
    addr: SocketAddr,
    /// Listed in `Endpoint::active`.
    queued: bool,
    kind: Kind,
}

/// Client key, connection id and nonce.
type Dial = (PublicKey, u32, [u8; 8]);

/// A client, a server, or both, without any I/O.
pub struct Endpoint {
    config: Config,
    /// Datagrams beyond the base size may be tried.
    large: bool,
    cookies: CookieJar,
    tokens: TokenJar,
    /// Dials that brought an early message, and whether it was delivered.
    decided: Spent<(Dial, bool)>,
    clock: Clock,
    started: Instant,
    entries: Vec<Option<Entry>>,
    free: Vec<u16>,
    /// What tells the sessions of a slot apart: the last tag of each, and the step to the next.
    tags: Vec<(u16, u16)>,
    attempts: HashMap<Attempt, ConnId>,
    /// Sessions that may have something to transmit.
    active: VecDeque<ConnId>,
    /// Sessions removed outside an event callback.
    closed: Vec<(ConnId, CloseReason)>,
    goodbyes: Goodbyes,
    /// Never later than the earliest real deadline.
    wake: Instant,
    /// When each entry needs its timer at the latest, by index. Scanning this is much
    /// cheaper than visiting every session.
    due: Vec<Instant>,
    /// Like `wake`, each minimum may be early but never late. Moving or
    /// cancelling a timer need not scan its block to update the minimum.
    block_due: Vec<Instant>,
    handshakes: Allowance,
    quick_handshakes: Allowance,
    /// By host, so that none uses up what is there for all.
    by_host: HashMap<u64, Allowance>,
    /// When hosts that have been quiet were last forgotten.
    swept: Instant,
    /// Makes ids and seeds repeatable in the fuzzer.
    #[cfg(test)]
    dice: std::cell::Cell<Option<u64>>,
}

impl Endpoint {
    /// An endpoint without sessions. `now` is the current time.
    pub fn new(now: time::Instant, config: Config) -> Result<Self, ConfigError> {
        let clock = Clock::new(now);
        let now = clock.read(now);
        config.check()?;
        let (mut key, mut token_key) = ([0; 32], [0; 32]);
        random(&mut key).map_err(|_| ConfigError::Random)?;
        random(&mut token_key).map_err(|_| ConfigError::Random)?;
        Ok(Self {
            large: false,
            cookies: CookieJar::new(&key),
            tokens: TokenJar::new(&token_key),
            // Handshakes are limited per second, so this has room for all of them.
            decided: Spent::new(
                DIAL_LIFETIME,
                (DIAL_LIFETIME as usize + 3).saturating_mul(config.handshakes_per_second as usize),
            ),
            clock,
            started: now,
            entries: Vec::new(),
            free: Vec::new(),
            tags: Vec::new(),
            attempts: HashMap::new(),
            active: VecDeque::new(),
            closed: Vec::new(),
            goodbyes: Goodbyes::default(),
            wake: Instant::FAR,
            due: Vec::new(),
            block_due: Vec::new(),
            handshakes: Allowance(now),
            quick_handshakes: Allowance(now),
            by_host: HashMap::new(),
            swept: now,
            config,
            #[cfg(test)]
            dice: Default::default(),
        })
    }

    /// Let bulk data use datagrams of up to [`Config::max_datagram`] bytes. Call this only
    /// if the socket forbids IP fragmentation, or the search for a size that fits would
    /// find one that does not.
    pub fn allow_large_datagrams(&mut self) {
        self.large = true;
        for e in self.entries.iter_mut().flatten() {
            if let Kind::Open(s) = &mut e.kind {
                s.conn.allow_large();
            }
        }
    }
    /// The key that peers have to know.
    pub fn public_key(&self) -> PublicKey {
        self.config.identity.public()
    }
    /// How many sessions there are, with unfinished handshakes.
    pub fn sessions(&self) -> usize {
        self.entries.len() - self.free.len()
    }
    /// Counters of a session. `None` while it is being dialed and after its end.
    pub fn stats(&self, id: ConnId) -> Option<Stats> {
        match &self.entry(id)?.kind {
            Kind::Open(s) => Some(s.conn.stats()),
            Kind::Dialing(_) => None,
        }
    }
    /// How many more messages a reliable channel takes before [`SendError::Full`], if they are
    /// small. A large one counts once for each packet it needs, and
    /// [`ChannelConfig::queue_bytes`] is a limit of its own. With tiny messages this one is
    /// reached first. `None` without an open session or for another kind of channel.
    pub fn messages_left(&self, id: ConnId, channel: u8) -> Option<usize> {
        match &self.entry(id)?.kind {
            Kind::Open(s) => s.conn.packets_left(channel),
            Kind::Dialing(_) => None,
        }
    }

    fn entry(&self, id: ConnId) -> Option<&Entry> {
        self.entries
            .get(id.index())?
            .as_ref()
            .filter(|e| e.id == id)
    }
    fn entry_mut(&mut self, id: ConnId) -> Option<&mut Entry> {
        self.entries
            .get_mut(id.index())?
            .as_mut()
            .filter(|e| e.id == id)
    }
    fn random<const N: usize>(&self) -> Option<[u8; N]> {
        let mut b = [0; N];
        #[cfg(test)]
        if let Some(mut x) = self.dice.get() {
            for byte in &mut b {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                *byte = (x >> 24) as u8;
            }
            self.dice.set(Some(x));
            return Some(b);
        }
        random(&mut b).ok()?;
        Some(b)
    }
    /// Reserve a slot. The entry must be inserted immediately afterwards.
    ///
    /// An identifier comes back only after its slot was used 65536 times. A random one could
    /// do so at once, and whoever still holds that of a session that just ended would send to
    /// a stranger.
    fn allocate(&mut self) -> Option<ConnId> {
        let index = match self.free.pop() {
            Some(i) => i,
            None if self.entries.len() < self.config.max_sessions => {
                let first = u16::from_be_bytes(self.random()?);
                // An odd step visits every value.
                let step = u16::from_be_bytes(self.random()?) | 1;
                self.tags.push((first, step));
                self.entries.push(None);
                if self.due.len().is_multiple_of(TIMER_BLOCK) {
                    self.block_due.push(Instant::FAR);
                }
                self.due.push(Instant::FAR);
                (self.entries.len() - 1) as u16
            }
            None => return None,
        };
        let (tag, step) = &mut self.tags[usize::from(index)];
        *tag = tag.wrapping_add(*step);
        Some(ConnId(u32::from(*tag) << 16 | u32::from(index)))
    }
    fn release(&mut self, id: ConnId) {
        if let Some(slot) = self.entries.get_mut(id.index()) {
            *slot = None;
            self.due[id.index()] = Instant::FAR;
            self.free.push(id.index() as u16);
        }
    }
    fn remove(&mut self, id: ConnId) -> bool {
        let Some(e) = self.entry(id) else {
            return false;
        };
        let mut announce = true;
        if let Kind::Open(s) = &e.kind
            && let Some(h) = &s.half_open
        {
            // The application may never have heard of this session.
            announce = h.announced;
            let attempt = h.attempt;
            self.attempts.remove(&attempt);
        }
        self.release(id);
        announce
    }
    fn wake_at(&mut self, id: ConnId, at: Instant) {
        self.due[id.index()] = at;
        let block = &mut self.block_due[id.index() / TIMER_BLOCK];
        *block = (*block).min(at);
        self.wake = self.wake.min(at);
    }
    /// The same if `at` is news, which is rare while traffic flows.
    #[inline]
    fn wake_by(&mut self, id: ConnId, at: Instant) {
        if at < self.due[id.index()] {
            self.wake_at(id, at);
        }
    }
    /// Let `poll_transmit` visit a session, which also refreshes its timer.
    #[inline]
    fn touch(&mut self, id: ConnId) {
        if let Some(e) = self.entry_mut(id)
            && !std::mem::replace(&mut e.queued, true)
        {
            self.active.push_back(id);
        }
    }

    /// Start a handshake with the holder of `peer`. Call `poll_transmit` next.
    pub fn connect(
        &mut self,
        now: time::Instant,
        addr: SocketAddr,
        peer: PublicKey,
    ) -> Option<ConnId> {
        self.dial(now, addr, peer, None)
    }
    /// Start a handshake that wastes no round trip.
    ///
    /// With a `token` from an earlier session, see [`Endpoint::resume_token`], the
    /// server skips its address check, which saves one round trip. With `early`, a
    /// channel and a message of up to [`MAX_EARLY`] bytes, the message travels with
    /// the handshake, which saves another. The server may answer at once.
    ///
    /// The message arrives at most once, like any other. But its encryption depends
    /// on the server's long-term key alone, so whoever steals that key can read it
    /// later, and can also make up early messages from anyone to this server. Both
    /// ends must allow it with [`ChannelConfig::early`]. If the server does not, it is
    /// sent again as an ordinary message once the session is up.
    pub fn connect_early(
        &mut self,
        now: time::Instant,
        addr: SocketAddr,
        peer: PublicKey,
        token: Option<ResumeToken>,
        early: Option<(u8, &[u8])>,
    ) -> Result<ConnId, SendError> {
        if let Some((channel, data)) = early {
            let channels = &self.config.channels;
            let c = channels.iter().find(|c| c.id == channel && c.early);
            if data.len()
                > c.ok_or(SendError::UnknownChannel)?
                    .max_message
                    .min(MAX_EARLY)
            {
                return Err(SendError::TooLarge);
            }
            // If refused, this message must fit the new session's empty queue.
            if data.len() > self.config.session_queue_bytes {
                return Err(SendError::Full);
            }
        }
        let extension = Extension {
            token,
            early: early.map(|(channel, data)| (channel, Zeroizing::new(data.to_vec()))),
        };
        self.dial(now, addr, peer, Some(extension))
            .ok_or(SendError::NotConnected)
    }
    /// A token that makes the next handshake with this server faster. Only sessions
    /// dialed with [`Endpoint::connect_early`] get one.
    pub fn resume_token(&self, id: ConnId) -> Option<ResumeToken> {
        match &self.entry(id)?.kind {
            Kind::Open(s) => s.token,
            Kind::Dialing(_) => None,
        }
    }
    fn dial(
        &mut self,
        now: time::Instant,
        addr: SocketAddr,
        peer: PublicKey,
        extension: Option<Extension>,
    ) -> Option<ConnId> {
        let now = self.clock.read(now);
        let nonce = self.random()?;
        let id = self.allocate()?;
        let Some(initiator) = Initiator::new(&self.config.identity, &peer, id.0, nonce, extension)
        else {
            self.release(id);
            return None;
        };
        self.entries[id.index()] = Some(Entry {
            id,
            addr,
            queued: false,
            kind: Kind::Dialing(Box::new(Dialing {
                initiator,
                peer,
                deadline: now + HANDSHAKE_TIMEOUT,
                retry_at: now + HANDSHAKE_RETRY,
                retry: HANDSHAKE_RETRY,
                cookies: 0,
                due: true,
                sent: Once::Never,
            })),
        });
        self.touch(id);
        Some(id)
    }

    /// Let a reliable channel have this many segments on the way, 1 to 2048, in place of its
    /// [`ChannelConfig::window`]. Ask the peer first: it ends the session over more than its
    /// [`ChannelConfig::accept`]. False without such a channel or session.
    pub fn set_window(&mut self, id: ConnId, channel: u8, segments: usize) -> bool {
        let Some(Kind::Open(s)) = self.entry_mut(id).map(|e| &mut e.kind) else {
            return false;
        };
        if !s.conn.set_window(channel, segments) {
            return false;
        }
        self.touch(id);
        true
    }

    /// Send a message. For [`Sent::Datagram`] transmit `out` to [`Endpoint::address`].
    pub fn send(
        &mut self,
        now: time::Instant,
        id: ConnId,
        channel: u8,
        payload: &[u8],
        out: &mut [u8; MAX_DATAGRAM],
    ) -> Result<(Sent, SocketAddr), SendError> {
        let now = self.clock.read(now);
        self.send_at(now, id, channel, payload, false, out, |_, _| {})
    }
    /// Also calls `emit` with the datagram, if there is one, as soon as it is complete.
    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn send_at(
        &mut self,
        now: Instant,
        id: ConnId,
        channel: u8,
        payload: &[u8],
        later: bool,
        out: &mut [u8; MAX_DATAGRAM],
        emit: impl FnOnce(&[u8], SocketAddr),
    ) -> Result<(Sent, SocketAddr), SendError> {
        let e = self.entry_mut(id).ok_or(SendError::NotConnected)?;
        let addr = e.addr;
        let Kind::Open(s) = &mut e.kind else {
            return Err(SendError::NotConnected);
        };
        if !s.usable() {
            return Err(SendError::NotConnected);
        }
        let sent = s
            .conn
            .send(now, channel, payload, later, out, |data| emit(data, addr))?;
        let due = s.conn.due();
        if sent == Sent::Queued {
            self.touch(id);
        } else {
            self.wake_by(id, due);
        }
        Ok((sent, addr))
    }

    /// Where the peer is now. It changes when the peer changes networks.
    pub fn address(&self, id: ConnId) -> Option<SocketAddr> {
        self.entry(id).map(|e| e.addr)
    }

    /// End a session. The peer is told once, and again if it goes on sending, as long as
    /// this endpoint is driven.
    pub fn close(&mut self, id: ConnId, code: u16) {
        let Some(e) = self.entry_mut(id) else { return };
        match &mut e.kind {
            Kind::Open(s) => {
                s.conn.close(code);
                self.touch(id);
            }
            Kind::Dialing(_) => self.end(id, CloseReason::Local),
        }
    }
    fn end(&mut self, id: ConnId, reason: CloseReason) {
        if self.remove(id) {
            self.closed.push((id, reason));
        }
    }

    /// Accept `peer` from now on. A session that it has as a stranger continues and no
    /// longer counts as one. Every key takes memory until it is revoked.
    pub fn allow(&mut self, peer: PublicKey) {
        self.config.allowed_peers.insert(peer);
    }
    /// Whether `peer` is known. If not, its sessions are those of a stranger.
    pub fn is_allowed(&self, peer: &PublicKey) -> bool {
        self.config.allowed_peers.contains(peer)
    }
    /// Stop accepting `peer` and end its inbound and outbound sessions.
    /// If strangers are admitted it can return as one.
    pub fn revoke(&mut self, peer: &PublicKey) {
        self.config.allowed_peers.remove(peer);
        let ids: Vec<_> = self
            .entries
            .iter()
            .flatten()
            .filter(|e| e.peer() == peer)
            .map(|e| e.id)
            .collect();
        for id in ids {
            self.end(id, CloseReason::Superseded);
        }
    }

    /// Process one received datagram, decrypting it in place.
    ///
    /// Returns the length of a reply in `out` that must be sent back
    /// to `from`. Call `poll_transmit` until empty afterwards.
    pub fn receive(
        &mut self,
        now: time::Instant,
        from: SocketAddr,
        datagram: &mut [u8],
        out: &mut [u8; MAX_DATAGRAM],
        sink: impl FnMut(Event<'_>),
    ) -> Option<usize> {
        self.receive_at(self.clock.read(now), from, datagram, out, sink)
    }
    #[inline]
    pub(crate) fn receive_at(
        &mut self,
        now: Instant,
        from: SocketAddr,
        datagram: &mut [u8],
        out: &mut [u8; MAX_DATAGRAM],
        mut sink: impl FnMut(Event<'_>),
    ) -> Option<usize> {
        // No reply can reach port 0.
        if datagram.len() > MAX_DATAGRAM || from.port() == 0 {
            return None;
        }
        if !matches!(*datagram.first()?, PKT_DATA | PKT_DATA_SHORT) {
            return self.receive_handshake(now, from, datagram, out, &mut sink);
        }
        let id = ConnId(u32::from_be_bytes(datagram.get(1..5)?.try_into().ok()?));
        let Some(e) = self.entry_mut(id) else {
            let packet = self.goodbyes.answer(now, id, from)?;
            out[..packet.len()].copy_from_slice(packet);
            return Some(packet.len());
        };
        let moved = e.addr != from;
        let Kind::Open(s) = &mut e.kind else {
            return None;
        };
        let half_open = s.half_open.is_some();
        // Only an established inbound session may turn up at another address.
        if moved && (half_open || !s.inbound) {
            return None;
        }
        let before = s.conn.received();
        let plain = s.conn.open(now, datagram)?;
        let newest = s.conn.received() > before;
        let s = if half_open {
            self.confirm(now, id, &mut sink)?
        } else {
            s
        };
        let result = s.conn.process(now, plain, |channel, payload| {
            sink(Event::Message {
                conn: id,
                channel,
                payload,
            });
        });
        let ready = s.conn.wants_transmit(now);
        let (due, answered) = (s.conn.due(), s.conn.has_path_response());
        if let Err(Fatal(reason)) = result {
            // An address that has not proved itself gets nothing.
            let reply = match reason {
                CloseReason::Protocol if !moved => self.complain(now, id, from, out),
                _ => None,
            };
            self.end(id, reason);
            self.report(&mut sink);
            return reply;
        } else if moved || answered {
            self.track_path(now, id, from, newest);
            self.touch(id);
        } else if ready {
            self.touch(id);
        } else {
            self.wake_by(id, due);
        }
        self.report(&mut sink);
        None
    }
    /// Tell a peer that broke the protocol, which would send until its idle timeout.
    #[cold]
    fn complain(
        &mut self,
        now: Instant,
        id: ConnId,
        to: SocketAddr,
        out: &mut [u8; MAX_DATAGRAM],
    ) -> Option<usize> {
        let s = self.session_mut(id)?;
        s.conn.close(CloseReason::VIOLATION);
        let n = s.conn.poll_transmit(now, out)?;
        self.keep_goodbye(now, id, to, &out[..n]);
        Some(n)
    }
    /// In case it is lost. By the idle timeout the peer has given up by itself.
    fn keep_goodbye(&mut self, now: Instant, id: ConnId, to: SocketAddr, packet: &[u8]) {
        let until = now + self.config.idle_timeout.into();
        let most = self.config.max_sessions;
        self.goodbyes.insert(now, id, to, packet, until, most);
    }
    /// The client of a half-open session proved that it holds the keys.
    #[cold]
    fn confirm(
        &mut self,
        now: Instant,
        id: ConnId,
        sink: &mut impl FnMut(Event<'_>),
    ) -> Option<&mut Session> {
        let s = self.session_mut(id)?;
        let h = s.half_open.take()?;
        s.opened = now;
        if let Some(took) = h.sent.since(now) {
            s.conn.recovery.expect(took);
        }
        let peer = s.peer;
        self.attempts.remove(&h.attempt);
        if !h.announced {
            self.limit_peer(&peer);
            sink(Event::Connected { conn: id, peer });
        }
        self.session_mut(id)
    }
    fn session_mut(&mut self, id: ConnId) -> Option<&mut Session> {
        match &mut self.entry_mut(id)?.kind {
            Kind::Open(s) => Some(s),
            Kind::Dialing(_) => None,
        }
    }

    #[cold]
    fn receive_handshake(
        &mut self,
        now: Instant,
        from: SocketAddr,
        datagram: &mut [u8],
        out: &mut [u8; MAX_DATAGRAM],
        sink: &mut impl FnMut(Event<'_>),
    ) -> Option<usize> {
        let kind = *datagram.first()?;
        if kind == PKT_INIT {
            return self.on_init(now, from, datagram, out, sink);
        }
        let id = ConnId(u32::from_be_bytes(datagram.get(1..5)?.try_into().ok()?));
        let e = self.entry_mut(id).filter(|e| e.addr == from)?;
        let Kind::Dialing(d) = &mut e.kind else {
            return None;
        };
        // A dial past its time asks nothing more, though its timer may not have run yet: the
        // server may no longer know that it delivered the message.
        if kind == PKT_COOKIE
            && now < d.deadline
            && d.cookies < MAX_COOKIES
            && d.initiator.cookie(datagram)
        {
            d.cookies += 1;
            d.due = true;
            // The packet with the cookie is another one.
            if let Once::At(_) = d.sent {
                d.sent = Once::Never;
            }
            self.touch(id);
        } else if kind == PKT_RESPONSE && d.initiator.response(datagram) {
            let peer = d.peer;
            self.established(now, id, peer);
            if self.entry(id).is_some() {
                sink(Event::Connected { conn: id, peer });
            }
            self.report(sink);
        }
        None
    }

    /// Follow a peer whose authentic packets come from a new address.
    ///
    /// Anyone who can copy a packet can resend it from a forged source, so the
    /// address must first return a token sent only there. Until then traffic
    /// stays on the old address and each packet earns one small challenge.
    /// Reordered packets from an old address are not `newest` and change nothing.
    fn track_path(&mut self, now: Instant, id: ConnId, from: SocketAddr, newest: bool) {
        let Some(Entry {
            addr,
            kind: Kind::Open(s),
            ..
        }) = self.entry_mut(id)
        else {
            return;
        };
        let answer = s.conn.take_path_response();
        if *addr == from {
            return;
        }
        match &mut s.probe {
            Some(p) if p.addr == from => {
                if answer != Some(p.token) {
                    p.due = true;
                    return;
                }
                let new_network = addr.ip() != from.ip();
                *addr = from;
                s.probe = None;
                s.conn.path_changed(now, new_network);
                s.conn.count_migration();
            }
            probe if newest => {
                let mut token = PathToken::default();
                if random(&mut token).is_ok() {
                    *probe = Some(Probe {
                        addr: from,
                        token,
                        due: true,
                    });
                }
            }
            _ => {}
        }
    }

    /// Tell a dialed session that this host now sends from another address.
    /// The server follows after one round trip. Call `poll_transmit` next.
    pub fn path_changed(&mut self, now: time::Instant, id: ConnId) {
        let now = self.clock.read(now);
        if let Some(e) = self.entry_mut(id) {
            match &mut e.kind {
                Kind::Open(s) => s.conn.path_changed(now, true),
                // The cookie names the old address. Start again without it.
                Kind::Dialing(d) => {
                    d.initiator.forget_cookie();
                    d.due = true;
                }
            }
            self.touch(id);
        }
    }
    /// Since when `id` has been waiting for any sign of life after sending
    /// something that calls for a reply.
    pub fn unanswered_since(&self, id: ConnId) -> Option<time::Instant> {
        self.unanswered_at(id).map(|at| self.clock.show(at))
    }
    pub(crate) fn unanswered_at(&self, id: ConnId) -> Option<Instant> {
        match &self.entry(id)?.kind {
            Kind::Open(s) => s.conn.awaiting(),
            Kind::Dialing(_) => None,
        }
    }

    fn tuning(&self) -> Tuning {
        Tuning {
            idle: self.config.idle_timeout.into(),
            keepalive: self.config.keepalive.map(Into::into),
            max_datagram: self.config.max_datagram,
            padding: self.config.padding,
            session_queue_bytes: self.config.session_queue_bytes,
        }
    }

    /// Turn a dialing entry into a session and confirm it to the server.
    fn established(&mut self, now: Instant, id: ConnId, peer: PublicKey) {
        let seed = self.random();
        let Some(entry) = self.entries[id.index()].take() else {
            return;
        };
        let (took, keys) = match entry.kind {
            Kind::Dialing(d) => (d.sent.since(now), d.initiator.finish()),
            Kind::Open(_) => (None, None),
        };
        let (Some((keys, granted)), Some(seed)) = (keys, seed) else {
            self.release(id);
            self.closed.push((id, CloseReason::HandshakeTimeout));
            return;
        };
        let mut conn = Connection::new(
            now,
            &keys,
            &self.config.channels,
            self.tuning(),
            u64::from_be_bytes(seed),
        );
        if self.large {
            conn.allow_large();
        }
        if let Some(took) = took {
            conn.recovery.expect(took);
        }
        conn.ping();
        if let Some((channel, data)) = &granted.refused {
            conn.queue(now, *channel, data);
        }
        self.entries[id.index()] = Some(Entry {
            kind: Kind::Open(Box::new(Session {
                conn,
                peer,
                opened: now,
                half_open: None,
                inbound: false,
                probe: None,
                token: granted.token,
            })),
            ..entry
        });
        self.touch(id);
    }

    fn on_init(
        &mut self,
        now: Instant,
        from: SocketAddr,
        datagram: &[u8],
        out: &mut [u8; MAX_DATAGRAM],
        sink: &mut impl FnMut(Event<'_>),
    ) -> Option<usize> {
        if self.config.allowed_peers.is_empty() && self.config.max_strangers == 0 {
            return None;
        }
        let init = Init::parse(datagram)?;
        let secs = now.saturating_duration_since(self.started).as_micros() / 1_000_000;
        let secs = secs as u32;
        let attempt = (from, init.cid, init.nonce);
        let known = self.attempts.get(&attempt).copied();
        let ip = from.ip();
        let by_cookie = self.cookies.valid(from, &init, secs);
        // A token works once, but its handshake may have to be answered again.
        let by_token = !by_cookie
            && init.extended
            && match known {
                Some(_) => self.tokens.opens(ip, init.cookie, secs),
                None => self.tokens.valid(ip, init.cookie, secs),
            };
        let proven = by_cookie || by_token;
        // An early message always needs the proof, since a recorded one must not be delivered.
        let quick = !proven && !init.extended && (known.is_some() || self.quick(now, &init));
        if !proven && !quick {
            let reply = self.cookies.issue(from, &init, secs);
            out[..COOKIE_REPLY].copy_from_slice(&reply);
            return Some(COOKIE_REPLY);
        }
        // From here on the source address is known to receive our replies, or may get one
        // short reply to each large request.
        if let Some(id) = known {
            if let Kind::Open(s) = &mut self.entry_mut(id)?.kind
                && let Some(h) = &mut s.half_open
            {
                h.quick &= !proven;
                h.sent.again(now);
                return Some(h.response.copy_to(out));
            }
            return None;
        }
        // Every address can get a cookie of its own for a recorded INIT.
        let same = self.attempts.keys();
        let same = same.filter(|a| (a.1, a.2) == (init.cid, init.nonce));
        if self.attempts.len() >= self.config.max_half_open
            || same.count() >= MAX_PER_DIAL
            || !self.handshake_allowed(now, proven.then_some(ip))
        {
            return None;
        }
        let responder = init.respond(&self.config.identity)?;
        let peer = responder.peer;
        let stranger = !self.is_allowed(&peer);
        if stranger && !self.room_for_stranger(from.ip()) {
            return None;
        }
        // One dial may produce several valid INITs, with different cookies or from different
        // addresses. Its message is delivered with the first and only confirmed to the others,
        // also if the client has become a stranger meanwhile. Else it would send it again.
        // A message that was refused stays so, as the client does send that one again.
        let early = responder
            .early()
            .filter(|(channel, data)| {
                if stranger {
                    return false;
                }
                let channels = &self.config.channels;
                let c = channels.iter().find(|c| c.id == *channel && c.early);
                c.is_some_and(|c| data.len() <= c.max_message)
            })
            .map(|(channel, data)| (channel, Zeroizing::new(data.to_vec())));
        let dial = (peer, init.cid, init.nonce);
        let carried = responder.early().is_some();
        let room = self.decided.room(now);
        let repeated = self.decided.contains(&(dial, true));
        let refused = self.decided.contains(&(dial, false));
        if carried && !repeated && !refused && !room {
            // What cannot be remembered must not be answered.
            return None;
        }
        let early = early.filter(|_| !refused);
        let shown = by_token.then(|| token_id(init.cookie));
        let used = shown.or_else(|| responder.token().filter(|_| carried));
        if used.is_some() && !self.tokens.spent.room(now) {
            // Rather than forget a used token, let all of them lapse.
            self.tokens = TokenJar::new(&self.random()?);
        }
        let extra = match init.extended {
            true => Some((
                early.is_some() || repeated,
                self.tokens.issue(ip, secs, self.random()?)?,
            )),
            false => None,
        };
        let seed = u64::from_be_bytes(self.random()?);
        let id = self.allocate()?;
        let Some((response, keys)) = responder.accept(id.0, extra) else {
            self.release(id);
            return None;
        };
        if let Some(token) = used {
            self.tokens.spent.insert(now, token);
        }
        let taken = early.filter(|_| !repeated);
        if carried && !repeated {
            self.decided.insert(now, (dial, taken.is_some()));
        }
        let mut conn = Connection::new(now, &keys, &self.config.channels, self.tuning(), seed);
        if self.large {
            conn.allow_large();
        }
        let reply = response.copy_to(out);
        self.entries[id.index()] = Some(Entry {
            id,
            addr: from,
            queued: false,
            kind: Kind::Open(Box::new(Session {
                conn,
                peer,
                opened: now,
                half_open: Some(HalfOpen {
                    attempt,
                    response,
                    quick,
                    announced: taken.is_some(),
                    sent: Once::At(now),
                }),
                inbound: true,
                probe: None,
                token: None,
            })),
        });
        self.attempts.insert(attempt, id);
        // With an early message the session is live at once, and its own timers may be sooner.
        let at = self.entry_mut(id)?.refresh();
        self.wake_at(id, at);
        if let Some((channel, payload)) = taken {
            self.limit_peer(&peer);
            sink(Event::Connected { conn: id, peer });
            sink(Event::Message {
                conn: id,
                channel,
                payload: &payload,
            });
            self.report(sink);
        }
        Some(reply)
    }

    /// Strangers share a limited pool, and never hold more than half of the unfinished
    /// handshakes, so that a crowd of them does not keep known clients out.
    fn room_for_stranger(&self, ip: IpAddr) -> bool {
        let (mut all, mut unfinished, mut near) = (0, 0, 0);
        for e in self.entries.iter().flatten() {
            let Kind::Open(s) = &e.kind else { continue };
            if s.inbound && !self.is_allowed(&s.peer) {
                all += 1;
                unfinished += usize::from(s.half_open.is_some());
                // Anybody can forge a request from here, which must not keep others out.
                let proved = s.half_open.as_ref().is_none_or(|h| !h.quick);
                near += usize::from(proved && host(e.addr.ip()) == host(ip));
            }
        }
        all < self.config.max_strangers
            && unfinished < self.config.max_half_open.div_ceil(2)
            && near < self.config.max_strangers_per_host
    }

    /// Whether to answer a client that has not proved its address. Such requests may be
    /// forged, so they get only a part of everything they use up.
    fn quick(&mut self, now: Instant, init: &Init<'_>) -> bool {
        let (sessions, half_open) = (self.config.max_sessions, self.config.max_half_open);
        let config = &self.config;
        if !self
            .quick_handshakes
            .left(now, config.quick_handshakes_per_second)
            || !self.handshakes.left(now, config.handshakes_per_second)
            || self.attempts.len() >= half_open
            || self.sessions() >= sessions - sessions / 4
        {
            return false;
        }
        // Looking has a price, so it is limited as well.
        self.quick_handshakes
            .take(now, config.quick_handshakes_per_second);
        let waiting = self.attempts.values().filter(|id| {
            matches!(self.entry(**id).map(|e| &e.kind), Some(Kind::Open(s))
                if s.half_open.as_ref().is_some_and(|h| h.quick))
        });
        // One recorded request must not open several sessions.
        let repeated = (self.attempts.keys()).any(|a| (a.1, a.2) == (init.cid, init.nonce));
        !repeated && waiting.count() < half_open.min(sessions) / 4
    }
    /// Those that have all of their allowance again.
    fn forget_hosts(&mut self, now: Instant) {
        if now.saturating_duration_since(self.swept) >= Duration::from_secs(1) {
            self.swept = now;
            self.by_host.retain(|_, a| a.0 > now);
        }
    }
    /// `proven` is the address of the client if it receives there. A forged request must not
    /// count against the address it names.
    fn handshake_allowed(&mut self, now: Instant, proven: Option<IpAddr>) -> bool {
        let most = self.config.handshakes_per_second;
        if !self.handshakes.left(now, most) {
            return false;
        }
        if let Some(ip) = proven {
            self.forget_hosts(now);
            let its = self.by_host.entry(host(ip)).or_insert(Allowance(now));
            if !its.take(now, most.div_ceil(4)) {
                return false;
            }
        }
        self.handshakes.take(now, most)
    }

    /// A newly confirmed session replaces the oldest ones above the per-peer cap.
    fn limit_peer(&mut self, peer: &PublicKey) {
        let mut open: Vec<_> = self
            .entries
            .iter()
            .flatten()
            .filter_map(|e| match &e.kind {
                Kind::Open(s) if s.peer == *peer && s.usable() => Some((s.opened, e.id)),
                _ => None,
            })
            .collect();
        open.sort_by_key(|(at, _)| *at);
        let excess = open
            .len()
            .saturating_sub(self.config.max_sessions_per_peer.max(1));
        for (_, id) in &open[..excess] {
            self.end(*id, CloseReason::Superseded);
        }
    }

    fn report(&mut self, sink: &mut impl FnMut(Event<'_>)) {
        for (conn, reason) in self.closed.drain(..) {
            sink(Event::Closed { conn, reason });
        }
    }

    /// Next datagram due, with its length in `out`. Call until `None`.
    #[inline]
    pub fn poll_transmit(
        &mut self,
        now: time::Instant,
        out: &mut [u8; MAX_DATAGRAM],
    ) -> Option<(usize, SocketAddr)> {
        if self.active.is_empty() {
            return None;
        }
        self.poll_transmit_at(self.clock.read(now), out)
    }
    #[inline]
    pub(crate) fn poll_transmit_at(
        &mut self,
        now: Instant,
        out: &mut [u8; MAX_DATAGRAM],
    ) -> Option<(usize, SocketAddr)> {
        if self.active.is_empty() {
            return None;
        }
        self.next_transmit(now, out)
    }
    fn next_transmit(
        &mut self,
        now: Instant,
        out: &mut [u8; MAX_DATAGRAM],
    ) -> Option<(usize, SocketAddr)> {
        while let Some(id) = self.active.pop_front() {
            let Some(e) = self.entry_mut(id) else {
                continue;
            };
            e.queued = false;
            let addr = e.addr;
            let sent = match &mut e.kind {
                Kind::Dialing(d) if d.due => {
                    d.due = false;
                    d.sent.again(now);
                    out[..BASE_DATAGRAM].copy_from_slice(&d.initiator.packet[..]);
                    Some(BASE_DATAGRAM)
                }
                Kind::Open(s) if s.usable() => {
                    if let Some(p) = s.probe.as_mut().filter(|p| p.due) {
                        p.due = false;
                        let (token, to) = (p.token, p.addr);
                        let sent = s.conn.path_frame(now, F_PATH_CHALLENGE, &token, out);
                        self.touch(id);
                        if let Some(n) = sent {
                            return Some((n, to));
                        }
                        continue;
                    }
                    let closing = s.conn.closing();
                    let n = s.conn.poll_transmit(now, out);
                    if closing {
                        self.end(id, CloseReason::Local);
                        if let Some(n) = n {
                            self.keep_goodbye(now, id, addr, &out[..n]);
                        }
                    }
                    n
                }
                _ => None,
            };
            if let Some(n) = sent {
                self.touch(id);
                return Some((n, addr));
            }
            if let Some(e) = self.entry_mut(id) {
                let at = e.refresh();
                self.wake_at(id, at);
            }
        }
        None
    }

    /// Call [`Endpoint::on_timeout`] at or after this time.
    /// Valid once `poll_transmit` has returned `None`.
    pub fn next_timeout(&self) -> Option<time::Instant> {
        let at = self.next_timeout_at();
        (at < Instant::FAR).then(|| self.clock.show(at))
    }
    pub(crate) fn next_timeout_at(&self) -> Instant {
        if self.closed.is_empty() {
            self.wake
        } else {
            // A session that ended outside a callback is reported at once.
            self.started
        }
    }
    /// Neither a timer nor anything to transmit needs a visit yet.
    #[inline]
    pub(crate) fn at_rest(&self, now: Instant) -> bool {
        self.active.is_empty() && self.next_timeout_at() > now
    }
    /// Something may be left to transmit.
    #[cfg(feature = "tokio")]
    pub(crate) fn has_due(&self) -> bool {
        !self.active.is_empty()
    }
    pub(crate) fn clock(&self) -> Clock {
        self.clock
    }

    /// Run expired timers. Call `poll_transmit` until empty afterwards.
    pub fn on_timeout(&mut self, now: time::Instant, sink: impl FnMut(Event<'_>)) {
        self.on_timeout_at(self.clock.read(now), sink);
    }
    pub(crate) fn on_timeout_at(&mut self, now: Instant, mut sink: impl FnMut(Event<'_>)) {
        if self.wake <= now {
            self.wake = Instant::FAR;
            for block in 0..self.block_due.len() {
                if self.block_due[block] <= now {
                    self.expire_block(block, now);
                }
                self.wake = self.wake.min(self.block_due[block]);
            }
        }
        self.report(&mut sink);
    }

    fn expire_block(&mut self, block: usize, now: Instant) {
        let start = block * TIMER_BLOCK;
        let mut next = Instant::FAR;
        for i in start..(start + TIMER_BLOCK).min(self.due.len()) {
            if self.due[i] <= now {
                let Some(e) = &mut self.entries[i] else {
                    continue;
                };
                let at = e.refresh();
                if at <= now {
                    let id = e.id;
                    match e.on_timeout(now) {
                        // poll_transmit refreshes the timer after servicing it.
                        Ok(()) => self.touch(id),
                        Err(Fatal(reason)) => self.end(id, reason),
                    }
                    continue;
                }
                self.due[i] = at;
            }
            next = next.min(self.due[i]);
        }
        self.block_due[block] = next;
    }
}

/// What one customer of a provider usually has: an IPv4 address or an IPv6 /64 network.
fn host(ip: IpAddr) -> u64 {
    match ip.to_canonical() {
        IpAddr::V4(v4) => u32::from(v4).into(),
        IpAddr::V6(v6) => (u128::from(v6) >> 64) as u64,
    }
}

impl Entry {
    fn peer(&self) -> &PublicKey {
        match &self.kind {
            Kind::Dialing(d) => &d.peer,
            Kind::Open(s) => &s.peer,
        }
    }
    /// The exact time of the next timer.
    fn refresh(&mut self) -> Instant {
        match &mut self.kind {
            Kind::Dialing(d) => d.deadline.min(d.retry_at),
            Kind::Open(s) if !s.usable() => s.opened + HANDSHAKE_TIMEOUT,
            Kind::Open(s) => {
                let at = s.conn.refresh_due();
                match s.half_open {
                    Some(_) => at.min(s.opened + HANDSHAKE_TIMEOUT),
                    None => at,
                }
            }
        }
    }
    fn on_timeout(&mut self, now: Instant) -> Result<(), Fatal> {
        const LATE: Fatal = Fatal(CloseReason::HandshakeTimeout);
        match &mut self.kind {
            Kind::Dialing(d) if d.deadline <= now => Err(LATE),
            Kind::Dialing(d) => {
                d.due = true;
                d.retry = (d.retry * 2).min(HANDSHAKE_SLOWEST);
                d.retry_at = now + d.retry;
                Ok(())
            }
            Kind::Open(s) if s.half_open.is_some() && s.opened + HANDSHAKE_TIMEOUT <= now => {
                Err(LATE)
            }
            // Giving up on a dialer that never confirmed is a handshake that took too long.
            Kind::Open(s) => {
                (s.conn.on_timeout(now)).map_err(|e| if s.half_open.is_some() { LATE } else { e })
            }
        }
    }
}

#[cfg(test)]
mod churn;
#[cfg(test)]
mod fuzz;

#[cfg(test)]
mod tests {
    use super::*;

    /// All of it used to come back once a second, so whoever just missed it waited that long.
    #[test]
    fn handshakes_come_back_bit_by_bit() {
        let start = time::Instant::now();
        let identity = Identity::generate().unwrap();
        let mut e = Endpoint::new(start, Config::new(identity, vec![])).unwrap();
        let ip = |last| Some(IpAddr::from([192, 0, 2, last]));
        let begin = e.clock.read(start);
        let mut taken = |ms, last| {
            let now = begin + Duration::from_millis(ms);
            (0..1000)
                .filter(|_| e.handshake_allowed(now, ip(last)))
                .count()
        };
        // A quarter of the 200 for one address, and what is left for the others.
        assert_eq!(
            [1, 2, 3, 4, 5].map(|last| taken(0, last)),
            [50, 50, 50, 50, 0]
        );
        assert_eq!(taken(4, 5), 0);
        assert_eq!(taken(100, 5), 20);
        assert_eq!(taken(200, 1), 10);
        assert_eq!(taken(5000, 1), 50);
        assert_eq!(e.by_host.len(), 1, "quiet hosts are forgotten");

        let now = begin + Duration::from_secs(9);
        assert!(!Allowance(begin).take(now, 0));
        let mut endless = Allowance(begin);
        assert!((0..100_000).all(|_| endless.take(now, u32::MAX)));
    }

    /// How long client and server wait before they send their first message again if it is lost,
    /// on a path of 10 ms. With `again` the handshake needed a second try.
    fn first_repairs(again: bool) -> [time::Duration; 2] {
        let ms = time::Duration::from_millis;
        let channels = || vec![crate::ChannelConfig::reliable(1)];
        let (c, s) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let (client, key) = (c.public(), s.public());
        let mut now = time::Instant::now();
        let mut server = Endpoint::new(now, Config::new(s, channels()).allow(client)).unwrap();
        let mut client = Endpoint::new(now, Config::new(c, channels())).unwrap();
        let mut out = [0; MAX_DATAGRAM];
        let id = client.connect(now, addr(1), key).unwrap();
        let (mut n, _) = client.poll_transmit(now, &mut out).unwrap();
        if again {
            assert!(client.poll_transmit(now, &mut [0; MAX_DATAGRAM]).is_none());
            now = client.next_timeout().unwrap();
            client.on_timeout(now, |_| panic!());
            (n, _) = client.poll_transmit(now, &mut out).unwrap();
        }
        now += ms(5);
        let mut init = out;
        let n = server.receive(now, addr(2), &mut init[..n], &mut out, |_| {});
        now += ms(5);
        let mut response = out;
        client.receive(now, addr(1), &mut response[..n.unwrap()], &mut out, |_| {});
        // This tells the server that the client has the keys.
        let (n, _) = client.poll_transmit(now, &mut out).unwrap();
        let (mut confirm, mut met) = (out, None);
        let arrival = now + ms(5);
        server.receive(arrival, addr(2), &mut confirm[..n], &mut out, |e| {
            if let Event::Connected { conn, .. } = e {
                met = Some(conn);
            }
        });
        let ends = [(&mut client, id, now), (&mut server, met.unwrap(), arrival)];
        ends.map(|(end, id, now)| {
            // All that leaves now is lost.
            end.send(now, id, 1, b"first", &mut out).unwrap();
            while end.poll_transmit(now, &mut out).is_some() {}
            let mut at = now;
            loop {
                at = end.next_timeout().unwrap().max(at);
                end.on_timeout(at, |_| panic!());
                if end.poll_transmit(at, &mut out).is_some() {
                    return at - now;
                }
            }
        })
    }

    #[test]
    fn a_loss_right_after_the_handshake_does_not_wait_as_on_a_long_path() {
        let quick = first_repairs(false);
        assert!(quick.iter().all(|t| t.as_millis() < 90), "{quick:?}");
        // Nobody knows which of two tries was answered, so the client expects a long path.
        let careful = first_repairs(true)[0];
        assert!(careful.as_millis() >= 300, "{careful:?}");
    }

    #[test]
    fn sparse_retries_cross_blocks_and_survive_slot_reuse() {
        let start = time::Instant::now();
        let config = Config::new(Identity::generate().unwrap(), vec![]);
        let mut endpoint = Endpoint::new(start, config).unwrap();
        let key = Identity::generate().unwrap().public();
        let offset = |i| time::Duration::from_micros(i as u64);
        let mut out = [0; MAX_DATAGRAM];
        let mut ids = vec![];
        for i in 0..=2 * TIMER_BLOCK {
            let now = start + offset(i);
            ids.push(endpoint.connect(now, addr(i as u16 + 1), key).unwrap());
            assert!(endpoint.poll_transmit(now, &mut out).is_some());
            assert!(endpoint.poll_transmit(now, &mut out).is_none());
        }
        // Keep only the slots straddling a boundary and the partial last block.
        let keep = [TIMER_BLOCK - 1, TIMER_BLOCK, 2 * TIMER_BLOCK];
        for (i, id) in ids.iter().enumerate().rev() {
            if !keep.contains(&i) {
                endpoint.close(*id, 0);
            }
        }
        let last = ids.len();
        let now = start + offset(last);
        let replacement = endpoint.connect(now, addr(last as u16 + 1), key).unwrap();
        assert_eq!(replacement.index(), 0);
        assert!(endpoint.poll_transmit(now, &mut out).is_some());
        assert!(endpoint.poll_transmit(now, &mut out).is_none());
        endpoint.on_timeout(now, |_| {});

        // The cancelled retry may wake us once, but cannot fire on its replacement.
        let retry = start + time::Duration::from(HANDSHAKE_RETRY);
        endpoint.on_timeout(retry, |_| panic!());
        assert!(endpoint.poll_transmit(retry, &mut out).is_none());
        for i in keep.into_iter().chain([last]) {
            let at = retry + offset(i);
            assert_eq!(endpoint.next_timeout(), Some(at));
            endpoint.on_timeout(at, |_| panic!());
            let port = i as u16 + 1;
            assert_eq!(endpoint.poll_transmit(at, &mut out).unwrap().1, addr(port));
            assert!(endpoint.poll_transmit(at, &mut out).is_none());
        }
    }

    #[test]
    fn a_dial_gets_through_where_much_is_lost() {
        let start = time::Instant::now();
        let mut dice = crate::sim::net::Rng(77);
        let delay = time::Duration::from_millis(40);
        let (client, server) = (addr(1), addr(2));
        let mut failed = 0;
        for _ in 0..2000 {
            let (c, s) = (Identity::generate().unwrap(), Identity::generate().unwrap());
            let to = s.public();
            let config = Config::new(s, vec![]).allow(c.public());
            let config = [Config::new(c, vec![]), config];
            let mut ends = config.map(|c| Endpoint::new(start, c).unwrap());
            ends[0].connect(start, server, to).unwrap();
            let mut wire = std::collections::VecDeque::<(time::Instant, usize, Vec<u8>)>::new();
            let (mut now, mut met) = (start, [false; 2]);
            while met != [true; 2] && now < start + time::Duration::from_secs(6) {
                let mut out = [0; MAX_DATAGRAM];
                let mut leaving = vec![];
                while wire.front().is_some_and(|(at, ..)| *at <= now) {
                    let (_, to, mut data) = wire.pop_front().unwrap();
                    let from = [server, client][to];
                    let hear = |e: Event<'_>| met[to] |= matches!(e, Event::Connected { .. });
                    if let Some(n) = ends[to].receive(now, from, &mut data, &mut out, hear) {
                        leaving.push((1 - to, out[..n].to_vec()));
                    }
                }
                for (i, end) in ends.iter_mut().enumerate() {
                    end.on_timeout(now, |_| {});
                    while let Some((n, _)) = end.poll_transmit(now, &mut out) {
                        leaving.push((1 - i, out[..n].to_vec()));
                    }
                }
                for (to, data) in leaving {
                    if !dice.chance(30.0) {
                        wire.push_back((now + delay, to, data));
                    }
                }
                now += time::Duration::from_millis(5);
            }
            failed += u32::from(met != [true; 2]);
        }
        println!("30 % loss: {failed} of 2000 dials failed");
        assert!(failed <= 10, "{failed} of 2000 dials failed");
    }

    fn addr(port: u16) -> SocketAddr {
        ([127, 0, 0, 1], port).into()
    }

    #[test]
    fn an_identifier_does_not_come_back_soon() {
        let config = Config::new(Identity::generate().unwrap(), vec![]);
        let mut end = Endpoint::new(time::Instant::now(), config).unwrap();
        let other = end.allocate().unwrap();
        let mut seen = std::collections::HashSet::new();
        for _ in 0..=u16::MAX {
            let id = end.allocate().unwrap();
            assert_ne!(id.index(), other.index());
            assert!(seen.insert(id), "{id:?} came back after {}", seen.len());
            end.release(id);
        }
    }

    /// More tokens are used than the server can remember. None of them may work again.
    #[test]
    fn a_full_list_of_used_tokens_voids_them_all() {
        let start = time::Instant::now();
        let (c, s) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let channels = vec![ChannelConfig::reliable(1).early(true)];
        let config = Config::new(s.clone(), channels.clone()).allow(c.public());
        let mut server = Endpoint::new(start, config).unwrap();
        let mut client = Endpoint::new(start, Config::new(c, channels)).unwrap();
        let from: SocketAddr = "192.0.2.1:9".parse().unwrap();
        let issue = |server: &Endpoint, n| server.tokens.issue(from.ip(), 0, [n; 12]).unwrap();
        let (used, unused) = (issue(&server, 1), issue(&server, 2));
        let mut early = |server: &mut Endpoint, token| {
            let mut out = [0; MAX_DATAGRAM];
            client
                .connect_early(start, from, s.public(), Some(token), Some((1, b"x")))
                .unwrap();
            let (n, _) = client.poll_transmit(start, &mut out).unwrap();
            let mut init = out[..n].to_vec();
            let mut messages = 0;
            server.receive(start, from, &mut init, &mut out, |e| {
                messages += u32::from(matches!(e, Event::Message { .. }));
            });
            messages
        };
        assert_eq!(early(&mut server, used), 1);
        let now = server.clock.read(start);
        let mut n = 0u32;
        while server.tokens.spent.room(now) {
            n += 1;
            let mut id = [9; 12];
            id[..4].copy_from_slice(&n.to_be_bytes());
            server.tokens.spent.insert(now, id);
        }
        // Still remembered, and still good for one that has not been used.
        assert_eq!(early(&mut server, used), 0);
        assert_eq!(early(&mut server, unused), 1);
        // That made room by forgetting, so the old tokens must be void.
        assert!(server.tokens.spent.room(now));
        assert_eq!(early(&mut server, used), 0);
        assert_eq!(early(&mut server, unused), 0);
        let fresh = issue(&server, 3);
        assert_eq!(early(&mut server, fresh), 1);
    }
}
