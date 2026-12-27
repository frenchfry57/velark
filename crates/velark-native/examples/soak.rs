//! A server under mixed load for as long as you like, over real UDP on loopback. It fails if
//! anything is lost that must not be, comes twice, changed or out of order, if a session
//! stays behind, or if the memory grows.
//!
//! `soak [minutes] [clients] [minutes of a round] [seed]`, by default 1, 24, 1 and 1.
//!
//! Every session carries state, voice, events, parts without order, video and files, both
//! ways at once. Clients come, move to other addresses, and leave in one of three ways: with
//! a goodbye, without a word, or because the server ends the session. One in eight stays for
//! a whole round. Two thirds use the Tokio driver, the others the blocking one in a loop with
//! a rhythm of its own. A stranger sends garbage and dials with a key that is not allowed.
//! After each round all are gone, and what the server still holds then must not grow.
//!
//! Loopback loses nothing by itself. For loss and delay put `netem` on the interface.
use std::{
    collections::HashMap,
    io::ErrorKind,
    net::{SocketAddr, UdpSocket},
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{
            AtomicBool, AtomicIsize, AtomicU8, AtomicU64, AtomicUsize,
            Ordering::{Relaxed, SeqCst},
        },
    },
    thread,
    time::{Duration, Instant},
};
use velark_native::{
    ChannelConfig, CloseReason, Config, ConnId, Event, Identity, PublicKey, ResumeToken,
    net::{AsyncSocket, Socket},
};
use velark_sys::heap::{Counting, heap};

#[global_allocator]
static HEAP: Counting = Counting;

type Error = Box<dyn std::error::Error + Send + Sync>;

const MS: u64 = 1000;
const SECOND: u64 = 1000 * MS;
/// Short, so that those who vanish are gone soon.
const IDLE: u64 = 5 * SECOND;
/// Time for whatever was sent to arrive before a session ends in an orderly way.
const DRAIN: u64 = 20 * SECOND;
const KICKED: u16 = 7;
const LEFT: u16 = 3;

// ---- the traffic ----

#[derive(Clone, Copy, PartialEq)]
enum Promise {
    /// Never older than what came before.
    Newest,
    /// At most once.
    Once,
    /// Exactly once, in any order.
    All,
    /// Exactly once and in order.
    InOrder,
}
struct Class {
    name: &'static str,
    promise: Promise,
    /// Microseconds from one message, or one burst of them, to the next.
    every: u64,
    burst: u32,
    size: (u64, u64),
    /// What takes longer is of no use any more. For a file it says little.
    late: u64,
}
/// Channel `i + 1` carries class `i`.
#[rustfmt::skip]
const CLASSES: [Class; 6] = [
    Class { name: "state", promise: Promise::Newest, every: 33 * MS, burst: 1, size: (40, 200), late: 100 * MS },
    Class { name: "voice", promise: Promise::Once, every: 20 * MS, burst: 1, size: (60, 160), late: 100 * MS },
    Class { name: "events", promise: Promise::InOrder, every: 200 * MS, burst: 1, size: (40, 600), late: 250 * MS },
    Class { name: "parts", promise: Promise::All, every: 250 * MS, burst: 2, size: (40, 5000), late: 250 * MS },
    Class { name: "video", promise: Promise::Once, every: 33 * MS, burst: 1, size: (2000, 14_000), late: 200 * MS },
    Class { name: "files", promise: Promise::InOrder, every: 10 * SECOND, burst: 48, size: (16_000, 16_001), late: 2 * SECOND },
];
const KINDS: usize = CLASSES.len();
const EVENTS: usize = 2;
const FILES: usize = 5;
/// Every so many video frames is a key frame, which is larger.
const KEY_FRAME: u64 = 60;
/// Session, number, time of sending and length.
const HEAD: usize = 32;

fn channels() -> Vec<ChannelConfig> {
    let age = |class: usize| Duration::from_micros(CLASSES[class].late);
    vec![
        ChannelConfig::latest(1).priority(0),
        ChannelConfig::unordered(2).priority(10).max_age(age(1)),
        ChannelConfig::reliable(3).priority(20).early(true),
        ChannelConfig::reliable(4).priority(30).ordered(false),
        ChannelConfig::unordered(5).priority(100).max_age(age(4)),
        ChannelConfig::reliable(6).priority(200),
    ]
}

struct Rng(u64);
impl Rng {
    fn new(seed: u64) -> Self {
        let mut rng = Self(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        rng.next();
        rng
    }
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn between(&mut self, from: u64, to: u64) -> u64 {
        from + (self.next() >> 8) % (to - from).max(1)
    }
}

/// Fill `out` with a message whose every byte the receiver can check.
fn write(out: &mut Vec<u8>, session: u64, way: usize, class: usize, number: u64, at: u64) {
    let mut rng = Rng::new(session ^ number << 8 ^ (class as u64) << 4 ^ way as u64);
    let (from, to) = CLASSES[class].size;
    let mut len = rng.between(from, to) as usize;
    if CLASSES[class].name == "video" && number.is_multiple_of(KEY_FRAME) {
        len += 40_000;
    }
    out.clear();
    for n in [session, number, at, len as u64] {
        out.extend(n.to_be_bytes());
    }
    while out.len() < len {
        out.extend(rng.next().to_be_bytes());
    }
    out.truncate(len.max(HEAD));
}
fn field(message: &[u8], i: usize) -> Option<u64> {
    let bytes = message.get(8 * i..8 * i + 8)?;
    Some(u64::from_be_bytes(bytes.try_into().ok()?))
}

// ---- what all threads share ----

/// Counts of delays in steps of about 3 %, without a limit on how many.
struct Delays(Vec<AtomicU64>);
impl Delays {
    fn new() -> Self {
        Self((0..1280).map(|_| AtomicU64::new(0)).collect())
    }
    fn add(&self, micros: u64) {
        let shift = (63 - micros.max(1).leading_zeros()).saturating_sub(5);
        let i = shift as usize * 32 + (micros >> shift) as usize;
        self.0[i.min(self.0.len() - 1)].fetch_add(1, Relaxed);
    }
    fn counts(&self) -> Vec<u64> {
        self.0.iter().map(|n| n.load(Relaxed)).collect()
    }
}
/// The delay in milliseconds that this share of the messages stayed below.
fn below(counts: &[u64], share: f64) -> f64 {
    let all: u64 = counts.iter().sum();
    let mut left = (all as f64 * share).ceil() as u64;
    for (i, n) in counts.iter().enumerate() {
        if *n >= left && all > 0 {
            let shift = (i / 32).saturating_sub(1);
            return (((i - shift * 32 + 1) << shift) - 1) as f64 / 1000.0;
        }
        left -= n;
    }
    0.0
}

const TALKING: u8 = 0;
const LEAVES: u8 = 1;
const VANISHES: u8 = 2;
const KICK: u8 = 3;

/// One session, as its two ends see it. `[0]` is from the client to the server.
struct Ledger {
    session: u64,
    sent: [[AtomicU64; KINDS]; 2],
    got: [[AtomicU64; KINDS]; 2],
    late: [[AtomicU64; KINDS]; 2],
    /// One more than the highest number that arrived.
    top: [[AtomicU64; KINDS]; 2],
    /// The client has stopped sending, and the server as well.
    quiet: [AtomicBool; 2],
    /// How it ends, and when it was over for the client.
    end: AtomicU8,
    gone_at: AtomicU64,
}
impl Ledger {
    fn new(session: u64) -> Self {
        Self {
            session,
            sent: Default::default(),
            got: Default::default(),
            late: Default::default(),
            top: Default::default(),
            quiet: Default::default(),
            end: AtomicU8::new(TALKING),
            gone_at: AtomicU64::new(u64::MAX),
        }
    }
    /// Reliable messages that have not arrived.
    fn missing(&self) -> Vec<String> {
        let mut missing = vec![];
        for (way, name) in ["up", "down"].into_iter().enumerate() {
            for (i, class) in CLASSES.iter().enumerate() {
                let (sent, got) = (self.sent[way][i].load(SeqCst), self.got[way][i].load(SeqCst));
                if matches!(class.promise, Promise::All | Promise::InOrder) && got != sent {
                    missing.push(format!("{} {name}: {got} of {sent}", class.name));
                }
            }
        }
        missing
    }
    fn over(&self, how: u8, now: u64) {
        self.end.store(how, SeqCst);
        self.gone_at.store(now, SeqCst);
    }
}

#[derive(Default)]
struct Total {
    sent: AtomicU64,
    got: AtomicU64,
    late: AtomicU64,
}
#[derive(Default)]
struct Tally {
    joined: AtomicU64,
    refused: AtomicU64,
    left: AtomicU64,
    vanished: AtomicU64,
    kicked: AtomicU64,
    moved: AtomicU64,
}
struct Shared {
    start: Instant,
    delays: [Delays; KINDS],
    totals: [Total; KINDS],
    tally: Tally,
    bytes: AtomicU64,
    problems: Mutex<Vec<String>>,
    /// Only the main thread frees them, or the server's heap would look smaller than it is.
    ledgers: Mutex<HashMap<u64, Arc<Ledger>>>,
    /// Nobody may be on, as a round is over.
    rest: AtomicBool,
    stop: AtomicBool,
    clients_on: AtomicUsize,
    /// What the server says about itself.
    server_heap: AtomicIsize,
    server_sessions: AtomicUsize,
}
impl Shared {
    fn now(&self) -> u64 {
        self.start.elapsed().as_micros() as u64
    }
    fn problem(&self, what: String) {
        let mut problems = lock(&self.problems);
        println!("PROBLEM at {:.3} s: {what}", self.now() as f64 / 1e6);
        if problems.len() < 1000 {
            problems.push(what);
        }
    }
}
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

// ---- one end of a session ----

/// Which of the latest numbers have arrived.
struct Seen {
    next: u64,
    bits: Vec<u64>,
}
impl Seen {
    const SPAN: u64 = 8192;
    fn new() -> Self {
        Self {
            next: 0,
            bits: vec![0; Self::SPAN as usize / 64],
        }
    }
    /// Take a number and say what is wrong with it.
    fn take(&mut self, n: u64, promise: Promise) -> Result<(), &'static str> {
        let place = |n: u64| ((n % Self::SPAN) as usize / 64, 1 << (n % 64));
        if n + Self::SPAN < self.next {
            return Err("far too old");
        }
        if n < self.next {
            let (word, bit) = place(n);
            if self.bits[word] & bit != 0 {
                return Err("twice");
            }
            self.bits[word] |= bit;
            return match promise {
                Promise::Newest | Promise::InOrder => Err("older than the one before"),
                Promise::Once | Promise::All => Ok(()),
            };
        }
        let gap = n - self.next;
        for n in self.next.max(n.saturating_sub(Self::SPAN - 1))..n {
            let (word, bit) = place(n);
            self.bits[word] &= !bit;
        }
        let (word, bit) = place(n);
        self.bits[word] |= bit;
        self.next = n + 1;
        match promise {
            Promise::InOrder if gap > 0 => Err("after a gap"),
            _ => Ok(()),
        }
    }
}

struct Talk {
    shared: Arc<Shared>,
    ledger: Arc<Ledger>,
    /// 0 for the client, which sends up.
    way: usize,
    rng: Rng,
    due: [u64; KINDS],
    number: [u64; KINDS],
    /// Messages left of a burst.
    burst: [u32; KINDS],
    /// Since when a message waits because the queue is full.
    since: [Option<u64>; KINDS],
    seen: [Seen; KINDS],
}
impl Talk {
    fn new(shared: &Arc<Shared>, ledger: &Arc<Ledger>, way: usize) -> Self {
        let mut rng = Rng::new(ledger.session ^ way as u64);
        let now = shared.now();
        Self {
            shared: shared.clone(),
            ledger: ledger.clone(),
            way,
            due: std::array::from_fn(|i| now + rng.between(0, CLASSES[i].every)),
            rng,
            number: [0; KINDS],
            burst: std::array::from_fn(|i| CLASSES[i].burst),
            since: [None; KINDS],
            seen: std::array::from_fn(|_| Seen::new()),
        }
    }
    fn wrong(&self, what: String) {
        let from = ["server", "client"][self.way];
        let what = format!("session {:x} at the {from}: {what}", self.ledger.session);
        self.shared.problem(what);
    }
    /// The next message of a class. Count it with `sent` once it is taken.
    fn write(&self, class: usize, at: u64, out: &mut Vec<u8>) {
        let (session, number) = (self.ledger.session, self.number[class]);
        write(out, session, self.way, class, number, at);
    }
    fn sent(&mut self, class: usize) {
        self.number[class] += 1;
        self.ledger.sent[self.way][class].fetch_add(1, SeqCst);
    }
    /// Send all that is due.
    fn speak(&mut self, out: &mut Vec<u8>, mut send: impl FnMut(u8, &[u8]) -> std::io::Result<()>) {
        let now = self.shared.now();
        for (i, class) in CLASSES.iter().enumerate() {
            while self.due[i] <= now {
                // A file waits by itself for room. Others were meant to leave at once.
                let at = match i {
                    FILES => now,
                    _ => self.since[i].unwrap_or(now),
                };
                self.write(i, at, out);
                match send(i as u8 + 1, out) {
                    Ok(()) => self.sent(i),
                    Err(e) if e.kind() == ErrorKind::WouldBlock => {
                        self.since[i] = Some(at);
                        break;
                    }
                    // Its end has not been told yet.
                    Err(e) if e.kind() == ErrorKind::NotConnected => return,
                    Err(e) => return self.wrong(format!("cannot send {}: {e}", class.name)),
                }
                self.since[i] = None;
                self.burst[i] -= 1;
                if self.burst[i] == 0 {
                    self.burst[i] = class.burst;
                    // Not all at the same moment, except where a rhythm is the point.
                    let pause = match class.promise {
                        Promise::All | Promise::InOrder => self.rng.between(0, 2 * class.every),
                        _ => class.every,
                    };
                    self.due[i] = (self.due[i] + pause).max(now.saturating_sub(SECOND / 10));
                }
            }
        }
    }
    fn hear(&mut self, channel: u8, message: &[u8], expected: &mut Vec<u8>) {
        let (way, i) = (1 - self.way, usize::from(channel) - 1);
        let (Some(session), Some(number), Some(at)) =
            (field(message, 0), field(message, 1), field(message, 2))
        else {
            return self.wrong(format!("a message of {} bytes", message.len()));
        };
        let class = &CLASSES[i];
        write(expected, session, way, i, number, at);
        if session != self.ledger.session || message != &expected[..] {
            let what = format!("{} {number} of session {session:x} is changed", class.name);
            return self.wrong(what);
        }
        if let Err(e) = self.seen[i].take(number, class.promise) {
            self.wrong(format!("{} {number} came {e}", class.name));
        }
        let delay = self.shared.now().saturating_sub(at);
        self.shared.delays[i].add(delay);
        self.shared.bytes.fetch_add(message.len() as u64, Relaxed);
        self.ledger.top[way][i].fetch_max(number + 1, SeqCst);
        self.ledger.late[way][i].fetch_add(u64::from(delay > class.late), SeqCst);
        self.ledger.got[way][i].fetch_add(1, SeqCst);
    }
}

// ---- server ----

fn server_config(identity: Identity, clients: &[PublicKey]) -> Config {
    let mut config = Config::new(identity, channels());
    config.allowed_peers = clients.iter().copied().collect();
    config.idle_timeout = Duration::from_micros(IDLE);
    config.keepalive = Some(Duration::from_secs(1));
    config.max_sessions_per_peer = 2;
    config
}

/// Runs until `stop`. Everything the server holds is on the heap of this one thread.
async fn serve(shared: &Arc<Shared>, mut socket: AsyncSocket) -> Result<(), Error> {
    let mut on: HashMap<ConnId, (u64, Option<Talk>)> = HashMap::new();
    let (mut out, mut expected, mut kick) = (vec![], vec![], vec![]);
    let mut beat = tokio::time::interval(Duration::from_millis(2));
    beat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut look = 0;
    while !shared.stop.load(Relaxed) {
        let events = |e: Event<'_>| server_event(shared, &mut on, &mut expected, e);
        tokio::select! {
            result = socket.recv(events) => { result?; continue; }
            _ = beat.tick() => {}
        }
        for (&id, (_, talk)) in &mut on {
            let Some(talk) = talk else { continue };
            if talk.ledger.quiet[0].load(SeqCst) {
                talk.ledger.quiet[1].store(true, SeqCst);
            } else {
                talk.speak(&mut out, |channel, m| socket.queue(id, channel, m));
            }
            // Its `Closed` follows.
            if talk.ledger.end.load(SeqCst) == KICK {
                kick.push(id);
            }
        }
        socket.flush().await?;
        for id in kick.drain(..) {
            socket.close(id, KICKED).await?;
        }
        let now = shared.now();
        if now < look {
            continue;
        }
        look = now + SECOND / 10;
        shared.server_heap.store(heap().bytes, SeqCst);
        let sessions = socket.endpoint().sessions();
        shared.server_sessions.store(sessions, SeqCst);
        // Told once each: what is reported here is taken off the list.
        on.retain(|id, (since, talk)| {
            let gone = talk.as_ref().map(|t| t.ledger.gone_at.load(SeqCst));
            let stale = gone.unwrap_or(*since).saturating_add(IDLE + 5 * SECOND) < now;
            if stale {
                shared.problem(format!("{id:?} is still open, over since {gone:?}"));
            }
            !stale
        });
    }
    Ok(())
}
fn server_event(
    shared: &Arc<Shared>,
    on: &mut HashMap<ConnId, (u64, Option<Talk>)>,
    expected: &mut Vec<u8>,
    event: Event<'_>,
) {
    match event {
        Event::Connected { conn, .. } => {
            if on.insert(conn, (shared.now(), None)).is_some() {
                shared.problem(format!("{conn:?} connected twice"));
            }
        }
        Event::Message {
            conn,
            channel,
            payload,
        } => {
            let Some((_, talk)) = on.get_mut(&conn) else {
                return shared.problem(format!("a message of {conn:?}, which is not open"));
            };
            if talk.is_none() {
                let ledgers = lock(&shared.ledgers);
                let ledger = field(payload, 0).and_then(|session| ledgers.get(&session));
                *talk = ledger.map(|l| Talk::new(shared, l, 1));
            }
            match talk {
                Some(talk) => talk.hear(channel, payload, expected),
                None => shared.problem(format!("a message of an unknown session on {conn:?}")),
            }
        }
        Event::Closed { conn, reason } => {
            let Some((_, talk)) = on.remove(&conn) else {
                return shared.problem(format!("{conn:?} closed, but was not open: {reason:?}"));
            };
            // Without a talk it ended before it said anything.
            if let Some(talk) = talk {
                settle(shared, &talk, reason);
            }
        }
    }
}
/// Count what a session carried, now that it is over at the server.
fn settle(shared: &Shared, talk: &Talk, reason: CloseReason) {
    let ledger = &talk.ledger;
    let end = ledger.end.load(SeqCst);
    let fits = match end {
        LEAVES => matches!(reason, CloseReason::Peer(LEFT) | CloseReason::Idle),
        VANISHES => matches!(reason, CloseReason::Idle | CloseReason::Superseded),
        KICK => reason == CloseReason::Local,
        _ => false,
    };
    if !fits {
        talk.wrong(format!("ended with {reason:?}, expected way {end}"));
    }
    for way in 0..2 {
        for (i, total) in shared.totals.iter().enumerate() {
            let got = ledger.got[way][i].load(SeqCst);
            // What was on the way when a client vanished is not counted.
            let sent = match end {
                VANISHES => ledger.top[way][i].load(SeqCst),
                _ => ledger.sent[way][i].load(SeqCst),
            };
            total.sent.fetch_add(sent.max(got), Relaxed);
            total.got.fetch_add(got, Relaxed);
            total.late.fetch_add(ledger.late[way][i].load(SeqCst), Relaxed);
        }
    }
}

// ---- clients ----

/// What a client has to do next.
#[derive(PartialEq)]
enum Step {
    Stay,
    /// Go on from another address.
    Move,
    Close,
    /// Drop everything without a word.
    Vanish,
    Over,
}
/// What becomes of one session, whichever driver it uses.
struct Life {
    talk: Talk,
    until: u64,
    end: u8,
    next_move: u64,
    draining: Option<u64>,
    closed: Option<CloseReason>,
}
impl Life {
    fn new(shared: &Arc<Shared>, rng: &mut Rng, stays: bool) -> Self {
        let ledger = Arc::new(Ledger::new(rng.next()));
        lock(&shared.ledgers).insert(ledger.session, ledger.clone());
        let now = shared.now();
        let mut talk = Talk::new(shared, &ledger, 0);
        talk.due[EVENTS] = now;
        let time = match rng.between(0, 10) {
            _ if stays => u64::MAX / 2,
            0..2 => rng.between(SECOND / 100, 3 * SECOND),
            2..8 => rng.between(5 * SECOND, 40 * SECOND),
            _ => rng.between(40 * SECOND, 180 * SECOND),
        };
        Self {
            talk,
            until: now + time,
            end: [LEAVES, LEAVES, VANISHES, KICK][rng.between(0, 4) as usize],
            next_move: now + rng.between(SECOND, 40 * SECOND),
            draining: None,
            closed: None,
        }
    }
    fn event(&mut self, e: Event<'_>, expected: &mut Vec<u8>) {
        match e {
            Event::Message {
                channel, payload, ..
            } => self.talk.hear(channel, payload, expected),
            Event::Closed { reason, .. } => self.closed = Some(reason),
            Event::Connected { .. } => {}
        }
    }
    fn step(
        &mut self,
        out: &mut Vec<u8>,
        send: impl FnMut(u8, &[u8]) -> std::io::Result<()>,
    ) -> Step {
        let shared = self.talk.shared.clone();
        let (ledger, now) = (self.talk.ledger.clone(), shared.now());
        let count = |n: &AtomicU64| n.fetch_add(1, Relaxed);
        if let Some(reason) = self.closed {
            let kicked = ledger.end.load(SeqCst) == KICK;
            if !kicked || reason != CloseReason::Peer(KICKED) {
                self.talk.wrong(format!("closed with {reason:?}"));
            }
            ledger.gone_at.store(now, SeqCst);
            count(&shared.tally.kicked);
            return Step::Over;
        }
        let Some(since) = self.draining else {
            // At least one event, by which the server learns whose session it is.
            let silent = self.talk.number[EVENTS] == 0;
            if silent || now < self.until && !shared.rest.load(Relaxed) {
                self.talk.speak(out, send);
                if now >= self.next_move {
                    self.next_move = now + self.talk.rng.between(SECOND, 40 * SECOND);
                    count(&shared.tally.moved);
                    return Step::Move;
                }
                return Step::Stay;
            }
            if self.end == VANISHES {
                ledger.over(VANISHES, now);
                count(&shared.tally.vanished);
                return Step::Vanish;
            }
            ledger.quiet[0].store(true, SeqCst);
            self.draining = Some(now);
            return Step::Stay;
        };
        if ledger.end.load(SeqCst) == KICK {
            return Step::Stay;
        }
        let missing = ledger.missing();
        let calm = ledger.quiet[1].load(SeqCst) && missing.is_empty();
        if calm && now > since + SECOND / 2 {
            if self.end == KICK {
                ledger.end.store(KICK, SeqCst);
                return Step::Stay;
            }
            ledger.over(LEAVES, now);
            count(&shared.tally.left);
            return Step::Close;
        }
        if now > since + DRAIN {
            self.talk.wrong(format!("did not arrive: {missing:?}"));
            ledger.over(VANISHES, now);
            return Step::Vanish;
        }
        Step::Stay
    }
    /// The first message, for the handshake to carry.
    fn first(&mut self, out: &mut Vec<u8>) {
        self.talk.write(EVENTS, self.talk.shared.now(), out);
        self.talk.sent(EVENTS);
    }
    fn failed(&self, e: &std::io::Error) {
        let shared = &self.talk.shared;
        println!("a client could not connect: {e}");
        self.talk.ledger.over(VANISHES, shared.now());
        shared.tally.refused.fetch_add(1, Relaxed);
    }
}

struct Seat {
    shared: Arc<Shared>,
    server: SocketAddr,
    key: PublicKey,
    config: Config,
    rng: Rng,
    /// Never leaves before the round ends.
    stays: bool,
    token: Option<ResumeToken>,
}
impl Seat {
    /// An address of this host. On Linux all of 127.0.0.0/8 is, so that also the host changes.
    fn address(&mut self) -> SocketAddr {
        let host = match cfg!(target_os = "linux") {
            true => self.rng.between(1, 200) as u8,
            false => 1,
        };
        ([127, 0, 0, host], 0).into()
    }
    /// Microseconds to stay away.
    fn pause(&mut self) -> u64 {
        self.rng.between(0, 2 * SECOND)
    }
}

async fn async_client(mut seat: Seat) -> Result<(), Error> {
    let (mut out, mut expected) = (vec![], vec![]);
    let shared = seat.shared.clone();
    while !shared.stop.load(Relaxed) {
        tokio::time::sleep(Duration::from_micros(seat.pause())).await;
        if shared.rest.load(Relaxed) {
            continue;
        }
        let _on = Present::new(&shared);
        let mut life = Life::new(&shared, &mut seat.rng, seat.stays);
        let (local, config) = (seat.address(), seat.config.clone());
        let dialed = if seat.rng.between(0, 2) == 0 {
            AsyncSocket::connect(local, seat.server, seat.key, config).await
        } else {
            life.first(&mut out);
            let (token, first) = (seat.token.take(), Some((EVENTS as u8 + 1, &out[..])));
            AsyncSocket::connect_early(local, seat.server, seat.key, config, token, first).await
        };
        let (mut socket, id) = match dialed {
            Ok(up) => up,
            Err(e) => {
                life.failed(&e);
                continue;
            }
        };
        shared.tally.joined.fetch_add(1, Relaxed);
        seat.token = socket.endpoint().resume_token(id);
        let mut beat = tokio::time::interval(Duration::from_millis(4));
        beat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                result = socket.recv(|e| life.event(e, &mut expected)) => {
                    result?;
                    if life.closed.is_none() {
                        continue;
                    }
                }
                _ = beat.tick() => {}
            }
            let step = life.step(&mut out, |channel, m| socket.queue(id, channel, m));
            socket.flush().await?;
            match step {
                Step::Stay => {}
                Step::Move => socket.rebind(seat.address()).await?,
                Step::Close => {
                    socket.close(id, LEFT).await?;
                    break;
                }
                Step::Vanish | Step::Over => break,
            }
        }
    }
    Ok(())
}

/// Counts a client as long as it is on.
struct Present(Arc<Shared>);
impl Present {
    fn new(shared: &Arc<Shared>) -> Self {
        shared.clients_on.fetch_add(1, SeqCst);
        Self(shared.clone())
    }
}
impl Drop for Present {
    fn drop(&mut self) {
        self.0.clients_on.fetch_sub(1, SeqCst);
    }
}

/// Many clients in the loop of one thread, as a game would run each of them.
fn blocking_clients(mut seats: Vec<Seat>) -> Result<(), Error> {
    struct On {
        socket: Socket,
        id: ConnId,
        up: bool,
        life: Life,
        _on: Present,
    }
    let mut slots: Vec<Result<On, u64>> = seats.iter_mut().map(|s| Err(s.pause())).collect();
    let (mut out, mut expected) = (vec![], vec![]);
    while !seats.iter().all(|s| s.shared.stop.load(Relaxed)) {
        for (seat, slot) in seats.iter_mut().zip(&mut slots) {
            let shared = seat.shared.clone();
            let now = shared.now();
            if let Err(at) = slot {
                if now < *at || shared.rest.load(Relaxed) {
                    continue;
                }
                let present = Present::new(&shared);
                let life = Life::new(&shared, &mut seat.rng, seat.stays);
                let (local, config) = (seat.address(), seat.config.clone());
                let (socket, id) = Socket::dial(local, seat.server, seat.key, config)?;
                *slot = Ok(On {
                    socket,
                    id,
                    up: false,
                    life,
                    _on: present,
                });
            }
            let Ok(on) = slot else { continue };
            let On {
                socket, life, up, ..
            } = on;
            // Not without a limit, for the others wait.
            for _ in 0..200 {
                let more = socket.poll_ready(|e| {
                    *up |= matches!(e, Event::Connected { .. });
                    life.event(e, &mut expected);
                })?;
                if !more {
                    break;
                }
            }
            if !*up {
                if let Some(reason) = life.closed {
                    life.failed(&std::io::Error::other(format!("{reason:?}")));
                    *slot = Err(now + seat.pause());
                }
                continue;
            }
            let step = life.step(&mut out, |channel, m| socket.send(on.id, channel, m));
            match step {
                Step::Stay => continue,
                Step::Move => {
                    socket.rebind(seat.address())?;
                    continue;
                }
                Step::Close => socket.close(on.id, LEFT)?,
                Step::Vanish | Step::Over => {}
            }
            shared.tally.joined.fetch_add(1, Relaxed);
            *slot = Err(now + seat.pause());
        }
        thread::sleep(Duration::from_millis(1));
    }
    Ok(())
}

/// Garbage, and handshakes with a key that nobody knows.
fn stranger(shared: &Shared, server: SocketAddr, key: PublicKey) -> Result<(), Error> {
    let socket = UdpSocket::bind("127.0.0.1:0")?;
    let mut rng = Rng::new(99);
    let mut turn = 0u64;
    while !shared.stop.load(Relaxed) {
        thread::sleep(Duration::from_millis(5));
        if shared.rest.load(Relaxed) {
            continue;
        }
        let mut data = vec![0; rng.between(0, 1400) as usize];
        data.iter_mut().for_each(|b| *b = rng.next() as u8);
        if let Some(kind) = data.first_mut() {
            *kind %= 8;
        }
        let _ = socket.send_to(&data, server);
        turn += 1;
        if turn.is_multiple_of(200) {
            let config = Config::new(Identity::generate()?, channels());
            let (mut s, _) = Socket::dial("127.0.0.1:0".parse()?, server, key, config)?;
            let mut up = false;
            for _ in 0..20 {
                s.poll(Duration::from_millis(10), |e| {
                    up |= matches!(e, Event::Connected { .. })
                })?;
            }
            if up {
                shared.problem("a stranger was let in".into());
            }
        }
    }
    Ok(())
}

// ---- watching ----

/// Resident memory in bytes, open files, and seconds of CPU time. Linux only.
fn process() -> Option<(u64, usize, f64)> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find_map(|l| l.strip_prefix("VmRSS:"))?;
    let kb: u64 = line.split_whitespace().next()?.parse().ok()?;
    // One is open to read the list.
    let files = std::fs::read_dir("/proc/self/fd").ok()?.count() - 1;
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    let fields = stat.rsplit(')').next()?.split_whitespace();
    let ticks: u64 = fields.skip(11).take(2).filter_map(|t| t.parse::<u64>().ok()).sum();
    Some((kb * 1024, files, ticks as f64 / 100.0))
}

/// Drop what belongs to sessions that both sides are done with.
fn bury(shared: &Shared) {
    let old = shared.now().saturating_sub(IDLE + 10 * SECOND);
    let gone = |l: &Arc<Ledger>| Arc::strong_count(l) == 1 && l.gone_at.load(SeqCst) < old;
    lock(&shared.ledgers).retain(|_, l| !gone(l));
}
/// Whether `values`, one for each stretch of time, went up for good: the lower half of the
/// last quarter against that of the second. The first is for warming up.
fn growth(values: &[u64]) -> Option<(u64, u64)> {
    let quarter = values.len() / 4;
    let middle = |part: &[u64]| {
        let mut part = part.to_vec();
        part.sort_unstable();
        part[part.len() / 2]
    };
    (quarter >= 5).then(|| {
        let first = middle(&values[quarter..2 * quarter]);
        (first, middle(&values[values.len() - quarter..]))
    })
}

/// Stops early once `broken` says that one of the threads has ended.
fn watch(shared: &Shared, minutes: f64, round: f64, broken: impl Fn() -> bool) {
    let end = (minutes * 60.0 * 1e6) as u64;
    let round = (round * 60.0 * 1e6) as u64;
    let (mut rss, mut heaps, mut empty) = (vec![], vec![], vec![]);
    let mut before: Vec<Vec<u64>> = shared.delays.iter().map(Delays::counts).collect();
    let mut bytes = 0;
    println!(
        "minute  sessions  server kB  RSS MB  files  joined  MB/s  p99 ms: {}",
        CLASSES.map(|c| c.name).join(" ")
    );
    while shared.now() < end && !broken() {
        let (from, mut lines) = (shared.now(), 0);
        let until = (from + round).min(end);
        while shared.now() < until && !broken() {
            thread::sleep(Duration::from_secs(1));
            bury(shared);
            let Some((resident, files, _)) = process() else {
                continue;
            };
            let on = shared.server_sessions.load(SeqCst);
            let held = shared.server_heap.load(SeqCst);
            // While a round fills up it says little.
            if shared.now() > from + 10 * SECOND {
                rss.push(resident);
                heaps.push(held.max(0) as u64);
            }
            if (shared.now() - from) / (60 * SECOND) > lines {
                lines += 1;
                let now: Vec<_> = shared.delays.iter().map(Delays::counts).collect();
                let p99 = now.iter().zip(&before).map(|(now, before)| {
                    let since: Vec<_> = now.iter().zip(before).map(|(a, b)| a - b).collect();
                    format!("{:.1}", below(&since, 0.99))
                });
                let p99 = p99.collect::<Vec<_>>().join(" ");
                let moved = shared.bytes.load(Relaxed) - std::mem::replace(&mut bytes, 0);
                println!(
                    "{:>6.1} {on:>9} {:>10} {:>7.1} {files:>6} {:>7} {:>5.1}  {p99}",
                    shared.now() as f64 / 60e6,
                    held / 1000,
                    resident as f64 / 1e6,
                    shared.tally.joined.load(Relaxed),
                    moved as f64 / 60e6,
                );
                bytes = shared.bytes.load(Relaxed);
                before = now;
            }
        }
        shared.rest.store(true, SeqCst);
        let patience = shared.now() + DRAIN + IDLE + 15 * SECOND;
        let on = || {
            (
                shared.clients_on.load(SeqCst),
                shared.server_sessions.load(SeqCst),
            )
        };
        while on() != (0, 0) && shared.now() < patience {
            thread::sleep(Duration::from_millis(100));
        }
        if on() != (0, 0) {
            shared.problem(format!("clients and sessions left after a round: {:?}", on()));
        }
        // The server looks at itself ten times a second.
        thread::sleep(Duration::from_secs(2));
        let held = shared.server_heap.load(SeqCst).max(0) as u64;
        let (resident, files, _) = process().unwrap_or_default();
        println!(
            "all gone after round {}: the server holds {held} B, {:.1} MB resident, {files} files",
            empty.len() + 1,
            resident as f64 / 1e6
        );
        empty.push((held, files));
        shared.rest.store(false, SeqCst);
    }

    for (name, values, slack) in [
        ("resident memory", &rss, 8 << 20),
        ("the server's heap", &heaps, 1 << 20),
    ] {
        if let Some((first, last)) = growth(values) {
            println!("{name}: {first} B early, {last} B at the end");
            if last > first + first / 10 + slack {
                shared.problem(format!("{name} grew from {first} to {last} B"));
            }
        }
    }
    if let [(first, files), .., (last, files_last)] = empty[..] {
        // What it remembers of used tokens lasts an hour, and there is a limit to it.
        if last > first + (512 << 10) {
            shared.problem(format!("an empty server grew from {first} to {last} B"));
        }
        if files_last > files {
            shared.problem(format!("open files grew from {files} to {files_last}"));
        }
    }
}

fn report(shared: &Shared) {
    let t = &shared.tally;
    let seconds = shared.now() as f64 / 1e6;
    println!(
        "\n{} sessions: {} left, {} vanished, {} were ended by the server. {} moves, {} failed dials",
        t.joined.load(Relaxed),
        t.left.load(Relaxed),
        t.vanished.load(Relaxed),
        t.kicked.load(Relaxed),
        t.moved.load(Relaxed),
        t.refused.load(Relaxed),
    );
    if let Some((_, _, cpu)) = process() {
        println!(
            "{:.1} GB of messages in {seconds:.0} s, with {:.0} % of one core for all",
            shared.bytes.load(Relaxed) as f64 / 1e9,
            100.0 * cpu / seconds
        );
    }
    println!("\n| class | sent | in time | late | lost or replaced | p50 ms | p99 ms | p99.9 ms |");
    println!("|---|--:|--:|--:|--:|--:|--:|--:|");
    for (i, class) in CLASSES.iter().enumerate() {
        let total = &shared.totals[i];
        let [sent, got, late] = [&total.sent, &total.got, &total.late].map(|n| n.load(Relaxed));
        let delays = shared.delays[i].counts();
        println!(
            "| {} | {sent} | {:.3} % | {late} | {} | {:.2} | {:.2} | {:.2} |",
            class.name,
            100.0 * got.saturating_sub(late) as f64 / sent.max(1) as f64,
            sent - got,
            below(&delays, 0.5),
            below(&delays, 0.99),
            below(&delays, 0.999),
        );
        if got == 0 {
            shared.problem(format!("no {} arrived at all", class.name));
        }
    }
}

fn runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
}

fn main() -> Result<(), Error> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let arg = |i: usize, or: f64| args.get(i).map_or(Ok(or), |a| a.parse::<f64>());
    let (minutes, clients) = (arg(0, 1.0)?, arg(1, 24.0)? as usize);
    let (round, seed) = (arg(2, 1.0)?, arg(3, 1.0)? as u64);
    let shared = Arc::new(Shared {
        start: Instant::now(),
        delays: std::array::from_fn(|_| Delays::new()),
        totals: Default::default(),
        tally: Tally::default(),
        bytes: AtomicU64::new(0),
        problems: Mutex::default(),
        ledgers: Mutex::default(),
        rest: AtomicBool::new(false),
        stop: AtomicBool::new(false),
        clients_on: AtomicUsize::new(0),
        server_heap: AtomicIsize::new(0),
        server_sessions: AtomicUsize::new(0),
    });
    let identities = (0..clients)
        .map(|_| Identity::generate())
        .collect::<Result<Vec<_>, _>>()?;
    let keys: Vec<_> = identities.iter().map(Identity::public).collect();
    let me = Identity::generate()?;
    let key = me.public();

    let (tell, told) = std::sync::mpsc::channel();
    let server = {
        let shared = shared.clone();
        thread::spawn(move || {
            runtime()?.block_on(async {
                let config = server_config(me, &keys);
                let socket = AsyncSocket::listen("127.0.0.1:0".parse()?, config).await?;
                tell.send(socket.local_addr()?)?;
                serve(&shared, socket).await
            })
        })
    };
    let to = told.recv()?;
    let mut seats: Vec<_> = identities
        .into_iter()
        .enumerate()
        .map(|(i, identity)| {
            let mut config = Config::new(identity, channels());
            config.idle_timeout = Duration::from_micros(IDLE);
            config.keepalive = Some(Duration::from_secs(1));
            Seat {
                shared: shared.clone(),
                server: to,
                key,
                config,
                rng: Rng::new(seed << 20 | i as u64),
                stays: i.is_multiple_of(8),
                token: None,
            }
        })
        .collect();
    let blocking = seats.split_off(clients - clients / 3);
    let mut threads = vec![("server", server)];
    threads.push(("blocking clients", thread::spawn(|| blocking_clients(blocking))));
    let tasks = thread::spawn(move || {
        runtime()?.block_on(async {
            let mut tasks = tokio::task::JoinSet::new();
            tasks.extend(seats.into_iter().map(async_client));
            while let Some(done) = tasks.join_next().await {
                done??;
            }
            Ok(())
        })
    });
    threads.push(("clients", tasks));
    let noise = shared.clone();
    threads.push(("stranger", thread::spawn(move || stranger(&noise, to, key))));

    let broken = || threads.iter().any(|(_, t)| t.is_finished());
    watch(&shared, minutes, round, broken);
    shared.stop.store(true, SeqCst);
    for (name, thread) in threads {
        match thread.join() {
            Ok(Ok(())) => {}
            Ok(Err(e)) => shared.problem(format!("{name}: {e}")),
            Err(_) => shared.problem(format!("{name}: panicked")),
        }
    }
    report(&shared);
    let problems = lock(&shared.problems).len();
    if problems > 0 {
        println!("\nFAILED: {problems} problems");
        std::process::exit(1);
    }
    println!("\nPASSED");
    Ok(())
}
