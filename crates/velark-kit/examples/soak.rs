//! Rooms, state, calls, streams and pipes of a server under load for as long as you like,
//! over real UDP on loopback. It fails if anything is lost that must not be, comes twice,
//! changed or out of order, if a member, a room or a session stays behind, or if the memory
//! grows.
//!
//! `soak [minutes] [clients] [minutes of a round] [seed]`, by default 1, 24, 1 and 1.
//!
//! Clients are in rooms of 6. Each one talks (50 frames a second), sends positions, chats,
//! calls the server, and sends and fetches files through pipes. Every third one shows video.
//! The server keeps setting 20 keys in every room. Clients come and leave in one of three
//! ways: with a goodbye, without a word, or because the server ends the session. Now and then
//! one falls asleep for longer than the idle timeout, like a phone in a pocket, and has to
//! find its way back into its room. After each round all are gone, and what the server still
//! holds then must not grow.
//!
//! Loopback loses nothing by itself. For loss and delay put `netem` on the interface.
#[path = "../../velark-native/examples/soak/measure.rs"]
// The engine's soak uses more of it.
#[allow(dead_code)]
mod measure;

use measure::{
    Error, MS, Present, Promise, Rng, SECOND, Seen, Watch, arguments, field, lock, runtime, write,
};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{
            AtomicU8, AtomicU64, AtomicUsize,
            Ordering::{Relaxed, SeqCst},
        },
    },
    thread,
    time::Duration,
};
use tokio::task::{JoinHandle, JoinSet};
use velark_kit::{
    Event, Frame, FrameKind, Identity, Limits, MemberId, Node, PeerId, PipeOffer, PublicKey,
    Reason, Room, RoomError, Stream, StreamId, StreamKind,
};
use velark_sys::heap::{Counting, heap};

#[global_allocator]
static HEAP: Counting = Counting;

const ROOM_SIZE: usize = 6;
/// Short, so that those who vanish are gone soon.
const IDLE: u64 = 3 * SECOND;
/// Long enough for the server to give up on the sleeper.
const NAP: u64 = 4500 * MS;
/// Time to be back in the room after that.
const BACK: u64 = 15 * SECOND;
/// Time for calls and pipes to end before a client leaves.
const DRAIN: u64 = 20 * SECOND;
const KICKED: u8 = 7;
const KEYS: u32 = 20;
const STATE_EVERY: Duration = Duration::from_millis(50);
const FILE: usize = 300_000;
const PATIENCE: Duration = Duration::from_secs(5);

/// What a client can ask for.
const ECHO: u16 = 1;
const FETCH: u16 = 2;
const KICK: u16 = 3;

/// The kinds of traffic, and after how many microseconds each is late. State leaves the
/// server 20 times a second, and voice waits in the jitter buffer.
const ROWS: [(&str, u64); 7] = [
    ("chat", 150 * MS),
    ("calls", 250 * MS),
    ("state", 250 * MS),
    ("voice", 200 * MS),
    ("video", 200 * MS),
    ("data", 100 * MS),
    ("pipes", 5 * SECOND),
];
const CHAT: usize = 0;
const CALLS: usize = 1;
const STATE: usize = 2;
const VOICE: usize = 3;
const VIDEO: usize = 4;
const DATA: usize = 5;
const PIPES: usize = 6;

/// A message of `row`: who sent it, its number, when, and a length and bytes that follow
/// from these.
fn message(row: usize, from: u64, number: u64, at: u64) -> Vec<u8> {
    let (least, most) = match row {
        CHAT => (40, 1500),
        CALLS => (40, 3000),
        PIPES => (FILE as u64 / 2, FILE as u64),
        _ => (40, 160),
    };
    let len = Rng::new(from ^ number << 8 ^ 1 << 63).between(least, most);
    sized(row, from, number, at, len)
}
/// The same with a length of its own.
fn sized(row: usize, from: u64, number: u64, at: u64, len: u64) -> Vec<u8> {
    let seed = from ^ number << 8 ^ row as u64;
    let mut out = Vec::with_capacity(len as usize + 8);
    write(&mut out, &[from, number, at, len], seed, len as usize);
    out
}
/// A frame of a video at 30 a second that keeps to this many bits a second.
fn picture(from: u64, number: u64, at: u64, bits: u64, key: bool) -> Vec<u8> {
    let share = (bits / 8 / 30).min(8000);
    let len = Rng::new(from ^ number).between(share / 2, share);
    let len = if key { 4 * share } else { len };
    sized(VIDEO, from, number, at, len.max(40))
}
/// Who sent it, its number and when, if every byte is right.
fn check(row: usize, body: &[u8]) -> Option<(u64, u64, u64)> {
    let word = |i| field(body, i);
    let (from, number, at, len) = (word(0)?, word(1)?, word(2)?, word(3)?);
    let right = len <= 1 << 20 && sized(row, from, number, at, len) == body;
    right.then_some((from, number, at))
}

// ---- what both ends of a session know ----

const ON: u8 = 0;
const LEAVES: u8 = 1;
const VANISHES: u8 = 2;
const SLEEPS: u8 = 3;
const IS_KICKED: u8 = 4;

struct Ledger {
    session: u64,
    /// What the client is up to.
    plan: AtomicU8,
    /// Counts up whenever the session is cut, so that who waited meanwhile may fail.
    cuts: AtomicU64,
}
impl Ledger {
    fn cut(&self, plan: u8) {
        self.cuts.fetch_add(1, SeqCst);
        self.plan.store(plan, SeqCst);
    }
    fn calm(&self) -> Option<u64> {
        (self.plan.load(SeqCst) == ON).then(|| self.cuts.load(SeqCst))
    }
    /// Whether nothing has happened since `calm` that excuses a failure.
    fn still(&self, since: Option<u64>) -> bool {
        since.is_some() && self.calm() == since
    }
}
#[derive(Default)]
struct Tally {
    left: AtomicU64,
    vanished: AtomicU64,
    kicked: AtomicU64,
    slept: AtomicU64,
}
struct Shared {
    watch: Watch,
    tally: Tally,
    /// Only the main thread frees them, or the server's heap would look smaller than it is.
    ledgers: Mutex<HashMap<u64, Arc<Ledger>>>,
}
impl std::ops::Deref for Shared {
    type Target = Watch;
    fn deref(&self) -> &Watch {
        &self.watch
    }
}
impl AsRef<Watch> for Shared {
    fn as_ref(&self) -> &Watch {
        &self.watch
    }
}
impl Shared {
    /// Something of `row` arrived.
    fn got(&self, row: usize, bytes: usize, at: u64) -> u64 {
        self.bytes.fetch_add(bytes as u64, Relaxed);
        u64::from(self.rows[row].delay(self.now().saturating_sub(at)))
    }
    /// The same for what is counted at once.
    fn done(&self, row: usize, bytes: usize, at: u64) {
        let late = self.got(row, bytes, at);
        self.rows[row].count(1, 1, late);
    }
}

/// Read all of a pipe. Both sides do this.
async fn read_pipe(shared: Arc<Shared>, ledger: Arc<Ledger>, offer: PipeOffer, by: &'static str) {
    let calm = ledger.calm();
    let at = field(offer.label(), 2).unwrap_or(0);
    let label = offer.label().to_vec();
    let Some(reader) = offer.accept() else {
        return shared.problem(format!("{by}: a new pipe was answered before"));
    };
    match reader.read_to_end(2 * FILE).await {
        Ok(body) => match check(PIPES, &body) {
            Some(_) if label[..] == body[..24] => {
                shared.done(PIPES, body.len(), at);
            }
            _ => shared.problem(format!("{by}: a pipe of {} bytes is changed", body.len())),
        },
        Err(e) if ledger.still(calm) => {
            shared.problem(format!("{by}: cannot read a pipe: {e:?}"));
        }
        Err(_) => {}
    }
}

// ---- server ----

struct Guest {
    since: u64,
    ledger: Option<Arc<Ledger>>,
    /// Calls that ran.
    calls: Seen,
}

fn limits(sessions: usize) -> Limits {
    let mut limits = Limits::default();
    limits.idle_timeout = Duration::from_micros(IDLE);
    limits.sessions = sessions;
    limits
}

/// Set the keys of a room for as long as it lasts.
async fn keep_setting(shared: Arc<Shared>, room: Room) {
    let mut beat = tokio::time::interval(STATE_EVERY);
    beat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut round = 0u64;
    loop {
        beat.tick().await;
        round += 1;
        for key in 0..KEYS {
            // Time never goes back, so it is the version as well.
            let now = shared.now();
            let value = message(STATE, key.into(), now, now);
            let mut done = Ok(());
            if key == 0 && round.is_multiple_of(40) {
                done = room.remove(key).await;
            }
            match done.and(room.set(key, &value).await) {
                Ok(()) => {}
                Err(velark_kit::StateError::Gone | velark_kit::StateError::Closed) => return,
                Err(e) => return shared.problem(format!("cannot set key {key}: {e:?}")),
            }
        }
    }
}

struct Server {
    shared: Arc<Shared>,
    node: Node,
    guests: HashMap<PeerId, Guest>,
    keepers: HashMap<u64, JoinHandle<()>>,
    tasks: JoinSet<()>,
}
impl Server {
    /// Everything the server holds is on the heap of this one thread.
    async fn run(mut self) -> Result<(), Error> {
        let mut beat = tokio::time::interval(Duration::from_millis(100));
        while !self.shared.stopped() {
            tokio::select! {
                event = self.node.next() => self.event(event?).await,
                _ = beat.tick() => self.look(),
            }
            while self.tasks.try_join_next().is_some() {}
        }
        Ok(())
    }
    fn look(&mut self) {
        self.keepers.retain(|_, task| !task.is_finished());
        let held = match self.guests.len() {
            // Rooms end with their last member.
            0 => self.keepers.len(),
            guests => guests,
        };
        self.shared.server_sessions.store(held, SeqCst);
        self.shared.server_heap.store(heap().bytes, SeqCst);
    }
    async fn event(&mut self, event: Event) {
        let shared = self.shared.clone();
        match event {
            Event::Connected { peer, .. } => {
                let guest = Guest {
                    since: shared.now(),
                    ledger: None,
                    calls: Seen::new(),
                };
                if self.guests.insert(peer, guest).is_some() {
                    shared.problem(format!("{peer:?} connected twice"));
                }
            }
            Event::Disconnected { peer, reason, .. } => self.gone(peer, reason),
            Event::JoinRequest(ask) => {
                let session = field(ask.ticket(), 0);
                let ledger = session.and_then(|s| lock(&shared.ledgers).get(&s).cloned());
                let Some(guest) = self.guests.get_mut(&ask.peer()) else {
                    return shared.problem("a stranger asks to join".into());
                };
                if ledger.is_none() {
                    shared.problem("a ticket is changed".into());
                }
                guest.ledger = ledger;
                match ask.admit().await {
                    Ok((room, _)) => {
                        let task = || tokio::spawn(keep_setting(shared.clone(), room.clone()));
                        self.keepers.entry(room.number()).or_insert_with(task);
                    }
                    // It has left meanwhile.
                    Err(RoomError::Gone) => {}
                    Err(e) => shared.problem(format!("cannot admit: {e}")),
                }
            }
            Event::Message { room, from, body } => {
                if check(CHAT, &body).is_none() {
                    shared.problem("server: a chat message is changed".into());
                }
                match room.send_to_others(from, &body).await {
                    Ok(()) | Err(RoomError::Gone | RoomError::NoSuchMember) => {}
                    Err(e) => shared.problem(format!("cannot pass on: {e}")),
                }
            }
            Event::Call(call) => {
                let peer = call.peer();
                let Some(guest) = self.guests.get_mut(&peer) else {
                    return shared.problem("a call of a stranger".into());
                };
                let Some((session, number, at)) = check(CALLS, call.body()) else {
                    return shared.problem("server: a call is changed".into());
                };
                if let Err(e) = guest.calls.take(number, Promise::Once) {
                    shared.problem(format!("call {number} of {session:x} came {e}"));
                }
                let method = call.method();
                // The caller may have fallen asleep.
                let _ = call.answer(&message(CALLS, !session, number, at)).await;
                let Some(ledger) = guest.ledger.clone() else {
                    return;
                };
                match method {
                    FETCH => {
                        let opened = self.node.open_pipe_to(peer, &label(session, number, at));
                        let body = message(PIPES, session, number, at);
                        self.tasks.spawn(async move {
                            let calm = ledger.calm();
                            let sent = async {
                                let mut pipe = opened.await?;
                                pipe.write(&body).await?;
                                pipe.finish().await
                            };
                            if let Err(e) = sent.await
                                && ledger.still(calm)
                            {
                                shared.problem(format!("server: cannot send a pipe: {e:?}"));
                            }
                        });
                    }
                    KICK => {
                        let _ = self.node.disconnect(peer, KICKED).await;
                    }
                    _ => {}
                }
            }
            Event::Pipe(offer) => {
                let guest = self.guests.get(&offer.peer());
                let Some(ledger) = guest.and_then(|g| g.ledger.clone()) else {
                    return shared.problem("a pipe of a stranger".into());
                };
                self.tasks.spawn(read_pipe(shared, ledger, offer, "server"));
            }
            _ => {}
        }
    }
    fn gone(&mut self, peer: PeerId, reason: Reason) {
        let Some(guest) = self.guests.remove(&peer) else {
            let what = format!("{peer:?} left twice, or never came: {reason:?}");
            return self.shared.problem(what);
        };
        // Without a ledger it never asked to join.
        let Some(ledger) = guest.ledger else { return };
        let plan = ledger.plan.load(SeqCst);
        let fits = match plan {
            LEAVES => matches!(reason, Reason::Remote(0) | Reason::Lost),
            VANISHES => reason == Reason::Lost,
            // It takes nothing while it sleeps, so its queue may fill up first.
            SLEEPS => matches!(reason, Reason::Lost | Reason::Slow),
            IS_KICKED => reason == Reason::Local,
            _ => false,
        };
        if !fits {
            let (session, on) = (ledger.session, self.shared.now() - guest.since);
            let what = format!("{session:x} ended after {on} us with {reason:?}, plan {plan}");
            self.shared.problem(what);
        }
    }
}

fn label(from: u64, number: u64, at: u64) -> Vec<u8> {
    [from, number, at].map(u64::to_be_bytes).concat()
}

// ---- clients ----

/// What came of one stream of another member.
struct Track {
    row: usize,
    seen: Seen,
    first: u64,
    top: u64,
    got: u64,
    late: u64,
}
struct Streams {
    voice: Stream,
    data: Stream,
    video: Option<Stream>,
}
impl Streams {
    async fn open(room: &Room, shows: bool) -> Result<Self, Error> {
        Ok(Self {
            voice: room.open_stream(StreamKind::Voice).await?,
            data: room.open_stream(StreamKind::Data).await?,
            video: match shows {
                true => Some(room.open_stream(StreamKind::Video).await?),
                false => None,
            },
        })
    }
}

/// How a session goes on.
#[derive(PartialEq)]
enum Step {
    Stay,
    Over,
}
struct Client {
    shared: Arc<Shared>,
    ledger: Arc<Ledger>,
    rng: Rng,
    node: Node,
    room: Room,
    streams: Option<Streams>,
    shows: bool,
    /// New with every membership, so that receivers can tell them apart.
    member: u64,
    chatted: u64,
    calls: u64,
    due: [u64; ROWS.len()],
    key_frame: bool,
    /// Calls and pipes under way, and files that the server has yet to send.
    tasks: JoinSet<()>,
    fetching: Arc<AtomicUsize>,
    /// Since when we are in the room, and what we know of it.
    joined: u64,
    heard: HashMap<MemberId, (u64, Seen)>,
    frames: HashMap<(MemberId, StreamId), Track>,
    state: [u64; KEYS as usize],
    /// It has slept, and must be back by then.
    back_by: Option<u64>,
}
impl Client {
    fn wrong(&self, what: String) {
        let what = format!("client {:x}: {what}", self.ledger.session);
        self.shared.problem(what);
    }
    /// Start as a new member.
    async fn enter(&mut self, room: Room) -> Result<(), Error> {
        self.room = room;
        self.member = self.rng.next();
        self.chatted = 0;
        self.joined = self.shared.now();
        self.state = [0; KEYS as usize];
        self.streams = Some(Streams::open(&self.room, self.shows).await?);
        self.key_frame = true;
        let now = self.joined;
        self.due = std::array::from_fn(|_| now + self.rng.between(0, SECOND));
        Ok(())
    }
    /// The next event of a kind is due, once in so many microseconds.
    fn is_due(&mut self, row: usize, now: u64, every: u64) -> bool {
        let due = self.due[row] <= now;
        if due {
            self.due[row] = (self.due[row] + every).max(now.saturating_sub(SECOND / 10));
        }
        due
    }
    async fn speak(&mut self) {
        let now = self.shared.now();
        while self.is_due(CHAT, now, 200 * MS) {
            let body = message(CHAT, self.member, self.chatted, now);
            match self.room.send(&body).await {
                Ok(()) => self.chatted += 1,
                Err(e) => self.wrong(format!("cannot chat: {e}")),
            }
        }
        while self.is_due(CALLS, now, 300 * MS) {
            self.call(ECHO);
        }
        if self.is_due(PIPES, now, 10 * SECOND) {
            if self.rng.between(0, 2) == 0 {
                self.fetching.fetch_add(1, SeqCst);
                self.call(FETCH);
            } else {
                self.send_file();
            }
        }
        let (voice, data) = (
            self.is_due(VOICE, now, 20 * MS),
            self.is_due(DATA, now, 33 * MS),
        );
        let video = self.is_due(VIDEO, now, 33 * MS);
        let mut key_frame = video && std::mem::take(&mut self.key_frame);
        let Some(streams) = &self.streams else { return };
        let push = |stream: &Stream, row: usize, kind| {
            let number = stream.next_number().into();
            let body = match row {
                VIDEO => picture(
                    self.member,
                    number,
                    now,
                    stream.bitrate(),
                    kind == FrameKind::Key,
                ),
                _ => message(row, self.member, number, now),
            };
            let at = Duration::from_micros(now);
            // A frame that the node has no room for shows as lost at the others.
            match stream.push_video(at, kind, &body) {
                Ok(()) | Err(velark_kit::StreamError::Busy) => {}
                Err(e) => self.wrong(format!("cannot push {}: {e}", ROWS[row].0)),
            }
        };
        if voice {
            push(&streams.voice, VOICE, FrameKind::Key);
        }
        if data {
            push(&streams.data, DATA, FrameKind::Key);
        }
        if let Some(stream) = &streams.video
            && video
        {
            key_frame |= stream.next_number().is_multiple_of(60);
            let kind = if key_frame {
                FrameKind::Key
            } else {
                FrameKind::Delta
            };
            push(stream, VIDEO, kind);
        }
    }
    fn call(&mut self, method: u16) {
        let (shared, ledger, now) = (self.shared.clone(), self.ledger.clone(), self.shared.now());
        let number = self.calls;
        self.calls += 1;
        let body = message(CALLS, ledger.session, number, now);
        let call = self.node.call(method, &body, PATIENCE);
        self.tasks.spawn(async move {
            let calm = ledger.calm();
            let answer = call.await;
            let should = message(CALLS, !ledger.session, number, now);
            match answer {
                Ok(answer) if answer == should => {
                    if ledger.still(calm) {
                        shared.done(CALLS, answer.len(), now);
                    }
                }
                Ok(_) => shared.problem(format!("the answer to call {number} is changed")),
                Err(e) if ledger.still(calm) => {
                    shared.rows[CALLS].count(1, 0, 0);
                    let waited = shared.now() - now;
                    shared.problem(format!("call {number} failed after {waited} us: {e:?}"));
                }
                Err(_) => {}
            }
        });
    }
    fn send_file(&mut self) {
        let (shared, ledger, now) = (self.shared.clone(), self.ledger.clone(), self.shared.now());
        let (from, number) = (self.member, self.calls);
        let opened = self.node.open_pipe(&label(from, number, now));
        self.tasks.spawn(async move {
            let calm = ledger.calm();
            let sent = async {
                let mut pipe = opened.await?;
                pipe.write(&message(PIPES, from, number, now)).await?;
                pipe.finish().await
            };
            if let Err(e) = sent.await
                && ledger.still(calm)
            {
                shared.problem(format!("cannot send a pipe: {e:?}"));
            }
        });
    }

    async fn event(&mut self, event: Event) -> Result<Step, Error> {
        let asleep = self.back_by.is_some();
        match event {
            Event::Message { from, body, .. } => {
                let Some((member, number, at)) = check(CHAT, &body) else {
                    self.wrong("a chat message is changed".into());
                    return Ok(Step::Stay);
                };
                let heard = self.heard.entry(from);
                // Whoever was there before is heard from the middle on.
                let (known, seen) = heard.or_insert_with(|| (member, Seen::starting(number)));
                let result = seen.take(number, Promise::InOrder);
                if *known != member {
                    self.wrong(format!("{from:?} is two members"));
                } else if let Err(e) = result {
                    self.wrong(format!("chat {number} of {from:?} came {e}"));
                }
                if !asleep {
                    self.shared.done(CHAT, body.len(), at);
                }
            }
            Event::State { key, value, .. } => {
                let Some(value) = value else {
                    return Ok(Step::Stay);
                };
                match check(STATE, &value) {
                    Some((k, version, at)) if k == u64::from(key) && key < KEYS => {
                        let known = &mut self.state[key as usize];
                        if version <= *known {
                            let what = format!("key {key} went back from {known} to {version}");
                            self.wrong(what);
                        } else {
                            *known = version;
                        }
                        // What was set before we came is as old as it is.
                        if !asleep && at > self.joined {
                            self.shared.done(STATE, value.len(), at);
                        }
                    }
                    _ => self.wrong(format!("key {key} is changed")),
                }
            }
            Event::Stream {
                from,
                stream,
                kind,
                frame,
                ..
            } => self.frame((from, stream), kind, &frame, asleep),
            Event::StreamClosed { from, stream, .. } => {
                if let Some(track) = self.frames.remove(&(from, stream)) {
                    self.settle(&track);
                }
            }
            Event::MemberLeft { member, .. } => {
                self.heard.remove(&member);
            }
            Event::KeyFrameWanted { .. } => self.key_frame = true,
            Event::Pipe(offer) => {
                let (shared, ledger) = (self.shared.clone(), self.ledger.clone());
                let fetching = self.fetching.clone();
                self.tasks.spawn(async move {
                    read_pipe(shared, ledger, offer, "client").await;
                    fetching.fetch_sub(1, SeqCst);
                });
            }
            Event::Disconnected {
                reason,
                reconnecting,
                ..
            } => {
                self.forget();
                let plan = self.ledger.plan.load(SeqCst);
                let kicked = plan == IS_KICKED && reason == Reason::Remote(KICKED);
                if kicked && !reconnecting {
                    return Ok(Step::Over);
                }
                if !asleep || !reconnecting {
                    self.wrong(format!("lost with {reason:?}, plan {plan}, {reconnecting}"));
                }
            }
            Event::Rejoined { room, .. } => {
                if !asleep {
                    self.wrong("joined again without a loss".into());
                }
                self.back_by = None;
                self.ledger.plan.store(ON, SeqCst);
                self.enter(room).await?;
            }
            Event::RejoinFailed { error, .. } => self.wrong(format!("not let in again: {error}")),
            Event::Removed { code, .. } => self.wrong(format!("put out of the room: {code}")),
            _ => {}
        }
        Ok(Step::Stay)
    }
    fn frame(&mut self, of: (MemberId, StreamId), kind: StreamKind, frame: &Frame, asleep: bool) {
        let (row, promise) = match kind {
            StreamKind::Voice => (VOICE, Promise::Newest),
            StreamKind::Video => (VIDEO, Promise::Newest),
            StreamKind::Data => (DATA, Promise::Once),
            other => unreachable!("nobody opens {other:?}"),
        };
        let name = ROWS[row].0;
        let number = u64::from(frame.number);
        let at = match check(row, &frame.data) {
            Some((_, n, at)) if n == number && u128::from(at) == frame.captured_at.as_micros() => {
                at
            }
            _ => return self.wrong(format!("{name} {number} is changed")),
        };
        if asleep {
            // It wakes up to more than it has room for, and all of that is old.
            return;
        }
        let track = self.frames.entry(of).or_insert_with(|| Track {
            row,
            seen: Seen::new(),
            first: number,
            top: number,
            got: 0,
            late: 0,
        });
        let result = track.seen.take(number, promise);
        track.first = track.first.min(number);
        track.top = track.top.max(number);
        track.got += 1;
        track.late += self.shared.got(row, frame.data.len(), at);
        if let Err(e) = result {
            self.wrong(format!("{name} {number} came {e}"));
        }
    }
    fn settle(&self, track: &Track) {
        let sent = track.top - track.first + 1;
        self.shared.rows[track.row].count(sent, track.got, track.late);
    }
    /// The session is over, and with it all that we knew of the others.
    fn forget(&mut self) {
        for track in std::mem::take(&mut self.frames).values() {
            self.settle(track);
        }
        self.heard.clear();
        self.streams = None;
        self.fetching = Arc::default();
    }
    /// Every key is set 20 times a second, so none may stand still.
    fn state_moves(&self) {
        let now = self.shared.now();
        if now < self.joined + 5 * SECOND || self.back_by.is_some() {
            return;
        }
        for (key, version) in self.state.iter().enumerate() {
            if version + 4 * SECOND < now {
                self.wrong(format!("key {key} stands still since {version}"));
            }
        }
    }
}

struct Seat {
    shared: Arc<Shared>,
    server: SocketAddr,
    key: PublicKey,
    identity: Identity,
    rng: Rng,
    number: usize,
}
impl Seat {
    /// One session from start to end. Returns the node if it is to vanish: once the runtime
    /// is gone, it can no longer say goodbye.
    async fn session(&mut self) -> Result<Option<Node>, Error> {
        let shared = self.shared.clone();
        let ledger = Arc::new(Ledger {
            session: self.rng.next(),
            plan: AtomicU8::new(ON),
            cuts: AtomicU64::new(0),
        });
        lock(&shared.ledgers).insert(ledger.session, ledger.clone());
        let dialed = Node::connect(self.server, self.key, self.identity.clone(), limits(1));
        let mut node = match dialed.await {
            Ok(node) => node,
            Err(e) => {
                println!("a client could not connect: {e}");
                shared.refused.fetch_add(1, Relaxed);
                return Ok(None);
            }
        };
        let name = format!("room {}", self.number / ROOM_SIZE);
        let joining = node.join(&name, &ledger.session.to_be_bytes());
        tokio::pin!(joining);
        let mut before = vec![];
        let room = loop {
            tokio::select! {
                room = &mut joining => break room?,
                event = node.next() => before.push(event?),
            }
        };
        shared.joined.fetch_add(1, Relaxed);
        let now = shared.now();
        let mut client = Client {
            shared: shared.clone(),
            ledger: ledger.clone(),
            rng: Rng::new(self.rng.next()),
            node,
            room: room.clone(),
            streams: None,
            shows: self.number.is_multiple_of(3),
            member: 0,
            chatted: 0,
            calls: 0,
            due: [0; ROWS.len()],
            key_frame: true,
            tasks: JoinSet::new(),
            fetching: Arc::default(),
            joined: now,
            heard: HashMap::new(),
            frames: HashMap::new(),
            state: [0; KEYS as usize],
            back_by: None,
        };
        client.enter(room).await?;
        for event in before {
            client.event(event).await?;
        }

        let until = now
            + match self.rng.between(0, 10) {
                0..2 => self.rng.between(SECOND / 100, 3 * SECOND),
                2..8 => self.rng.between(5 * SECOND, 40 * SECOND),
                _ => self.rng.between(40 * SECOND, 180 * SECOND),
            };
        let end = [LEAVES, LEAVES, VANISHES, IS_KICKED][self.rng.between(0, 4) as usize];
        let mut nap = now + self.rng.between(10 * SECOND, 120 * SECOND);
        let mut draining = None;
        let mut beat = tokio::time::interval(Duration::from_millis(10));
        beat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                event = client.node.next() => {
                    if client.event(event?).await? == Step::Over {
                        shared.tally.kicked.fetch_add(1, Relaxed);
                        // It says so once more.
                        match client.node.next().await {
                            Err(velark_kit::Error::Ended(Reason::Remote(KICKED))) => {}
                            other => client.wrong(format!("after the end came {other:?}")),
                        }
                        return Ok(None);
                    }
                    continue;
                }
                _ = beat.tick() => {}
            }
            while client.tasks.try_join_next().is_some() {}
            let now = shared.now();
            if let Some(by) = client.back_by {
                if now > by {
                    client.wrong("did not get back into the room".into());
                    ledger.cut(VANISHES);
                    return Ok(Some(client.node));
                }
                continue;
            }
            if let Some(since) = draining {
                let waits = (client.tasks.len(), client.fetching.load(SeqCst));
                if waits != (0, 0) && now < since + DRAIN {
                    continue;
                }
                if waits != (0, 0) {
                    client.wrong(format!("calls or pipes, and files, never end: {waits:?}"));
                }
                if end == IS_KICKED {
                    if ledger.plan.load(SeqCst) == ON {
                        ledger.cut(IS_KICKED);
                        client.call(KICK);
                    } else if now > since + DRAIN + PATIENCE.as_micros() as u64 {
                        client.wrong("was not ended by the server".into());
                        return Ok(Some(client.node));
                    }
                    continue;
                }
                client.forget();
                ledger.cut(LEAVES);
                client.node.close().await;
                shared.tally.left.fetch_add(1, Relaxed);
                return Ok(None);
            }
            if now >= until || shared.resting() {
                if end == VANISHES {
                    client.forget();
                    ledger.cut(VANISHES);
                    shared.tally.vanished.fetch_add(1, Relaxed);
                    return Ok(Some(client.node));
                }
                draining = Some(now);
                continue;
            }
            if now >= nap {
                nap = now + self.rng.between(30 * SECOND, 180 * SECOND);
                shared.tally.slept.fetch_add(1, Relaxed);
                ledger.cut(SLEEPS);
                client.forget();
                // The whole thread, and with it the task of the node.
                thread::sleep(Duration::from_micros(NAP));
                client.back_by = Some(shared.now() + BACK);
                continue;
            }
            client.speak().await;
            client.state_moves();
        }
    }
    fn run(mut self) -> Result<(), Error> {
        while !self.shared.stopped() {
            thread::sleep(Duration::from_micros(self.rng.between(0, 2 * SECOND)));
            if self.shared.resting() {
                continue;
            }
            let _on = Present::new(&self.shared.clone());
            let runtime = runtime()?;
            let vanishes = runtime.block_on(self.session())?;
            drop(runtime);
            drop(vanishes);
        }
        Ok(())
    }
}

fn main() -> Result<(), Error> {
    let (minutes, clients, round, seed) = arguments(24)?;
    let shared = Arc::new(Shared {
        watch: Watch::new(ROWS),
        tally: Tally::default(),
        ledgers: Mutex::default(),
    });
    let identities = (0..clients)
        .map(|_| Identity::generate())
        .collect::<Result<Vec<_>, _>>()?;
    let keys: Vec<_> = identities.iter().map(Identity::public).collect();
    let me = Identity::generate()?;
    let key = me.public();

    let (tell, told) = std::sync::mpsc::channel();
    let serving = shared.clone();
    let server = thread::spawn(move || {
        runtime()?.block_on(async {
            let sessions = keys.len() * 4;
            let node = Node::listen("127.0.0.1:0".parse()?, me, keys, limits(sessions)).await?;
            tell.send(node.local_addr())?;
            let server = Server {
                shared: serving,
                node,
                guests: HashMap::new(),
                keepers: HashMap::new(),
                tasks: JoinSet::new(),
            };
            server.run().await
        })
    });
    let to = told.recv()?;
    let mut threads = vec![("server", server)];
    for (number, identity) in identities.into_iter().enumerate() {
        let seat = Seat {
            shared: shared.clone(),
            server: to,
            key,
            identity,
            rng: Rng::new(seed << 20 | number as u64),
            number,
        };
        threads.push(("client", thread::spawn(|| seat.run())));
    }

    let patience = Duration::from_micros(NAP + BACK + DRAIN + 15 * SECOND);
    shared.run(minutes, round, patience, &threads, || {
        // Whoever is done with a session has let go of it.
        lock(&shared.ledgers).retain(|_, l| Arc::strong_count(l) > 1);
    });
    let t = &shared.tally;
    println!(
        "{} left, {} vanished, {} were ended by the server, {} naps, {} failed dials",
        t.left.load(Relaxed),
        t.vanished.load(Relaxed),
        t.kicked.load(Relaxed),
        t.slept.load(Relaxed),
        shared.refused.load(Relaxed),
    );
    shared.finish(threads)
}
