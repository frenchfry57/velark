//! Runs the hub over a socket. One task keeps both going. An application that finds them idle
//! uses them itself, see `Line`. If they are not, it asks the task through a bounded
//! queue, so a slow application cannot stall the network.
use crate::{
    calls::{self, CallError},
    direct::{self, IntroduceError, Introduction, MeetError, Place},
    event::{Event, Reason},
    handle::{COMMANDS, Command, Handle, Line, Room},
    hello::{LOOK, Limits, SEEN},
    hub::{Action, Hub},
    part::{PeerId, Role, RoomId},
    pipes::{self, PipeError, PipeWriter},
    rooms::JoinError,
    wire::{Channel, MESSAGES_WAITING, Reader, channels, session_waiting},
};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    io,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket},
    pin::{Pin, pin},
    sync::{Arc, Mutex, MutexGuard, PoisonError, atomic::Ordering},
    time::{Duration, Instant},
};
use tokio::{
    sync::{Notify, mpsc, oneshot, oneshot::error::TryRecvError},
    task::{JoinHandle, yield_now},
    time::{sleep_until, timeout},
};
use velark_native::{
    Config, ConnId, Event as Engine, Identity, PublicKey, SendError,
    net::{AsyncSocket, Wait},
};

/// How long to try to say goodbye.
const FAREWELL: Duration = Duration::from_secs(1);
/// How long to try to deliver what was sent before that.
const FLUSH: Duration = Duration::from_secs(3);
/// A client that has this much on the way waits before it sends more room messages. Calls
/// and streams go on.
const ENOUGH: usize = MESSAGES_WAITING / 2;
/// The same if the engine takes fewer than this many more, of some 4200. Of tiny messages that
/// many are on the way long before they are much.
const FEW_LEFT: usize = 2048;
/// Stream frames that wait for the application. An old frame is worth nothing, so the oldest
/// goes first and a busy application does not fill the memory.
const FRAMES_WAITING: usize = 256;
/// The same on a server, which may hear every member of every room, and for each of them. So
/// one that floods only loses frames of its own.
const FRAMES_ON_SERVER: usize = 4096;
const FRAMES_BY_PEER: usize = 64;
/// Bytes that may wait for the application in all, and on a server those that one client
/// made happen. Whoever adds to more than that is disconnected as `Reason::Slow`.
const MOST_WAITING: usize = 256 << 20;
/// What `Limits::idle_timeout` is held to, and how long a silence draws a probe at most.
const LEAST_IDLE: Duration = Duration::from_secs(1);
const MOST_IDLE: Duration = Duration::from_secs(60);
const KEEPALIVE: Duration = Duration::from_secs(5);
const MOST_BY_PEER: usize = 4 << 20;
/// How often to look through all that waits for calls whose time ran out.
const PRUNE_EVERY: Duration = Duration::from_millis(100);
/// A busy server reads what is already waiting, up to this many times, before it sends,
/// so that what that makes it send to one peer shares datagrams. Sending is what costs
/// most. Nothing is ever waited for.
const AT_ONCE: usize = 32;
/// The same for one that is behind, which had at least `AT_ONCE` waiting the last time. The
/// more it reads, the more shares a datagram: 256 talking clients were too much with 32, 640
/// with 256, and 896 with 1024.
const BEHIND: usize = 4096;
/// And for no longer than this. Where the kernel joins datagrams, one read can bring many,
/// and what they lead to is held in memory until it is sent.
const AT_MOST: Duration = Duration::from_millis(5);
/// Or this many times as long as everything else took since it last read, if that is more.
/// With many clients, sending takes so long that 5 ms of reading only just keep up with what
/// arrives meanwhile. What waited in the kernel stayed there, and all voice was 200 ms late.
const AS_LONG: u32 = 2;
/// But never longer than this, for nobody hears anything meanwhile.
const LONGEST: Duration = Duration::from_millis(20);
/// How long a busy server goes on answering its application before it sends.
const ATTENTION: Duration = Duration::from_millis(1);
/// Datagrams are counted over this long to tell whether a server is busy.
const WINDOW: Duration = Duration::from_millis(100);
/// From this many in a window it is. A look that finds nothing waiting costs a quiet
/// server more than it saves, and on Windows delayed some voice frames by 50 ms.
const BUSY: u32 = 500;
/// How long after others on the thread of a node had their turn they get the next one, as far as
/// it can stop. Short waits count as well: leaving them out made calls beside a large pipe two to
/// three times slower.
const TURN: Duration = Duration::from_micros(100);
/// A wait this long gave everybody a turn, and only a node that then goes on for as long gives
/// way again. A quiet client used to do so for each packet, for about a tenth more CPU.
const REST: Duration = Duration::from_millis(1);
/// How often a server that works without a pause reads once more in a turn.
const A_FEW: usize = 4;
/// Callers send this often at most before the task looks at the network again. More would
/// keep acknowledgements waiting, and with them what may be sent.
const HERE: usize = 16;
/// And only while no more bytes than this are on the way to those they send to. Beyond that
/// the pace is that of the task.
const A_LITTLE: usize = 32 << 10;
/// They may add this much before anybody looks how much that is.
const UNSEEN: usize = 4 << 10;
/// Requests of the application of a client before it looks at the network again.
const IN_A_ROW: usize = 32;
/// How long to wait when there is nothing to wait for.
const LONG: Duration = Duration::from_secs(24 * 60 * 60);

/// How many datagrams come in.
struct Load {
    since: Instant,
    count: u32,
    busy: bool,
    /// For tests, which must not depend on how fast the machine is.
    #[cfg(test)]
    always: bool,
}
impl Load {
    fn new(now: Instant) -> Self {
        Self {
            since: now,
            count: 0,
            busy: false,
            #[cfg(test)]
            always: false,
        }
    }
    /// Whether that still holds, if nothing has come since.
    fn still_busy(&self) -> bool {
        self.busy && self.since.elapsed() < WINDOW * 2
    }
    /// Count `datagrams` and tell whether there are many, judging by the last window.
    fn busy(&mut self, now: Instant, datagrams: u32) -> bool {
        let passed = now.saturating_duration_since(self.since);
        if passed >= WINDOW {
            // After a pause, what was counted says nothing about now.
            self.busy = self.count >= BUSY && passed < WINDOW * 2;
            self.since = now;
            self.count = 0;
        }
        self.count = self.count.saturating_add(datagrams);
        #[cfg(test)]
        if self.always {
            return true;
        }
        self.busy
    }
}
/// How long the server may take to say how a socket looks, and two clients that found a way
/// to open their session on it.
const LOOKING: Duration = Duration::from_secs(5);
const OPENING: Duration = Duration::from_secs(5);

/// Why a node could not start or has nothing more to report.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The socket failed, or nobody with the expected key answered.
    Io(io::Error),
    /// The server ended the session before it could be used.
    Refused(Reason),
    /// The session ended and the client does not dial again: the end was deliberate, or
    /// it gave up after `Limits::reconnect`. Never returned if that is zero.
    Ended(Reason),
    /// The node has stopped.
    Closed,
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => e.fmt(f),
            Self::Refused(reason) => write!(f, "refused: {reason:?}"),
            Self::Ended(reason) => write!(f, "the session is over: {reason:?}"),
            Self::Closed => f.write_str("the node has stopped"),
        }
    }
}
impl std::error::Error for Error {}
impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

/// What waits for the application.
pub(crate) struct Inbox {
    state: Mutex<Waiting>,
    pub changed: Notify,
    /// The application has taken a `Disconnected`.
    caught_up: Notify,
}
struct Waiting {
    role: Role,
    events: VecDeque<Queued>,
    ended: Option<Error>,
    /// Bytes of all events, and of those that one peer made happen.
    bytes: usize,
    by_peer: HashMap<PeerId, usize>,
    most_by_peer: usize,
    frames: usize,
    /// On a server, how many of them each peer has made happen.
    frames_by_peer: HashMap<PeerId, usize>,
    /// How many `Disconnected` wait. A client does not dial while there is one, so what
    /// waits cannot grow with every session that comes and goes.
    losses: usize,
    /// The peer whose waiting events were last thrown away.
    deaf_to: Option<PeerId>,
    /// Clients whose `Connected` still waits.
    unseen: HashSet<PeerId>,
    /// When we last looked for calls whose time ran out.
    pruned: Option<Instant>,
}
struct Queued {
    cause: Option<PeerId>,
    bytes: usize,
    event: Event,
}
impl Inbox {
    fn new(role: Role) -> Self {
        Self {
            state: Mutex::new(Waiting::new(role)),
            changed: Notify::new(),
            caught_up: Notify::new(),
        }
    }
    fn lock(&self) -> MutexGuard<'_, Waiting> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// Returns the peers that made too much happen. The caller rings `changed`.
    fn push(&self, events: Vec<(Option<PeerId>, Event)>) -> Vec<PeerId> {
        if events.is_empty() {
            return vec![];
        }
        let mut waiting = self.lock();
        events
            .into_iter()
            .filter_map(|(cause, event)| waiting.push(cause, event))
            .collect()
    }
    fn forget(&self, rooms: Vec<RoomId>) {
        if !rooms.is_empty() {
            let gone = |q: &Queued| q.event.room().is_some_and(|r| rooms.contains(&r));
            self.lock().retain(|q| !gone(q));
        }
    }
    fn end(&self, error: Error) {
        self.lock().ended = Some(error);
        self.changed.notify_one();
    }
}
impl Waiting {
    fn new(role: Role) -> Self {
        Self {
            role,
            events: VecDeque::new(),
            ended: None,
            bytes: 0,
            by_peer: HashMap::new(),
            most_by_peer: match role {
                Role::Server => MOST_BY_PEER,
                // There is only the server, and it may send whole rooms of state at once.
                Role::Client => MOST_WAITING,
            },
            frames: 0,
            frames_by_peer: HashMap::new(),
            losses: 0,
            deaf_to: None,
            unseen: HashSet::new(),
            pruned: None,
        }
    }

    /// Returns a peer that has to go because it filled its share, or because it holds the
    /// most when all together is too much. What it sent goes with it.
    fn push(&mut self, cause: Option<PeerId>, event: Event) -> Option<PeerId> {
        // Only the newest word of its kind is of use. Most kinds need no look at the rest.
        if event.only_newest_counts()
            && let Some(i) = (self.events.iter()).position(|q| event.replaces(&q.event))
            && let Some(old) = self.events.remove(i)
        {
            self.forget(&old);
        }
        match event {
            // Not everything of this session has been told. So it is not current, and what
            // was still on its way would follow a gap.
            _ if cause.is_some() && cause == self.deaf_to && !outlives_overrun(&event) => {
                return None;
            }
            // A client always hears that it lost the server.
            Event::Connected { peer, .. } if self.role == Role::Server => {
                self.unseen.insert(peer);
            }
            // A client that came and went unseen leaves nothing behind. Otherwise one that
            // keeps reconnecting could fill the memory while the application is busy.
            Event::Disconnected { peer, .. } if self.unseen.contains(&peer) => {
                self.retain(|q| q.cause != Some(peer));
                return None;
            }
            Event::Stream { .. } if self.too_many_frames(cause).is_some() => {
                let whose = self.too_many_frames(cause).flatten();
                let frame = |q: &Queued| {
                    matches!(q.event, Event::Stream { .. }) && (whose.is_none() || q.cause == whose)
                };
                let oldest = self.events.iter().position(frame);
                if let Some(old) = oldest.and_then(|i| self.events.remove(i)) {
                    self.forget(&old);
                }
            }
            _ => {}
        }
        let bytes = size_of::<Queued>() + event.payload();
        self.bytes += bytes;
        if let Some(peer) = cause {
            *self.by_peer.entry(peer).or_default() += bytes;
        }
        if matches!(event, Event::Stream { .. }) {
            self.frames += 1;
            if let (Role::Server, Some(peer)) = (self.role, cause) {
                *self.frames_by_peer.entry(peer).or_default() += 1;
            }
        }
        self.losses += usize::from(matches!(event, Event::Disconnected { .. }));
        self.events.push_back(Queued {
            cause,
            bytes,
            event,
        });
        self.over(cause)?;
        // Calls that the application will no longer get do not count against anyone. This
        // looks at everything, so not each time.
        let now = Instant::now();
        if self.pruned.is_none_or(|at| now - at >= PRUNE_EVERY) {
            self.pruned = Some(now);
            self.retain(|q| !matches!(&q.event, Event::Call(call) if call.expired()));
        }
        let peer = self.over(cause)?;
        // Who comes and goes is still told. That is little, and the rest of the
        // application's picture depends on it.
        self.deaf_to = Some(peer);
        self.retain(|q| q.cause != Some(peer) || outlives_overrun(&q.event));
        Some(peer)
    }
    /// Whether one of the frames that wait has to make way for another, and of which peer if
    /// not of any.
    fn too_many_frames(&self, cause: Option<PeerId>) -> Option<Option<PeerId>> {
        let most = match self.role {
            Role::Server => FRAMES_ON_SERVER,
            Role::Client => FRAMES_WAITING,
        };
        let own = cause.and_then(|p| self.frames_by_peer.get(&p));
        if own.is_some_and(|&n| n >= FRAMES_BY_PEER) {
            return Some(cause);
        }
        (self.frames >= most).then_some(None)
    }
    fn over(&self, cause: Option<PeerId>) -> Option<PeerId> {
        if self.bytes > MOST_WAITING {
            let most = self.by_peer.iter().max_by_key(|(_, bytes)| **bytes);
            return most.map(|(&peer, _)| peer);
        }
        cause.filter(|p| self.by_peer.get(p).is_some_and(|&b| b > self.most_by_peer))
    }

    fn pop(&mut self) -> Option<Event> {
        let queued = self.events.pop_front()?;
        self.forget(&queued);
        Some(queued.event)
    }
    fn retain(&mut self, keep: impl Fn(&Queued) -> bool) {
        for queued in std::mem::take(&mut self.events) {
            if keep(&queued) {
                self.events.push_back(queued);
            } else {
                self.forget(&queued);
            }
        }
    }
    /// Count an event no more.
    fn forget(&mut self, queued: &Queued) {
        self.bytes -= queued.bytes;
        if let Some(peer) = queued.cause
            && let Some(share) = self.by_peer.get_mut(&peer)
        {
            *share -= queued.bytes;
            if *share == 0 {
                self.by_peer.remove(&peer);
            }
        }
        match queued.event {
            Event::Connected { peer, .. } => {
                self.unseen.remove(&peer);
            }
            Event::Stream { .. } => {
                self.frames -= 1;
                if let Some(peer) = queued.cause
                    && let Some(count) = self.frames_by_peer.get_mut(&peer)
                {
                    *count -= 1;
                    if *count == 0 {
                        self.frames_by_peer.remove(&peer);
                    }
                }
            }
            Event::Disconnected { .. } => self.losses -= 1,
            _ => {}
        }
    }
}

/// What is kept of a peer that has to go. `State::lose_track` counts on removals being
/// among it.
pub(crate) fn outlives_overrun(event: &Event) -> bool {
    event.payload() == 0 && !matches!(event, Event::Resynced { .. })
}

/// A server or a client. Dropping it ends its sessions.
pub struct Node {
    handle: Handle,
    /// Dropped together with the node, which stops the task even if handles are left.
    alive: oneshot::Sender<()>,
    inbox: Arc<Inbox>,
    task: JoinHandle<()>,
    local: SocketAddr,
    /// The server that this client dialed.
    target: Option<Target>,
}
impl Node {
    /// Accept sessions on `local` from the owners of the `allowed` keys.
    pub async fn listen(
        local: SocketAddr,
        identity: Identity,
        allowed: impl IntoIterator<Item = PublicKey>,
        limits: Limits,
    ) -> Result<Self, Error> {
        let mut config = config(Role::Server, identity, &limits);
        config.allowed_peers.extend(allowed);
        let socket = AsyncSocket::listen(local, config).await?;
        let driver = Driver::new(Role::Server, socket, Hub::new(Role::Server, &limits));
        Ok(Self::run(driver, Inbox::new(Role::Server))?)
    }

    /// Dial the owner of `key` at `server`. Returns once both sides can use the session, so
    /// the first event is its `Connected`.
    pub async fn connect(
        server: SocketAddr,
        key: PublicKey,
        identity: Identity,
        limits: Limits,
    ) -> Result<Self, Error> {
        Self::dial(
            server,
            key,
            identity,
            &limits,
            Hub::new(Role::Client, &limits),
        )
        .await
    }
    async fn dial(
        server: SocketAddr,
        key: PublicKey,
        identity: Identity,
        limits: &Limits,
        mut hub: Hub,
    ) -> Result<Self, Error> {
        let target = Target {
            any: match server {
                SocketAddr::V4(_) => (Ipv4Addr::UNSPECIFIED, 0).into(),
                SocketAddr::V6(_) => (Ipv6Addr::UNSPECIFIED, 0).into(),
            },
            server,
            key,
            config: config(Role::Client, identity, limits),
        };
        let (socket, conn) = *target.dial().await?;
        hub.connected(Instant::now(), conn, key);
        let mut driver = Driver::new(Role::Client, socket, hub);
        driver.target = Some(target);
        Self::begin(driver).await
    }
    /// Run the first session until both sides can use it.
    async fn begin(mut driver: Driver) -> Result<Self, Error> {
        loop {
            driver.step().await?;
            // Somebody else who knocks at a host is no reason to give up.
            if driver.role == Role::Client
                && let Some(reason) = driver.last_end
            {
                return Err(Error::Refused(reason));
            }
            let events = driver.hub.take_caused();
            if !events.is_empty() {
                // Before the task starts, so that these stay the first.
                let inbox = Inbox::new(driver.role);
                inbox.push(events);
                return Ok(Self::run(driver, inbox)?);
            }
        }
    }
    fn run(driver: Driver, inbox: Inbox) -> io::Result<Self> {
        let local = match &driver.socket {
            Some(socket) => socket.local_addr()?,
            None => return Err(io::ErrorKind::NotConnected.into()),
        };
        let target = driver.target.clone();
        let (handle, commands) = Handle::new();
        let (alive, gone) = oneshot::channel();
        let inbox = Arc::new(inbox);
        let line = handle.line();
        // Nobody else knows of it yet.
        if let Ok(mut core) = line.core.try_lock() {
            *core = Some(Core {
                driver,
                commands,
                inbox: inbox.clone(),
                armed: Instant::now(),
                again: false,
                here: 0,
                news: false,
            });
        }
        let task = tokio::spawn(run(line, gone, inbox.clone()));
        Ok(Self {
            handle,
            alive,
            inbox,
            task,
            local,
            target,
        })
    }

    pub(crate) fn handle(&self) -> Handle {
        self.handle.clone()
    }

    /// Where the node listens. A client that dialed again uses another port by now.
    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }

    /// Wait for something to happen. Cancelling this loses nothing. After an error the node
    /// is of no use any more.
    pub async fn next(&mut self) -> Result<Event, Error> {
        loop {
            if let Some(event) = self.try_next()? {
                return Ok(event);
            }
            tokio::select! {
                () = self.inbox.changed.notified() => {}
                // It has ended, which the next round notices.
                _ = &mut self.task => {}
            }
        }
    }
    /// The next event if one waits.
    pub(crate) fn try_next(&mut self) -> Result<Option<Event>, Error> {
        let mut waiting = self.inbox.lock();
        while let Some(mut event) = waiting.pop() {
            // A call whose time ran out is never handed over.
            if matches!(&event, Event::Call(call) if !call.take(Instant::now())) {
                continue;
            }
            event.attach(&self.handle);
            if matches!(event, Event::Disconnected { .. }) {
                self.inbox.caught_up.notify_one();
            }
            return Ok(Some(event));
        }
        if let Some(error) = waiting.ended.take() {
            return Err(error);
        }
        match self.task.is_finished() {
            true => Err(Error::Closed),
            false => Ok(None),
        }
    }

    /// The room with this `Room::number`. Nothing is looked up yet: if there is no such room,
    /// all that is done with it fails with `Gone`.
    pub fn room(&self, number: u64) -> Room {
        let era = (number >> 16) as u32;
        Room {
            id: RoomId(number as u16),
            handle: self.handle.at(era),
        }
    }

    /// Client only: ask to join the room of this name. Returns once the application of the
    /// server has decided. Cancelling it leaves nothing behind.
    /// The future does not borrow the node, so `next` can run at the same time.
    pub fn join(
        &self,
        name: &str,
        ticket: &[u8],
    ) -> impl Future<Output = Result<Room, JoinError>> + Send + 'static + use<> {
        crate::rooms::join(self.handle.clone(), name, ticket)
    }

    /// Server only: admit the owner of `key` from now on. A session that it has as a stranger
    /// goes on and no longer counts as one. Every key takes memory until it is revoked.
    /// The future does not borrow the node, like those of `revoke` and `disconnect`.
    pub fn allow(
        &self,
        key: PublicKey,
    ) -> impl Future<Output = Result<(), Error>> + Send + 'static + use<> {
        self.later(move |hub| hub.allow(key))
    }

    /// Server only: stop admitting the owner of `key`, end all its sessions and tell them
    /// `code`. Nothing that arrives from it after this returns is heard, though events from
    /// before may still wait in `next`.
    ///
    /// Where `Limits::strangers` admits unknown keys, it can come back as one of them. Look
    /// at the key in `Event::Connected` there.
    pub fn revoke(
        &self,
        key: PublicKey,
        code: u8,
    ) -> impl Future<Output = Result<(), Error>> + Send + 'static + use<> {
        self.later(move |hub| hub.revoke(key, code))
    }

    /// End the session with a peer and tell it `code`. Does nothing if the peer has left.
    pub fn disconnect(
        &self,
        peer: PeerId,
        code: u8,
    ) -> impl Future<Output = Result<(), Error>> + Send + 'static + use<> {
        self.later(move |hub| hub.disconnect(peer, code))
    }
    fn later<F: FnOnce(&mut Hub) + Send + 'static>(
        &self,
        f: F,
    ) -> impl Future<Output = Result<(), Error>> + Send + 'static + use<F> {
        let handle = self.handle.clone();
        async move { handle.ask(f).await }
    }

    /// Ask the server to do something, and wait at most `within`. Only for a client. The
    /// future does not borrow the node, so `next` can run at the same time. Cancelling it
    /// does not cancel the call, which counts until the server is done with it.
    pub fn call(
        &self,
        method: u16,
        body: &[u8],
        within: Duration,
    ) -> impl Future<Output = Result<Vec<u8>, CallError>> + Send + 'static + use<> {
        calls::call(self.handle.clone(), None, method, body, within)
    }

    /// The same, to a peer that is named. This is how a server calls a client.
    pub fn call_peer(
        &self,
        peer: PeerId,
        method: u16,
        body: &[u8],
        within: Duration,
    ) -> impl Future<Output = Result<Vec<u8>, CallError>> + Send + 'static + use<> {
        calls::call(self.handle.clone(), Some(peer), method, body, within)
    }

    /// Send the server bytes of any number, in order: a file, a picture, a recording. Only
    /// for a client. The server gets `Event::Pipe` with `label`, of at most
    /// `MAX_PIPE_LABEL` bytes, and can refuse. Everything else goes first on the way.
    ///
    /// Four pipes to one peer run at once. Up to 60 more wait for their turn. A pipe ends
    /// with its session. The future does not borrow the node.
    pub fn open_pipe(
        &self,
        label: &[u8],
    ) -> impl Future<Output = Result<PipeWriter, PipeError>> + Send + 'static + use<> {
        pipes::open(self.handle.clone(), None, label)
    }

    /// The same, to a peer that is named. This is how a server sends to a client.
    pub fn open_pipe_to(
        &self,
        peer: PeerId,
        label: &[u8],
    ) -> impl Future<Output = Result<PipeWriter, PipeError>> + Send + 'static + use<> {
        pipes::open(self.handle.clone(), Some(peer), label)
    }

    /// Server only: suggest a direct connection to two of its clients, which both get
    /// `Event::Introduced`. If both go along with it and their routers let them, each has a
    /// node for the other. In that one `host` is the server, and `guest` its client.
    pub async fn introduce(&self, host: PeerId, guest: PeerId) -> Result<(), IntroduceError> {
        let asked = self
            .handle
            .ask(move |hub| hub.introduce(Instant::now(), host, guest))
            .await;
        asked.unwrap_or(Err(IntroduceError::Closed))
    }

    /// Client only: connect directly to the one that the server has introduced. The new node
    /// has nothing to do with this one, and its first event is `Connected`. It does not dial
    /// again after a loss: ask the server for another introduction then.
    ///
    /// Finding a way usually takes a few round trips once the other goes along, for which it
    /// has half a minute. It can take two and a half seconds, and always does without one: then
    /// carry on through the server. The other learns the address of this device. The future
    /// does not borrow the node.
    pub fn meet(
        &self,
        introduction: Introduction,
        limits: Limits,
    ) -> impl Future<Output = Result<Node, MeetError>> + Send + 'static + use<> {
        let (handle, target) = (self.handle.clone(), self.target.clone());
        async move {
            let result = Self::find(&handle, target, &introduction, limits).await;
            if result.is_err() {
                // The other need not wait, if it still does.
                introduction.refuse();
            }
            result
        }
    }
    async fn find(
        handle: &Handle,
        target: Option<Target>,
        introduction: &Introduction,
        limits: Limits,
    ) -> Result<Node, MeetError> {
        let target = target.ok_or(MeetError::NotAClient)?;
        let looked = timeout(LOOKING, look(&target, introduction.attempt)).await;
        let (socket, ours) = looked.map_err(|_| MeetError::Declined)??;
        let attempt = introduction.attempt;
        let answer = handle
            .with(move |parts, _, out| parts.direct.go(attempt, ours.local, out))
            .await;
        let answer = answer.map_err(|_| MeetError::Declined)?;
        let theirs = answer.await.map_err(|_| MeetError::Declined)?;

        let socket = tokio::net::UdpSocket::from_std(socket)?;
        let found = direct::punch(&socket, introduction, ours, theirs).await;
        let socket = socket.into_std()?;
        let limits = Limits {
            strangers: 0,
            // The way through the routers belongs to this socket, so dialing from another
            // would lead nowhere.
            reconnect: Duration::ZERO,
            ..limits
        };
        let role = match introduction.hosts() {
            true => Role::Server,
            false => Role::Client,
        };
        let mut config = config(role, target.config.identity.clone(), &limits);
        config.allowed_peers = [introduction.key()].into();
        let mut socket = AsyncSocket::from_std(socket, config)?;
        // The other may have found a way to the host even if that has not.
        if role == Role::Client {
            let to = found.ok_or(MeetError::NoWay)?;
            let dialed = socket
                .endpoint()
                .connect(Instant::now(), to, introduction.key());
            dialed.ok_or(MeetError::NoWay)?;
        }
        let driver = Driver::new(role, socket, Hub::new(role, &limits));
        match timeout(OPENING, Self::begin(driver)).await {
            Ok(Ok(node)) => Ok(node),
            Ok(Err(Error::Io(e))) => Err(e.into()),
            _ => Err(MeetError::NoWay),
        }
    }

    /// End all sessions, tell the peers, and stop. Every `Room` of this node stops working.
    pub async fn close(self) {
        // What was asked for before this still happens.
        let _ = self.handle.ask(|_| ()).await;
        let Self { alive, task, .. } = self;
        drop(alive);
        // `next` may have seen it end already, and it can be awaited only once.
        if !task.is_finished() {
            let _ = task.await;
        }
    }
}

/// Bind a socket and ask the server how it looks from outside, in a session that serves for
/// nothing else.
async fn look(target: &Target, attempt: u32) -> Result<(UdpSocket, Place), MeetError> {
    // This sends nothing. The system only says which of our addresses leads there.
    let probe = UdpSocket::bind(target.any)?;
    probe.connect(target.server)?;
    let socket = UdpSocket::bind((probe.local_addr()?.ip(), 0))?;
    let local = socket.local_addr()?;
    let mut socket = AsyncSocket::from_std(socket, target.config.clone())?;
    let conn = socket
        .endpoint()
        .connect(Instant::now(), target.server, target.key);
    let conn = conn.ok_or(MeetError::Declined)?;
    let (mut ready, mut over, mut public) = (false, false, None);
    while public.is_none() {
        socket
            .recv(|event| match event {
                Engine::Connected { .. } => ready = true,
                Engine::Closed { .. } => over = true,
                // Its hello comes first, which nobody here answers.
                Engine::Message { payload, .. } => {
                    if let Some((&SEEN, seen)) = payload.split_first() {
                        public = direct::read(&mut Reader(seen));
                    }
                }
            })
            .await?;
        if over {
            return Err(MeetError::Declined);
        }
        if std::mem::take(&mut ready) {
            let mut look = vec![LOOK];
            look.extend(attempt.to_be_bytes());
            socket.send(conn, Channel::Control as u8, &look).await?;
        }
    }
    socket.close(conn, 0).await?;
    let public = public.ok_or(MeetError::Declined)?;
    Ok((socket.into_std()?, Place { local, public }))
}

fn config(role: Role, identity: Identity, limits: &Limits) -> Config {
    let mut config = Config::new(identity, channels(role));
    config.session_queue_bytes = session_waiting(role);
    config.max_sessions = limits.sessions;
    // The hub keeps to the limit, and tells whom it ends. This is for a crowd that comes at once.
    config.max_sessions_per_peer = limits.sessions_per_key.max(1).saturating_mul(2);
    config.max_strangers = limits.strangers;
    config.max_strangers_per_host = limits.strangers_per_address;
    // Outside this the engine refuses to start, or sessions would end between two probes.
    let idle = limits.idle_timeout.clamp(LEAST_IDLE, MOST_IDLE);
    config.idle_timeout = idle;
    // Often enough that a quiet but living peer is heard several times in that time.
    config.keepalive = Some((idle / 3).min(KEEPALIVE));
    config
}

/// Whom a client dials.
#[derive(Clone)]
struct Target {
    any: SocketAddr,
    server: SocketAddr,
    key: PublicKey,
    config: Config,
}
impl Target {
    fn dial(&self) -> Dialing {
        let Self {
            any,
            server,
            key,
            config,
        } = self.clone();
        Box::pin(async move {
            let dialed = AsyncSocket::connect(any, server, key, config).await;
            dialed.map(Box::new)
        })
    }
}
/// In a box, for the loop moves this in every turn, though there is hardly ever one.
type Dialed = io::Result<Box<(AsyncSocket, ConnId)>>;
type Dialing = Pin<Box<dyn Future<Output = Dialed> + Send>>;

/// What a look at the socket found.
enum Found {
    Nothing,
    /// There may be more.
    Some,
    /// Nothing is left.
    All,
}
struct Driver {
    role: Role,
    /// `None` between two sessions of a client.
    socket: Option<AsyncSocket>,
    /// To be polled by the task, which takes it out.
    dialing: Option<Dialing>,
    target: Option<Target>,
    /// Set once nothing will be dialed any more.
    stopped: Option<Reason>,
    hub: Hub,
    /// When the hub wants to be looked at again.
    wake: Option<Instant>,
    /// Why a session ended most recently.
    last_end: Option<Reason>,
    /// Queued in the engine, or received, and not yet flushed.
    unflushed: bool,
    /// A caller has sent, and more is on its way to a peer than a caller may add to.
    full: bool,
    /// Bytes that callers have sent since the task looked at the network.
    added: usize,
    load: Load,
    /// It stopped reading although more was waiting, and has not sent since. It then sends all that
    /// is due. Else a flood, for which nobody needs a key, would leave it next to no time for that.
    behind: bool,
    /// When others on the thread get their turn, if it works without a pause until then.
    next: Instant,
    /// Whether the last turns followed each other without a pause.
    restless: bool,
    /// How often to read the next time, `AT_ONCE` or `BEHIND`.
    reads: usize,
    /// When it last stopped reading.
    read_at: Instant,
}
impl Driver {
    fn new(role: Role, socket: AsyncSocket, hub: Hub) -> Self {
        Self {
            role,
            socket: Some(socket),
            dialing: None,
            target: None,
            stopped: None,
            hub,
            wake: None,
            last_end: None,
            unflushed: false,
            full: false,
            added: 0,
            load: Load::new(Instant::now()),
            behind: false,
            next: Instant::now() + REST,
            restless: false,
            reads: AT_ONCE,
            read_at: Instant::now(),
        }
    }

    /// For whoever has the driver to itself: do what is due, then wait for one thing to
    /// happen, and handle it.
    async fn step(&mut self) -> io::Result<()> {
        self.due().await?;
        if let Some((socket, until)) = self.wait() {
            let readable = async {
                match &socket {
                    Some(socket) => socket.readable().await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                result = readable => result?,
                () = sleep_until(until.into()) => {}
            }
        }
        self.receive().await?;
        self.act().await
    }

    /// What to wait for once everything is done, and until when. `None` if it is not done.
    fn wait(&self) -> Option<(Option<Wait>, Instant)> {
        let socket = self.socket.as_ref().map(AsyncSocket::wait);
        let due = match &socket {
            Some(socket) => socket.until()?,
            None => Instant::now() + LONG,
        };
        let until = self.wake.map_or(due, |wake| wake.min(due));
        Some((socket, until))
    }

    /// Run the timers of the engine and take what has arrived.
    async fn receive(&mut self) -> io::Result<Found> {
        let Self {
            socket,
            hub,
            last_end,
            ..
        } = self;
        let Some(socket) = socket else {
            return Ok(Found::Nothing);
        };
        match socket.recv_now(|event| hear(hub, last_end, event)).await? {
            true => self.gather(),
            false => Ok(Found::Nothing),
        }
    }
    /// Look once more, and only if there is nothing tell the system to wake us for the next.
    fn receive_more(&mut self) -> io::Result<bool> {
        let Self {
            socket,
            hub,
            last_end,
            ..
        } = self;
        let Some(socket) = socket else {
            return Ok(false);
        };
        let more = socket.try_recv(|event| hear(hub, last_end, event))?;
        self.unflushed |= more;
        Ok(more)
    }

    /// What time brings.
    async fn due(&mut self) -> io::Result<()> {
        let now = Instant::now();
        if let Some(socket) = &mut self.socket {
            let endpoint = socket.endpoint();
            self.hub.measure(now, |conn| endpoint.stats(conn));
        }
        self.wake = self.hub.tick(now);
        self.act().await
    }

    /// A dial has ended.
    fn dialed(&mut self, result: Dialed) {
        let now = Instant::now();
        match (result, &self.target) {
            (Ok(dialed), Some(target)) => {
                let (socket, conn) = *dialed;
                self.socket = Some(socket);
                self.hub.connected(now, conn, target.key);
            }
            _ => self.hub.failed(now, Reason::Lost),
        }
    }

    /// Run what the application of a server has asked for. Taking one request a turn starves
    /// them when turns are long.
    fn answer(&mut self, commands: &mut mpsc::Receiver<Command>) {
        let before = self.hub.waiting_to_go();
        // Not for ever, or a busy application would keep the network waiting.
        for _ in 0..COMMANDS {
            // Much to send goes first, so that no queue of the engine overflows.
            if self.hub.much_to_send(before) {
                break;
            }
            let Ok(command) = commands.try_recv() else {
                break;
            };
            command(&mut self.hub);
        }
    }

    /// Hand over what happened. A peer that caused more than the application keeps up with
    /// has to go. True if there was anything, for which somebody has to ring `changed`.
    fn deliver(&mut self, inbox: &Inbox) -> bool {
        inbox.forget(self.hub.take_forgotten());
        let events = self.hub.take_caused();
        let any = !events.is_empty();
        for peer in inbox.push(events) {
            self.hub.overrun(peer);
        }
        any
    }

    /// Take what else has arrived, so that what it leads to is sent together. Only for
    /// a server: a client sends little, and its acknowledgements should not wait.
    fn gather(&mut self) -> io::Result<Found> {
        if self.role != Role::Server {
            return Ok(Found::Some);
        }
        if !self.load.busy(Instant::now(), 1) {
            return self.catch_up();
        }
        let (mut taken, mut found, since) = (0, Found::Some, Instant::now());
        let most = since.saturating_duration_since(self.read_at) * AS_LONG;
        let most = most.clamp(AT_MOST, LONGEST);
        self.behind = true;
        while taken < self.reads && since.elapsed() < most {
            if !self.receive_more()? {
                (found, self.behind) = (Found::All, false);
                break;
            }
            taken += 1;
        }
        self.reads = if taken >= AT_ONCE { BEHIND } else { AT_ONCE };
        self.read_at = Instant::now();
        #[cfg(test)]
        tests::GATHERED.fetch_add(taken, std::sync::atomic::Ordering::Relaxed);
        self.load.busy(Instant::now(), taken as u32);
        Ok(found)
    }

    /// Whether others on the thread get a turn after each of its own.
    fn gives_way(&self) -> bool {
        self.load.busy || self.restless
    }

    /// Read a little more on a server that works without a pause but is not busy with reading. It
    /// may send so much a turn that what arrives waits ever longer in the kernel.
    fn catch_up(&mut self) -> io::Result<Found> {
        if self.restless {
            for _ in 0..A_FEW {
                if !self.receive_more()? {
                    return Ok(Found::All);
                }
            }
        }
        Ok(Found::Some)
    }

    /// Bytes on the way to the peer that has most of them.
    fn queued(&mut self) -> usize {
        // Nothing is on the way between two sessions.
        let Some(socket) = &mut self.socket else {
            return 0;
        };
        let endpoint = socket.endpoint();
        let queued = |conn| endpoint.stats(conn).map_or(0, |s| s.queued_bytes);
        self.hub.conns().map(queued).max().unwrap_or(0)
    }
    /// See `full`. A caller that never waits for the network must not outrun it: a peer that
    /// falls too far behind is disconnected.
    fn on_the_way(&mut self, conn: ConnId) -> usize {
        let socket = self.socket.as_mut();
        let stats = socket.and_then(|s| s.endpoint().stats(conn));
        stats.map_or(0, |s| s.queued_bytes)
    }
    /// A client that has much on the way sends no more room messages for now.
    fn hold_messages(&mut self) {
        if self.role == Role::Client {
            // Pipes have a bound of their own, and must not hold up what people say.
            let much = self.queued().saturating_sub(self.hub.in_pipes()) > ENOUGH;
            let much = much || self.few_left();
            self.hub.congested(much);
        }
    }

    /// Whether so many room messages are on the way that few more fit.
    fn few_left(&mut self) -> bool {
        let Some(socket) = &mut self.socket else {
            return false;
        };
        let endpoint = socket.endpoint();
        let left = |conn| endpoint.messages_left(conn, Channel::Messages as u8);
        self.hub.conns().filter_map(left).any(|n| n < FEW_LEFT)
    }

    async fn act(&mut self) -> io::Result<()> {
        while let Some(action) = self.hub.action() {
            match action {
                Action::Send(conn, channel, message) => {
                    // A lone message leaves quickest when sent directly.
                    let alone = !self.unflushed && !self.hub.has_actions();
                    self.send(conn, channel, &message, alone).await?;
                }
                Action::Close(conn, code) => {
                    self.flush().await?;
                    if let Some(socket) = &mut self.socket {
                        socket.close(conn, code).await?;
                    }
                }
                Action::Dial => {
                    self.socket = None;
                    self.unflushed = false;
                    self.dialing = self.target.as_ref().map(Target::dial);
                }
                Action::Stop(reason) => {
                    self.dialing = None;
                    self.stopped = Some(reason);
                }
                Action::Admit(..) | Action::Widen(..) | Action::Look(..) => self.set(action),
            }
        }
        self.flush().await?;
        self.hold_messages();
        Ok(())
    }
    /// Like `act`, for a caller that must not wait: a few small messages go out, and the rest
    /// is left to the task. False if there is any.
    fn act_here(&mut self) -> bool {
        if !self.hub.little_to_send() {
            return false;
        }
        while let Some(action) = self.hub.quick_action() {
            let Action::Send(conn, channel, message) = action else {
                self.set(action);
                continue;
            };
            let Some(socket) = &mut self.socket else {
                continue;
            };
            let result = match !self.unflushed && !self.hub.has_actions() {
                true => socket.try_send(conn, channel as u8, &message),
                false => socket.queue(conn, channel as u8, &message).map(|()| false),
            };
            self.unflushed |= matches!(result, Ok(false));
            self.added += message.len();
            if self.added > UNSEEN {
                self.full |= self.on_the_way(conn) > A_LITTLE;
            }
            if let Err(e) = result
                && self.refused(conn, channel, e).is_err()
            {
                return false;
            }
        }
        if self.unflushed
            && let Some(socket) = &mut self.socket
        {
            self.unflushed = !socket.try_flush();
        }
        self.hold_messages();
        !self.unflushed && !self.hub.has_actions()
    }
    /// The actions that send nothing by themselves.
    fn set(&mut self, action: Action) {
        let Some(socket) = &mut self.socket else {
            if let Action::Look(conn, attempt) = action {
                self.hub.looked(conn, attempt, None);
            }
            return;
        };
        let endpoint = socket.endpoint();
        match action {
            Action::Admit(key, true) => endpoint.allow(key),
            Action::Admit(key, false) => endpoint.revoke(&key),
            Action::Widen(conn, channel, segments) => {
                endpoint.set_window(conn, channel as u8, segments);
            }
            Action::Look(conn, attempt) => {
                let from = endpoint.address(conn);
                self.hub.looked(conn, attempt, from);
            }
            _ => {}
        }
    }

    /// Hand a message to the engine: at once, or queued until the next `flush`.
    async fn send(
        &mut self,
        conn: ConnId,
        channel: Channel,
        message: &[u8],
        now: bool,
    ) -> io::Result<()> {
        let Some(socket) = &mut self.socket else {
            return Ok(());
        };
        let result = match now {
            true => socket.send(conn, channel as u8, message).await,
            false => {
                self.unflushed = true;
                socket.queue(conn, channel as u8, message)
            }
        };
        result.or_else(|e| self.refused(conn, channel, e))
    }
    /// The engine did not take a message, or the socket failed, which is returned.
    fn refused(&mut self, conn: ConnId, channel: Channel, e: io::Error) -> io::Result<()> {
        let inner = e.get_ref().and_then(|e| e.downcast_ref::<SendError>());
        match inner.copied() {
            Some(error) => {
                self.hub.refused(conn, channel, error);
                Ok(())
            }
            None => Err(e),
        }
    }

    async fn flush(&mut self) -> io::Result<()> {
        if std::mem::take(&mut self.unflushed)
            && let Some(socket) = &mut self.socket
        {
            match std::mem::take(&mut self.behind) {
                true => socket.flush_all().await?,
                false => socket.flush().await?,
            }
        }
        Ok(())
    }
}

/// What the task works with, and callers that find it idle, see `Line`.
pub(crate) struct Core {
    driver: Driver,
    commands: mpsc::Receiver<Command>,
    inbox: Arc<Inbox>,
    /// When the task wakes by itself at the latest.
    armed: Instant,
    /// The last turn found something, gave way, and only wants to know whether there is more.
    again: bool,
    /// How often callers did it themselves since the task looked at the network.
    here: usize,
    /// `Inbox::changed` has to be rung.
    news: bool,
}
impl Core {
    /// Whether a caller may do what it wants itself.
    pub fn idle(&self) -> bool {
        let d = &self.driver;
        self.here < HERE
            && self.commands.is_empty()
            && !d.unflushed
            && !d.full
            && !d.hub.has_actions()
            // What a busy server sends to one peer shares datagrams if it is collected.
            && !d.load.still_busy()
    }
    pub fn hub(&mut self) -> &mut Hub {
        &mut self.driver.hub
    }
    /// Send and hand over what a caller made happen, without waiting. False if the task has
    /// to do the rest, or to wake earlier than it is going to.
    pub fn finish_here(&mut self) -> bool {
        self.here += 1;
        self.driver.wake = self.driver.hub.tick(Instant::now());
        let sent = self.driver.act_here();
        self.news |= self.driver.deliver(&self.inbox);
        let until = self.driver.wait().map(|(_, until)| until);
        sent && !self.driver.hub.has_actions() && until.is_some_and(|until| until >= self.armed)
    }
    /// Whom to tell of news, once the lock is free: who is woken often wants it at once.
    pub fn news(&mut self) -> Option<Arc<Inbox>> {
        std::mem::take(&mut self.news).then(|| self.inbox.clone())
    }

    /// Let the application run, and answer it as long as it goes on asking. It often does one
    /// thing after another, such as answering calls, and waits for each. With one a turn, a
    /// busy server got to fewer calls than came in.
    async fn attend(&mut self) {
        let driver = &mut self.driver;
        let (since, before) = (Instant::now(), driver.hub.waiting_to_go());
        loop {
            // At once, for a caller does not want the lock of a busy server.
            if driver.deliver(&self.inbox) || std::mem::take(&mut self.news) {
                self.inbox.changed.notify_one();
            }
            yield_now().await;
            let enough = since.elapsed() >= ATTENTION || driver.hub.much_to_send(before);
            if enough || self.commands.is_empty() {
                break;
            }
            driver.answer(&mut self.commands);
        }
    }

    /// Do all there is to do. True if there is more already.
    async fn turn(&mut self, dialed: Option<Dialed>, line: &Line) -> io::Result<bool> {
        let driver = &mut self.driver;
        (self.here, driver.added) = (0, 0);
        let behind = self.inbox.lock().losses > 0;
        driver.hub.hold(behind);
        let again = std::mem::take(&mut self.again) && dialed.is_none();
        if let Some(result) = dialed {
            driver.dialed(result);
        }
        let found = driver.receive().await?;
        let nothing = again
            && matches!(found, Found::Nothing)
            && self.commands.is_empty()
            && !driver.unflushed
            && !driver.hub.has_actions()
            && driver.wake.is_none_or(|wake| wake > Instant::now());
        if nothing {
            // The last turn has done the rest. A request that comes now wakes the task.
            self.news |= driver.deliver(&self.inbox);
            return Ok(driver.hub.has_actions());
        }
        // Whoever was just answered may have the next question.
        line.leaving.store(!driver.load.busy, Ordering::Release);
        match driver.role {
            Role::Server => {
                driver.answer(&mut self.commands);
                if driver.load.busy {
                    self.attend().await;
                }
            }
            // It looks at the congestion of its session between two requests.
            Role::Client => {
                for _ in 0..IN_A_ROW {
                    let Ok(command) = self.commands.try_recv() else {
                        break;
                    };
                    command(&mut driver.hub);
                    // Before the next, so that what the application just left is not
                    // handed to it.
                    self.news |= driver.deliver(&self.inbox);
                    driver.act().await?;
                    // Others on the thread wait too. One of the requests may be a large
                    // part of a pipe, and calls came late behind a row of them.
                    if Instant::now() >= driver.next {
                        break;
                    }
                }
            }
        }
        let driver = &mut self.driver;
        // With what became due.
        driver.due().await?;
        self.news |= driver.deliver(&self.inbox);
        if driver.full {
            driver.full = driver.queued() > A_LITTLE;
        }
        let more = match found {
            // The application comes first, and then the next turn looks.
            Found::Some if driver.gives_way() => {
                self.again = true;
                true
            }
            // If nothing is left, the system wakes us for the next.
            Found::Some => driver.receive_more()?,
            _ => false,
        };
        Ok(more || driver.hub.has_actions() || !self.commands.is_empty())
    }

    /// The application has let go of the node. What it sent before still counts.
    async fn wind_up(&mut self) {
        let driver = &mut self.driver;
        let _ = timeout(FLUSH, async {
            while driver.queued() > 0 && driver.step().await.is_ok() {
                driver.hub.take_caused();
            }
        })
        .await;
        driver.hub.disconnect_all();
        let _ = timeout(FAREWELL, async {
            while driver.hub.sessions() > 0 && driver.step().await.is_ok() {
                driver.hub.take_caused();
            }
        })
        .await;
    }
}

/// Empties the line when the task ends, also if its runtime is shut down: the handles that
/// are left must not keep the socket.
struct Owner(Arc<Line>);
impl Drop for Owner {
    fn drop(&mut self) {
        self.0.end();
    }
}

/// The task of a node. It ends when `gone` does, or with the node's last session.
async fn run(line: Arc<Line>, mut gone: oneshot::Receiver<()>, inbox: Arc<Inbox>) {
    let owner = Owner(line.clone());
    let mut alarm = pin!(sleep_until(Instant::now().into()));
    let (mut dialing, mut dialed): (Option<Dialing>, _) = (None, None);
    let mut last = Instant::now();
    // Until when it need not give way again.
    let mut gave_way = None;
    let error = loop {
        let mut guard = line.core.lock().await;
        let Some(core) = guard.as_mut() else {
            break Error::Closed;
        };
        if !matches!(gone.try_recv(), Err(TryRecvError::Empty)) {
            let core = guard.take();
            drop(guard);
            if let Some(mut core) = core {
                core.wind_up().await;
            }
            break Error::Closed;
        }
        if let Some(next) = gave_way.take() {
            core.driver.next = next;
        }
        let more = match core.turn(dialed.take(), &line).await {
            Ok(more) => more,
            Err(e) => break e.into(),
        };
        if let Some(reason) = core.driver.stopped {
            break Error::Ended(reason);
        }
        if let Some(next) = core.driver.dialing.take() {
            dialing = Some(next);
        }
        // A busy server and a client with a large pipe always find something to read, so the
        // runtime would take this task off its thread only after many turns. An application
        // that shares the thread waits all that time, and so does every call.
        let now = Instant::now();
        let driver = &mut core.driver;
        if now - last >= REST {
            driver.next = now + REST;
        }
        last = now;
        driver.restless = now >= driver.next;
        let give_way = driver.gives_way();
        let news = core.news();
        let wait = core.driver.wait().filter(|_| !more);
        let Some((socket, until)) = wait else {
            line.release(guard, news);
            if give_way {
                yield_now().await;
                gave_way = Some(Instant::now() + TURN);
            }
            continue;
        };
        // Waking too early is harmless, so avoid touching the timer.
        if alarm.is_elapsed() || alarm.deadline() > until.into() {
            alarm.as_mut().reset(until.into());
        }
        core.armed = alarm.deadline().into();
        line.release(guard, news);
        if give_way {
            yield_now().await;
            gave_way = Some(Instant::now() + TURN);
        }
        let readable = async {
            match &socket {
                Some(socket) => socket.readable().await,
                None => std::future::pending().await,
            }
        };
        let dial = async {
            match &mut dialing {
                Some(dialing) => dialing.await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            result = readable => if let Err(e) = result {
                break e.into();
            },
            () = line.work.notified() => {}
            () = &mut alarm => {}
            () = inbox.caught_up.notified() => {}
            result = dial => dialed = Some(result),
            _ = &mut gone => {}
        }
        if dialed.is_some() {
            dialing = None;
        }
    };
    // Nothing of the node is left when the application hears of its end.
    drop(owner);
    inbox.end(error);
}

/// Tell the hub what the engine says.
fn hear(hub: &mut Hub, last_end: &mut Option<Reason>, event: Engine<'_>) {
    let now = Instant::now();
    match event {
        Engine::Connected { conn, peer } => hub.connected(now, conn, peer),
        Engine::Message {
            conn,
            channel,
            payload,
        } => hub.message(now, conn, channel, payload),
        Engine::Closed { conn, reason } => {
            *last_end = Some(hub.closed(now, conn, reason));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{FrameKind, JoinRequest, Quality, StreamKind, rooms::RoomError, state::StateError};

    #[track_caller]
    fn soon<T>(f: impl Future<Output = T>) -> impl Future<Output = T> {
        let at = std::panic::Location::caller();
        async move {
            let result = timeout(Duration::from_secs(20), f).await;
            result.unwrap_or_else(|_| panic!("stuck at {at}"))
        }
    }
    async fn pair() -> (Node, Node, PublicKey) {
        let (s, c) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let (server_key, client_key) = (s.public(), c.public());
        let limits = Limits::default();
        let local = "127.0.0.1:0".parse().unwrap();
        let server = Node::listen(local, s, [client_key], limits).await.unwrap();
        let client = Node::connect(server.local_addr(), server_key, c, limits);
        (server, soon(client).await.unwrap(), client_key)
    }

    /// Calls beside a large pipe, with a single thread for each node:
    /// `cargo test --release -p velark-kit report_calls_beside -- --ignored --nocapture`
    #[test]
    #[ignore = "a measurement"]
    fn report_calls_beside_a_large_pipe() {
        let one = || {
            let mut builder = tokio::runtime::Builder::new_multi_thread();
            builder.worker_threads(1).enable_all().build().unwrap()
        };
        let (at_server, at_client) = (one(), one());
        let (s, c) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let (server_key, client_key) = (s.public(), c.public());
        let limits = Limits::default();
        let local = "127.0.0.1:0".parse().unwrap();
        let listen = Node::listen(local, s, [client_key], limits);
        let mut server = at_server.block_on(listen).unwrap();
        let connect = Node::connect(server.local_addr(), server_key, c, limits);
        let mut client = at_client.block_on(connect).unwrap();
        at_server.spawn(async move {
            while let Ok(event) = server.next().await {
                match event {
                    Event::Pipe(offer) => {
                        let mut reader = offer.accept().unwrap();
                        tokio::spawn(async move { while let Ok(Some(_)) = reader.read().await {} });
                    }
                    Event::Call(call) => call.answer(b"").await.unwrap(),
                    _ => {}
                }
            }
        });
        let opening = client.open_pipe(b"");
        const SIZE: usize = 400 << 20;
        let done = at_client.spawn(async move {
            let (mut pipe, part) = (opening.await.unwrap(), vec![7; 64 * 1024]);
            let begun = Instant::now();
            for _ in 0..SIZE / part.len() {
                pipe.write(&part).await.unwrap();
            }
            pipe.finish().await.unwrap();
            begun.elapsed()
        });
        let times = at_client.spawn(async move {
            let mut times = vec![];
            while !done.is_finished() {
                let begun = Instant::now();
                let call = client.call(1, b"", Duration::from_secs(5));
                tokio::pin!(call);
                loop {
                    tokio::select! {
                        answer = &mut call => break drop(answer.unwrap()),
                        event = client.next() => drop(event.unwrap()),
                    }
                }
                times.push(begun.elapsed());
            }
            (times, done.await.unwrap())
        });
        let (mut times, took) = at_client.block_on(times).unwrap();
        times.sort_unstable();
        let at = |percent: usize| times[(times.len() - 1) * percent / 100];
        println!(
            "{:.0} MB/s, {} calls: median {:?}, p99 {:?}, longest {:?}",
            SIZE as f64 / 1e6 / took.as_secs_f64(),
            times.len(),
            at(50),
            at(99),
            at(100)
        );
    }

    /// Reads of the socket beyond the first in a turn, by all servers of this process.
    pub(super) static GATHERED: std::sync::atomic::AtomicUsize =
        std::sync::atomic::AtomicUsize::new(0);

    #[tokio::test]
    async fn a_client_waits_with_tiny_messages_while_the_server_stands_still() {
        const ALL: u32 = 20_000;
        let (host, guest) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let (server_key, client_key) = (host.public(), guest.public());
        let (tell, told) = tokio::sync::oneshot::channel();
        // On a thread of its own, which can be held up.
        let serve = async move {
            let local = "127.0.0.1:0".parse().unwrap();
            let limits = Limits::default();
            let mut server = Node::listen(local, host, [client_key], limits)
                .await
                .unwrap();
            tell.send(server.local_addr()).unwrap();
            let_in(&mut server).await;
            let mut next = 0;
            while next < ALL {
                match server.next().await.unwrap() {
                    Event::Message { body, .. } => {
                        if next == 0 {
                            std::thread::sleep(Duration::from_millis(300));
                        }
                        assert_eq!(body[..], next.to_be_bytes());
                        next += 1;
                    }
                    Event::Disconnected { reason, .. } => panic!("{reason:?} after {next}"),
                    _ => {}
                }
            }
        };
        let server = std::thread::spawn(move || {
            let mut runtime = tokio::runtime::Builder::new_current_thread();
            runtime.enable_all().build().unwrap().block_on(soon(serve));
        });
        let addr = told.await.unwrap();
        let client = Node::connect(addr, server_key, guest, Limits::default());
        let client = soon(client).await.unwrap();
        let room = soon(client.join("a", b"")).await.unwrap();
        soon(async {
            for n in 0..ALL {
                room.send(&n.to_be_bytes()).await.unwrap();
            }
        })
        .await;
        // The last ones are still on the way.
        while !server.is_finished() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        server.join().unwrap();
    }

    #[tokio::test]
    async fn a_server_that_cannot_read_all_sends_all() {
        let limits = Limits::default();
        let local = "127.0.0.1:0".parse().unwrap();
        let config = config(Role::Server, Identity::generate().unwrap(), &limits);
        let socket = AsyncSocket::listen(local, config).await.unwrap();
        let at = socket.local_addr().unwrap();
        let mut driver = Driver::new(Role::Server, socket, Hub::new(Role::Server, &limits));
        driver.load.always = true;
        let stranger = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        // Garbage.
        for _ in 0..4 {
            stranger.send_to(&[7; 100], at).unwrap();
        }
        soon(async {
            while !driver.unflushed {
                tokio::time::sleep(Duration::from_millis(1)).await;
                driver.reads = 1;
                driver.gather().unwrap();
            }
        })
        .await;
        assert!(driver.behind);
        driver.flush().await.unwrap();
        assert!(!driver.behind);
        // Nor does it do so once nothing is left.
        driver.gather().unwrap();
        assert!(!driver.behind);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_flooded_server_loses_nothing_and_keeps_the_order() {
        const CLIENTS: usize = 6;
        const EACH: u32 = 3000;
        let ids: Vec<_> = (0..CLIENTS)
            .map(|_| Identity::generate().unwrap())
            .collect();
        let keys: Vec<_> = ids.iter().map(Identity::public).collect();
        let (host, limits) = (Identity::generate().unwrap(), Limits::default());
        let key = host.public();
        let local = "127.0.0.1:0".parse().unwrap();
        let mut config = config(Role::Server, host, &limits);
        config.allowed_peers.extend(keys);
        let socket = AsyncSocket::listen(local, config).await.unwrap();
        let mut driver = Driver::new(Role::Server, socket, Hub::new(Role::Server, &limits));
        driver.load.always = true;
        let mut server = Node::run(driver, Inbox::new(Role::Server)).unwrap();
        let addr = server.local_addr();
        tokio::spawn(async move {
            loop {
                match server.next().await.unwrap() {
                    Event::JoinRequest(ask) => drop(ask.accept().await.unwrap()),
                    Event::Message { room, from, body } => {
                        room.send_to(from, &body).await.unwrap();
                    }
                    _ => {}
                }
            }
        });
        let before = GATHERED.load(std::sync::atomic::Ordering::Relaxed);
        let mut all = tokio::task::JoinSet::new();
        for id in ids {
            all.spawn(async move {
                let mut client = Node::connect(addr, key, id, Limits::default())
                    .await
                    .unwrap();
                let room = client.join("a", b"").await.unwrap();
                let send = async {
                    for n in 0..EACH {
                        room.send(&n.to_be_bytes()).await.unwrap();
                    }
                };
                let hear = async {
                    let mut next = 0;
                    while next < EACH {
                        if let Event::Message { body, .. } = client.next().await.unwrap() {
                            assert_eq!(body[..], next.to_be_bytes());
                            next += 1;
                        }
                    }
                };
                tokio::join!(send, hear);
            });
        }
        soon(async { while all.join_next().await.transpose().unwrap().is_some() {} }).await;
        let gathered = GATHERED.load(std::sync::atomic::Ordering::Relaxed) - before;
        assert!(gathered > 0, "nothing was gathered, so this showed nothing");
    }

    #[tokio::test]
    async fn an_application_gets_much_done_in_one_turn_of_a_busy_server() {
        let limits = Limits::default();
        let local = "127.0.0.1:0".parse().unwrap();
        let channels = vec![velark_native::ChannelConfig::reliable(0)];
        let config = Config::new(Identity::generate().unwrap(), channels);
        let socket = AsyncSocket::listen(local, config).await.unwrap();
        let hub = Hub::new(Role::Server, &limits);
        let mut driver = Driver::new(Role::Server, socket, hub);
        driver.load.busy = true;
        let (handle, commands) = Handle::new();
        let mut core = Core {
            driver,
            commands,
            inbox: Arc::new(Inbox::new(Role::Server)),
            armed: Instant::now(),
            again: false,
            here: 0,
            news: false,
        };
        let line = handle.line();
        // One thing after another, as when it answers calls.
        let asking = tokio::spawn(async move {
            for _ in 0..200 {
                handle.with(|_, _, _| ()).await.unwrap();
            }
        });
        let mut turns = 0;
        while !asking.is_finished() {
            soon(core.turn(None, &line)).await.unwrap();
            turns += 1;
        }
        asking.await.unwrap();
        assert!(turns < 100, "{turns} turns for 200 things");
    }

    #[tokio::test]
    async fn a_server_runs_what_waits_until_there_is_much_to_send() {
        let limits = Limits::default();
        let local = "127.0.0.1:0".parse().unwrap();
        let config = config(Role::Server, Identity::generate().unwrap(), &limits);
        let socket = AsyncSocket::listen(local, config).await.unwrap();
        let hub = Hub::new(Role::Server, &limits);
        let mut driver = Driver::new(Role::Server, socket, hub);
        let (handle, mut commands) = Handle::new();
        let ran = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        for _ in 0..200 {
            let ran = ran.clone();
            let command = handle.try_with(move |_, _, _| {
                ran.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            });
            command.unwrap();
        }
        driver.answer(&mut commands);
        assert_eq!(ran.load(std::sync::atomic::Ordering::Relaxed), 200);
    }

    #[test]
    fn only_many_datagrams_make_a_server_busy() {
        let start = Instant::now();
        let after = |datagrams, passed| {
            let mut load = Load::new(start);
            assert!(!load.busy(start, datagrams), "nothing is known yet");
            load.busy(start + passed, 1)
        };
        assert!(!after(BUSY - 1, WINDOW));
        assert!(after(BUSY, WINDOW));
        assert!(!after(BUSY, WINDOW * 2), "after a pause");
    }

    /// Run `f`, which must not have to wait for anybody.
    fn at_once<T>(f: impl Future<Output = T>) -> T {
        let waker = std::task::Waker::noop();
        match pin!(f).poll(&mut std::task::Context::from_waker(waker)) {
            std::task::Poll::Ready(done) => done,
            std::task::Poll::Pending => panic!("had to wait"),
        }
    }
    /// A client in a room of a server, whose runtimes run only when told to.
    fn two_worlds() -> [(tokio::runtime::Runtime, Node, Room); 2] {
        let build = || {
            let mut builder = tokio::runtime::Builder::new_current_thread();
            builder.enable_all().build().unwrap()
        };
        let (here, there) = (build(), build());
        let (s, c) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let (key, limits) = (s.public(), Limits::default());
        let local = "127.0.0.1:0".parse().unwrap();
        let mut server = here
            .block_on(Node::listen(local, s, [c.public()], limits))
            .unwrap();
        let addr = server.local_addr();
        let client = std::thread::spawn(move || {
            let client = there.block_on(Node::connect(addr, key, c, limits)).unwrap();
            let room = there.block_on(soon(client.join("a", b""))).unwrap();
            (there, client, room)
        });
        let served = here.block_on(let_in(&mut server));
        // The client needs the answer, which leaves without another turn of the runtime.
        [(here, server, served), client.join().unwrap()]
    }

    #[test]
    fn what_a_caller_sends_does_not_wait_for_the_task() {
        let [(here, mut server, served), (there, mut client, room)] = two_worlds();
        // Let both settle: acknowledgements, and the counters of the callers.
        let settle = |runtime: &tokio::runtime::Runtime| {
            runtime.block_on(async { tokio::time::sleep(Duration::from_millis(100)).await });
        };
        for n in 0..100u8 {
            if n % 10 == 0 {
                settle(&there);
                settle(&here);
            }
            // No thread runs the runtime of the client now.
            at_once(room.send(&[n])).unwrap();
            let body = here.block_on(soon(async {
                loop {
                    if let Event::Message { body, .. } = server.next().await.unwrap() {
                        return body;
                    }
                }
            }));
            assert_eq!(body, [n]);
            at_once(served.send(&body)).unwrap();
            let body = there.block_on(soon(async {
                loop {
                    if let Event::Message { body, .. } = client.next().await.unwrap() {
                        return body;
                    }
                }
            }));
            assert_eq!(body, [n]);
        }
    }

    #[tokio::test]
    async fn what_is_left_to_the_task_wakes_it() {
        // Without peers it has no timer that would wake it for something else.
        let local = "127.0.0.1:0".parse().unwrap();
        let me = Identity::generate().unwrap();
        let node = soon(Node::listen(local, me, [], Limits::default()));
        let node = node.await.unwrap();
        for way in 0..3 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let line = node.handle.line();
            // As if another caller were at it.
            let guard = line.core.try_lock().unwrap();
            let (tell, told) = oneshot::channel();
            let handle = node.handle.clone();
            match way {
                0 => assert!(handle.queue(|_, _, _| tell.send(()).unwrap()).await),
                1 => handle.try_with(|_, _, _| tell.send(()).unwrap()).unwrap(),
                _ => drop(tokio::spawn(async move {
                    handle.ask(|_| tell.send(()).unwrap()).await.unwrap();
                })),
            }
            tokio::task::yield_now().await;
            drop(guard);
            soon(told).await.unwrap();
        }
    }

    #[test]
    fn a_reader_of_a_pipe_looks_at_it_on_its_own_thread() {
        let [(here, mut server, _), (there, client, _room)] = two_worlds();
        const BYTES: usize = 3 << 20;
        // A lock taken twice would stop both for ever, so the threads are not waited for.
        let (done, result) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            there.block_on(async {
                let mut pipe = client.open_pipe(b"").await.unwrap();
                pipe.write(&vec![1; BYTES]).await.unwrap();
                pipe.finish().await.unwrap();
            });
        });
        std::thread::spawn(move || {
            let read = here.block_on(async {
                loop {
                    if let Event::Pipe(offer) = server.next().await.unwrap() {
                        let pipe = offer.accept().unwrap();
                        return pipe.read_to_end(BYTES).await.unwrap().len();
                    }
                }
            });
            done.send(read).unwrap();
            // The writer waits for the word that all was read.
            here.block_on(async { tokio::time::sleep(Duration::from_secs(1)).await });
        });
        let read = result.recv_timeout(Duration::from_secs(60));
        assert_eq!(read, Ok(BYTES));
    }

    #[tokio::test]
    async fn an_application_that_only_sends_leaves_time_for_the_network() {
        let (mut server, mut client, _) = pair().await;
        let (room, served) = tokio::join!(soon(client.join("a", b"")), let_in(&mut server));
        let _room = room.unwrap();
        // More than the engine queues, so acknowledgements have to come in between.
        const COUNT: u32 = 4000;
        let send = async {
            for n in 0..COUNT {
                let mut body = n.to_be_bytes().to_vec();
                body.resize(1000, 0);
                served.send(&body).await.unwrap();
            }
        };
        let hear = async {
            let mut next = 0;
            while next < COUNT {
                if let Event::Message { body, .. } = client.next().await.unwrap() {
                    assert_eq!(body[..4], next.to_be_bytes());
                    next += 1;
                }
            }
        };
        soon(async { tokio::join!(send, hear) }).await;
    }

    #[test]
    fn a_handle_does_not_keep_the_socket_of_a_runtime_that_is_gone() {
        let [(here, server, served), (there, client, room)] = two_worlds();
        let addr = server.local_addr();
        assert!(UdpSocket::bind(addr).is_err());
        drop((here, server));
        UdpSocket::bind(addr).unwrap();
        assert_eq!(at_once(served.send(b"x")), Err(RoomError::Closed));
        drop((there, client));
        assert_eq!(at_once(room.send(b"x")), Err(RoomError::Closed));
    }

    #[tokio::test]
    async fn a_join_runs_beside_next() {
        let (mut server, mut client, _) = pair().await;
        // `next` needs the node for itself, so this only compiles if the join does not.
        let joining = client.join("a", b"");
        let (room, heard, _served) = tokio::join!(
            soon(joining),
            soon(async {
                loop {
                    if let Event::Message { body, .. } = client.next().await.unwrap() {
                        return body;
                    }
                }
            }),
            soon(async {
                loop {
                    if let Event::JoinRequest(ask) = server.next().await.unwrap() {
                        let room = ask.accept().await.unwrap();
                        room.send(b"welcome").await.unwrap();
                        return room;
                    }
                }
            })
        );
        room.unwrap();
        assert_eq!(heard, b"welcome");
    }

    #[tokio::test]
    async fn a_room_survives_the_way_through_a_number() {
        let (mut server, client, _) = pair().await;
        let (room, served) = tokio::join!(soon(client.join("a", b"")), let_in(&mut server));
        let (room, served) = (room.unwrap(), served.number());
        let again = client.room(room.number());
        assert_eq!(again.me().await, room.me().await);
        assert_eq!(server.room(served).members().await.unwrap().len(), 1);
        // The same id, and another room or membership.
        assert_eq!(client.room(1 << 40).me().await, Err(RoomError::Gone));
        let other = server.room(served + (1 << 16));
        assert_eq!(other.members().await, Err(RoomError::Gone));
        again.leave().await.unwrap();
        assert_eq!(room.me().await, Err(RoomError::Gone));
    }

    #[tokio::test]
    async fn a_server_learns_at_once_which_member_it_let_in() {
        let (mut server, client, _) = pair().await;
        let asks = tokio::spawn(async move {
            let room = client.join("a", b"").await.unwrap();
            let me = room.me().await.unwrap();
            (client, me)
        });
        let ask = loop {
            if let Event::JoinRequest(ask) = soon(server.next()).await.unwrap() {
                break ask;
            }
        };
        let (room, member) = ask.admit().await.unwrap();
        assert_eq!(room.members().await.unwrap(), [member]);
        assert!(ask.admit().await.is_err(), "let in twice");
        let (_client, me) = soon(asks).await.unwrap();
        assert_eq!(me, member);
    }

    #[tokio::test]
    async fn a_join_request_says_whose_it_is() {
        let (mut server, client, key) = pair().await;
        let asks = tokio::spawn(async move { client.join("a", b"").await });
        let asked = loop {
            if let Event::JoinRequest(ask) = soon(server.next()).await.unwrap() {
                break ask;
            }
        };
        assert_eq!(asked.key(), key);
        asked.accept().await.unwrap();
        soon(asks).await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn two_nodes_meet_and_part() {
        let (mut server, mut client, key) = pair().await;
        let Event::Connected { peer, key: seen } = soon(server.next()).await.unwrap() else {
            panic!("not connected");
        };
        assert_eq!(seen, key);
        let Event::Connected { peer: host, .. } = soon(client.next()).await.unwrap() else {
            panic!("not connected");
        };
        server.disconnect(peer, 42).await.unwrap();
        assert_eq!(
            soon(client.next()).await.unwrap(),
            Event::Disconnected {
                peer: host,
                reason: Reason::Remote(42),
                reconnecting: false,
            }
        );
        assert_eq!(
            soon(server.next()).await.unwrap(),
            Event::Disconnected {
                peer,
                reason: Reason::Local,
                reconnecting: false,
            }
        );
        // A peer that is gone stays gone.
        server.disconnect(peer, 1).await.unwrap();
        soon(client.close()).await;
        soon(server.close()).await;
    }

    #[tokio::test]
    async fn strangers_enter_only_where_they_may() {
        for strangers in [0, 1] {
            let (s, c) = (Identity::generate().unwrap(), Identity::generate().unwrap());
            let (server_key, client_key) = (s.public(), c.public());
            let limits = Limits {
                strangers,
                ..Limits::default()
            };
            let local = "127.0.0.1:0".parse().unwrap();
            let mut server = Node::listen(local, s, [], limits).await.unwrap();
            let client = Node::connect(server.local_addr(), server_key, c, limits);
            let result = soon(client).await;
            assert_eq!(result.is_ok(), strangers == 1);
            if result.is_ok() {
                let event = soon(server.next()).await.unwrap();
                assert!(matches!(event, Event::Connected { key, .. } if key == client_key));
            }
        }
    }

    #[tokio::test]
    async fn dropping_a_node_says_goodbye() {
        let (mut server, client, _) = pair().await;
        assert!(matches!(
            soon(server.next()).await.unwrap(),
            Event::Connected { .. }
        ));
        drop(client);
        let Event::Disconnected { reason, .. } = soon(server.next()).await.unwrap() else {
            panic!("still connected");
        };
        assert_eq!(reason, Reason::Remote(0));
    }

    #[tokio::test]
    async fn a_forgotten_handle_does_not_keep_a_node_alive() {
        let (mut server, client, _) = pair().await;
        let handle = client.handle.clone();
        assert_eq!(handle.ask(|hub| hub.sessions()).await.unwrap(), 1);
        // Not told of a client that is gone before this.
        soon(server.next()).await.unwrap();
        soon(client.close()).await;
        assert!(matches!(handle.ask(|_| ()).await, Err(Error::Closed)));
        let handle = server.handle.clone();
        drop(server);
        soon(async { while handle.ask(|_| ()).await.is_ok() {} }).await;
    }

    #[tokio::test]
    async fn a_client_from_another_time_is_refused() {
        let (s, c) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let (key, limits) = (s.public(), Limits::default());
        let local = "127.0.0.1:0".parse().unwrap();
        let server = Node::listen(local, s, [c.public()], limits).await.unwrap();
        let mut hub = Hub::new(Role::Client, &limits);
        hub.speak(0);
        let addr = server.local_addr();
        let refused = soon(Node::dial(addr, key, c, &limits, hub)).await;
        assert!(matches!(refused, Err(Error::Refused(Reason::Version))));
    }

    #[tokio::test]
    async fn a_node_that_stopped_says_so_every_time() {
        let (mut server, mut client, _) = pair().await;
        for node in [&mut server, &mut client] {
            assert!(soon(node.next()).await.is_ok());
            // As if its task had died.
            node.task.abort();
            for _ in 0..3 {
                assert!(matches!(soon(node.next()).await, Err(Error::Closed)));
            }
        }
        soon(server.close()).await;
        soon(client.close()).await;
    }

    /// A server, two clients of it, and how the server calls them.
    async fn three(limits: Limits) -> (Node, [Node; 2], [PeerId; 2]) {
        let ids = [(); 3].map(|()| Identity::generate().unwrap());
        let keys = ids.each_ref().map(Identity::public);
        let [s, a, b] = ids;
        let local = "127.0.0.1:0".parse().unwrap();
        let listening = Node::listen(local, s, keys[1..].iter().copied(), limits);
        let mut server = listening.await.unwrap();
        let (mut clients, mut peers) = (vec![], vec![]);
        for id in [a, b] {
            let client = Node::connect(server.local_addr(), keys[0], id, limits);
            let mut client = soon(client).await.unwrap();
            soon(client.next()).await.unwrap();
            clients.push(client);
            let Event::Connected { peer, .. } = soon(server.next()).await.unwrap() else {
                panic!("not connected");
            };
            peers.push(peer);
        }
        let Ok(clients) = <[Node; 2]>::try_from(clients) else {
            unreachable!()
        };
        (server, clients, [peers[0], peers[1]])
    }
    async fn introduced(node: &mut Node) -> Introduction {
        match soon(node.next()).await.unwrap() {
            Event::Introduced(introduction) => introduction,
            other => panic!("{other:?}"),
        }
    }

    #[tokio::test]
    async fn two_clients_meet_without_the_server() {
        let limits = Limits::default();
        let (server, [mut a, mut b], [host, guest]) = three(limits).await;
        server.introduce(host, guest).await.unwrap();
        let (to_b, to_a) = (introduced(&mut a).await, introduced(&mut b).await);
        assert!(to_b.hosts() && !to_a.hosts());
        let (key_a, key_b) = (to_a.key(), to_b.key());
        let (at_a, at_b) = tokio::join!(soon(a.meet(to_b, limits)), soon(b.meet(to_a, limits)));
        let (mut at_a, mut at_b) = (at_a.unwrap(), at_b.unwrap());
        // It needs nobody else.
        soon(server.close()).await;
        soon(a.close()).await;
        soon(b.close()).await;
        for (node, other) in [(&mut at_a, key_b), (&mut at_b, key_a)] {
            let event = soon(node.next()).await.unwrap();
            assert!(matches!(event, Event::Connected { key, .. } if key == other));
        }
        let call = at_b.call(7, b"hello", Duration::from_secs(5));
        let answer = async {
            let Event::Call(call) = soon(at_a.next()).await.unwrap() else {
                panic!("no call");
            };
            assert_eq!(call.body(), b"hello");
            call.answer(b"you").await.unwrap();
        };
        let (reply, ()) = tokio::join!(soon(call), answer);
        assert_eq!(reply.unwrap(), b"you");
        // The other end learns that it is over, and does not dial into nothing.
        soon(at_a.close()).await;
        let event = soon(at_b.next()).await.unwrap();
        assert!(matches!(
            event,
            Event::Disconnected {
                reconnecting: false,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn who_is_refused_need_not_wait() {
        let limits = Limits::default();
        let (server, [mut a, mut b], [host, guest]) = three(limits).await;
        server.introduce(host, guest).await.unwrap();
        let (to_b, to_a) = (introduced(&mut a).await, introduced(&mut b).await);
        let again = to_b.clone();
        let start = Instant::now();
        let meeting = a.meet(to_b, limits);
        let (met, ()) = tokio::join!(soon(meeting), async { to_a.refuse() });
        assert!(matches!(met, Err(MeetError::Declined)));
        assert!(start.elapsed() < Duration::from_secs(10));
        // It is over, so the same one leads nowhere.
        let met = soon(a.meet(again, limits)).await;
        assert!(matches!(met, Err(MeetError::Declined)));
        // The sessions with the server are as before, once it has heard that the one for the
        // attempt is over.
        let as_before = async {
            while server.handle.ask(|hub| hub.sessions()).await.unwrap() != 2 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        soon(as_before).await;
    }

    #[tokio::test]
    async fn introductions_need_a_server_and_room_for_a_session() {
        let limits = Limits::default();
        let (server, [a, _b], [host, guest]) = three(limits).await;
        let closed = a.introduce(host, guest).await;
        assert_eq!(closed, Err(IntroduceError::Closed));
        let gone = server.introduce(host, PeerId(99)).await;
        assert_eq!(gone, Err(IntroduceError::Gone));
        let limits = Limits {
            sessions_per_key: 1,
            ..limits
        };
        let (server, _clients, [host, guest]) = three(limits).await;
        // Another session would end the one that they have.
        let busy = server.introduce(host, guest).await;
        assert_eq!(busy, Err(IntroduceError::Busy));
    }

    fn waiting() -> Waiting {
        Waiting::new(Role::Server)
    }
    fn message(peer: u64, bytes: usize) -> (Option<PeerId>, Event) {
        let said = Event::Message {
            room: Room {
                id: RoomId(1),
                handle: Handle::new().0,
            },
            from: crate::part::MemberId(1),
            body: vec![0; bytes],
        };
        (Some(PeerId(peer)), said)
    }
    /// The counters say what is really there.
    #[track_caller]
    fn check(w: &Waiting) {
        let sum = |f: &dyn Fn(&&Queued) -> bool| -> usize {
            w.events.iter().filter(|q| f(q)).map(|q| q.bytes).sum()
        };
        assert_eq!(w.bytes, sum(&|_| true));
        for (&peer, &share) in &w.by_peer {
            assert_eq!(share, sum(&|q| q.cause == Some(peer)));
            assert!(share > 0);
        }
        let frame = |q: &&Queued| matches!(q.event, Event::Stream { .. });
        assert_eq!(w.frames, w.events.iter().filter(frame).count());
        for (&peer, &count) in &w.frames_by_peer {
            let its = |q: &&Queued| frame(q) && q.cause == Some(peer);
            assert_eq!(count, w.events.iter().filter(its).count());
            assert!(count > 0);
        }
    }

    #[test]
    fn old_frames_make_way_for_new_ones() {
        let mut waiting = Waiting::new(Role::Client);
        let room = Room {
            id: RoomId(1),
            handle: Handle::new().0,
        };
        let frame = |number| Event::Stream {
            room: room.clone(),
            from: crate::part::MemberId(1),
            stream: crate::streams::StreamId(1),
            kind: crate::streams::StreamKind::Voice,
            frame: crate::jitter::Frame {
                number,
                captured_at: Duration::ZERO,
                data: vec![],
            },
        };
        // Other events do not take the place of frames.
        for _ in 0..1000 {
            let (cause, event) = message(1, 1);
            waiting.push(cause, event);
        }
        for i in 0..10_000 {
            waiting.push(None, frame(i));
        }
        check(&waiting);
        assert_eq!(waiting.events.len(), 1000 + FRAMES_WAITING);
        assert_eq!(waiting.events.back().map(|q| &q.event), Some(&frame(9999)));

        // On a server one that floods takes nothing from the others.
        let mut waiting = Waiting::new(Role::Server);
        for i in 0..10_000 {
            waiting.push(Some(PeerId(1)), frame(i));
            if i % 1000 == 0 {
                waiting.push(Some(PeerId(2)), frame(i));
            }
        }
        check(&waiting);
        let of = |w: &Waiting, p| {
            w.events
                .iter()
                .filter(|q| q.cause == Some(PeerId(p)))
                .count()
        };
        assert_eq!((of(&waiting, 1), of(&waiting, 2)), (FRAMES_BY_PEER, 10));
        assert_eq!(waiting.events.back().map(|q| &q.event), Some(&frame(9999)));
        // And all together cannot fill the memory.
        for peer in 0..1000 {
            for i in 0..100 {
                waiting.push(Some(PeerId(peer)), frame(i));
            }
        }
        check(&waiting);
        assert_eq!(waiting.frames, FRAMES_ON_SERVER);
        while waiting.pop().is_some() {}
        check(&waiting);
        assert!(waiting.frames_by_peer.is_empty());
    }

    #[test]
    fn peers_that_come_and_go_unseen_take_no_memory() {
        let mut waiting = waiting();
        for i in 0..1000 {
            let peer = PeerId(i);
            waiting.push(Some(peer), Event::Connected { peer, key: [0; 32] });
            let (cause, event) = message(i, 1000);
            waiting.push(cause, event);
            let reason = Reason::Lost;
            waiting.push(
                Some(peer),
                Event::Disconnected {
                    peer,
                    reason,
                    reconnecting: false,
                },
            );
        }
        check(&waiting);
        assert!(waiting.events.is_empty() && waiting.unseen.is_empty());
        let (peer, reason) = (PeerId(1), Reason::Lost);
        waiting.push(
            Some(peer),
            Event::Disconnected {
                peer,
                reason,
                reconnecting: false,
            },
        );
        assert_eq!(waiting.events.len(), 1);
        // One that was seen keeps what it said.
        let peer = PeerId(2);
        waiting.push(Some(peer), Event::Connected { peer, key: [0; 32] });
        while waiting.pop().is_some() {}
        let (cause, event) = message(2, 10);
        waiting.push(cause, event);
        waiting.push(
            Some(peer),
            Event::Disconnected {
                peer,
                reason,
                reconnecting: false,
            },
        );
        assert_eq!(waiting.events.len(), 2);
        while waiting.pop().is_some() {}
        check(&waiting);
        assert!(waiting.by_peer.is_empty());
    }

    #[test]
    fn a_peer_fills_its_own_share_and_no_other() {
        let mut waiting = waiting();
        let mut pushed = 0;
        loop {
            let (cause, event) = message(1, 60_000);
            pushed += 1;
            if waiting.push(cause, event).is_some() {
                break;
            }
        }
        assert_eq!(pushed, MOST_BY_PEER / 60_000 + 1);
        let (cause, event) = message(2, 60_000);
        assert_eq!(waiting.push(cause, event), None);
        // Small events are not free.
        let small = (0..1_000_000).position(|_| {
            let (cause, event) = message(3, 0);
            waiting.push(cause, event).is_some()
        });
        assert!(small.is_some());
        check(&waiting);
        // Once the application has caught up, there is room again.
        while waiting.pop().is_some() {}
        let (cause, event) = message(1, 60_000);
        assert_eq!(waiting.push(cause, event), None);
        check(&waiting);
    }

    #[tokio::test]
    async fn a_client_that_floods_a_busy_application_has_to_go() {
        let (server_key, client_key) =
            (Identity::generate().unwrap(), Identity::generate().unwrap());
        let to = server_key.public();
        let local = (Ipv4Addr::LOCALHOST, 0).into();
        let keys = [client_key.public()];
        let listening = Node::listen(local, server_key, keys, Limits::default());
        let mut server = soon(listening).await.unwrap();
        let connecting = Node::connect(server.local_addr(), to, client_key, Limits::default());
        let mut client = soon(connecting).await.unwrap();
        let (room, ()) = tokio::join!(soon(client.join("a", b"")), async {
            loop {
                if let Event::JoinRequest(ask) = soon(server.next()).await.unwrap() {
                    ask.accept().await.unwrap();
                    return;
                }
            }
        });
        let room = room.unwrap();
        // The server does not ask for events any more.
        soon(async {
            while room.send(&[7; 60_000]).await.is_ok() {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await;
        let reason = soon(async {
            loop {
                if let Event::Disconnected { reason, .. } = client.next().await.unwrap() {
                    return reason;
                }
            }
        });
        assert_eq!(reason.await, Reason::Slow);
        let held = server.inbox.lock().bytes;
        assert!(held < MOST_BY_PEER + (1 << 20), "{held}");
    }

    #[test]
    fn a_quiet_client_is_not_disconnected_for_what_others_queued() {
        let mut waiting = waiting();
        let mut gone = vec![];
        // Peers that each stay below their own share, but together hold far too much.
        for peer in 0..3 * (MOST_WAITING / MOST_BY_PEER) as u64 {
            for _ in 0..MOST_BY_PEER / 60_200 {
                let (cause, event) = message(peer, 60_000);
                gone.extend(waiting.push(cause, event));
                assert!(waiting.bytes <= MOST_WAITING);
            }
        }
        assert!(!gone.is_empty());
        let (cause, event) = message(1_000, 1);
        assert_ne!(waiting.push(cause, event), cause);
        check(&waiting);
    }

    #[tokio::test]
    async fn one_address_gets_only_its_share_of_the_strangers() {
        let key = Identity::generate().unwrap();
        let server_key = key.public();
        let limits = Limits {
            strangers: 20,
            strangers_per_address: 10,
            ..Limits::default()
        };
        let local = "127.0.0.1:0".parse().unwrap();
        let server = Node::listen(local, key, [], limits).await.unwrap();
        let mut inside = vec![];
        for _ in 0..10 {
            let id = Identity::generate().unwrap();
            let dial = Node::connect(server.local_addr(), server_key, id, limits);
            inside.push(soon(dial).await.unwrap());
        }
        let id = Identity::generate().unwrap();
        let eleventh = Node::connect(server.local_addr(), server_key, id, limits);
        assert!(soon(eleventh).await.is_err());
    }

    #[test]
    fn a_silly_idle_timeout_is_brought_into_range() {
        let of = |idle| {
            let limits = Limits {
                idle_timeout: idle,
                ..Limits::default()
            };
            let config = config(Role::Server, Identity::generate().unwrap(), &limits);
            (config.idle_timeout, config.keepalive.unwrap())
        };
        let s = Duration::from_secs;
        assert_eq!(of(Duration::ZERO), (s(1), s(1) / 3));
        assert_eq!(of(s(15)), (s(15), s(5)));
        assert_eq!(of(Duration::MAX), (s(60), s(5)));
    }

    #[tokio::test]
    async fn a_quiet_session_outlasts_a_short_idle_timeout_on_either_side() {
        let (s, c) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let (server_key, client_key) = (s.public(), c.public());
        let short = Limits {
            idle_timeout: Duration::from_secs(1),
            ..Limits::default()
        };
        let local = "127.0.0.1:0".parse().unwrap();
        // The other side keeps its default, and so probes far too rarely to help.
        for (of_server, of_client) in [(short, Limits::default()), (Limits::default(), short)] {
            let mut server = soon(Node::listen(local, s.clone(), [client_key], of_server))
                .await
                .unwrap();
            let dial = Node::connect(server.local_addr(), server_key, c.clone(), of_client);
            let mut client = soon(dial).await.unwrap();
            for node in [&mut server, &mut client] {
                assert!(matches!(
                    soon(node.next()).await.unwrap(),
                    Event::Connected { .. }
                ));
            }
            let quiet = async { tokio::join!(server.next(), client.next()) };
            let ended = timeout(Duration::from_millis(2500), quiet).await;
            assert!(ended.is_err(), "{ended:?}");
        }
    }

    #[tokio::test]
    async fn a_peer_cannot_claim_a_limit_above_the_channel() {
        let (s, c) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let (key, limits) = (s.public(), Limits::default());
        let local = "127.0.0.1:0".parse().unwrap();
        let mut server = Node::listen(local, s, [c.public()], limits).await.unwrap();
        let mut hub = Hub::new(Role::Client, &limits);
        hub.boast(u32::MAX);
        let addr = server.local_addr();
        let client = soon(Node::dial(addr, key, c, &limits, hub)).await.unwrap();
        let (room, _mine) = tokio::join!(
            async {
                loop {
                    if let Event::JoinRequest(ask) = soon(server.next()).await.unwrap() {
                        return ask.accept().await.unwrap();
                    }
                }
            },
            soon(client.join("a", b""))
        );
        let sent = room.send(&[0; 70_000]).await;
        assert_eq!(sent, Err(crate::RoomError::TooLarge));
    }

    async fn let_in(server: &mut Node) -> Room {
        loop {
            if let Event::JoinRequest(ask) = soon(server.next()).await.unwrap() {
                return ask.accept().await.unwrap();
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    // The lock is held on purpose, and nothing here waits for it.
    #[allow(clippy::await_holding_lock)]
    async fn events_of_a_left_room_are_gone_when_leave_returns() {
        let (mut server, client, _) = pair().await;
        let (room, served) = tokio::join!(soon(client.join("a", b"")), let_in(&mut server));
        let room = room.unwrap();
        served.send(b"hello").await.unwrap();
        let waits = || {
            client
                .inbox
                .lock()
                .events
                .iter()
                .any(|q| q.event.room().is_some())
        };
        while !waits() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Holding the inbox stands for a driver that is slow to get to it. `next` on
        // another thread may take it first just as well. A thread of its own holds it, since
        // a worker that waits for it may be the one that keeps the runtime's time.
        let inbox = client.inbox.clone();
        let (held, holds) = oneshot::channel();
        let (returned, has_returned) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let inbox = inbox.lock();
            held.send(()).unwrap();
            // Without an answer, `leave` waits for us as it should.
            let early = has_returned.recv_timeout(Duration::from_secs(1)).is_ok();
            let still = inbox.events.iter().any(|q| q.event.room().is_some());
            assert!(
                !(early && still),
                "leave returned and the events are still there"
            );
        });
        holds.await.unwrap();
        soon(room.leave()).await.unwrap();
        let _ = returned.send(());
        assert!(!waits(), "leave returned and the events are still there");
        holder.join().unwrap();
    }

    /// Take events until one is wanted.
    async fn until(node: &mut Node, wanted: impl Fn(&Event) -> bool) -> Event {
        loop {
            let event = soon(node.next()).await.unwrap();
            if wanted(&event) {
                return event;
            }
        }
    }
    #[test]
    fn nothing_follows_what_was_thrown_away() {
        let mut waiting = waiting();
        waiting.most_by_peer = 100_000;
        let mut push = |peer| {
            let (cause, event) = message(peer, 60_000);
            waiting.push(cause, event)
        };
        assert_eq!((push(1), push(2)), (None, None));
        assert_eq!(push(1), Some(PeerId(1)));
        // Already on its way when the session was given up.
        assert_eq!(push(1), None);
        check(&waiting);
        let from: Vec<_> = waiting.events.iter().map(|q| q.cause).collect();
        assert_eq!(from, [Some(PeerId(2))]);
    }

    #[test]
    fn resynced_is_not_said_once_values_were_thrown_away() {
        let mut waiting = Waiting::new(Role::Client);
        waiting.most_by_peer = 1000;
        let (cause, event) = message(1, 2000);
        assert_eq!(waiting.push(cause, event), cause);
        // It may follow in the same batch.
        let resynced = || Event::Resynced {
            room: Room::test(1),
        };
        assert_eq!(waiting.push(cause, resynced()), None);
        assert!(waiting.events.is_empty());
        // The next session is another matter.
        waiting.push(Some(PeerId(2)), resynced());
        assert_eq!(waiting.events.len(), 1);
        check(&waiting);
    }

    #[tokio::test]
    async fn a_server_that_restarts_on_its_port_is_joined_again() {
        let (identity, c) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let (key, client_key, limits) = (identity.public(), c.public(), Limits::default());
        let local = (Ipv4Addr::LOCALHOST, 0).into();
        let listen = |at| Node::listen(at, identity.clone(), [client_key], limits);
        let mut server = soon(listen(local)).await.unwrap();
        let at = server.local_addr();
        let mut client = soon(Node::connect(at, key, c, limits)).await.unwrap();
        let (room, set) = tokio::join!(soon(client.join("a", b"ticket")), async {
            let room = let_in(&mut server).await;
            room.set(1, b"one").await.unwrap();
            room
        });
        let room = room.unwrap();
        drop(set);
        until(&mut client, |e| matches!(e, Event::State { .. })).await;
        soon(server.close()).await;
        let mut server = soon(listen(at)).await.unwrap();
        // The application is busy, so the client waits with dialing.
        let early = timeout(Duration::from_secs(1), server.next()).await;
        assert!(early.is_err(), "{early:?}");
        let lost = until(&mut client, |e| matches!(e, Event::Disconnected { .. })).await;
        assert!(matches!(
            lost,
            Event::Disconnected {
                reason: Reason::Shutdown,
                ..
            }
        ));
        assert_eq!(client.join("a", b"").await, Err(JoinError::AlreadyJoined));
        assert_eq!(room.send(b"lost").await, Err(RoomError::Gone));
        let calling = client.call(1, b"", Duration::from_secs(1));
        assert_eq!(calling.await, Err(CallError::NotConnected));
        let (rejoined, ()) = tokio::join!(
            until(&mut client, |e| matches!(e, Event::Rejoined { .. })),
            async {
                let new = let_in(&mut server).await;
                new.set(1, b"two").await.unwrap();
            }
        );
        let Event::Rejoined { room: new, was } = rejoined else {
            unreachable!()
        };
        assert_eq!(was, room.number());
        until(&mut client, |e| matches!(e, Event::Resynced { .. })).await;
        assert_eq!(new.get(1).await.unwrap().as_deref(), Some(&b"two"[..]));
        // The id is the same here, and still the old handle is of no use.
        assert_eq!(room.get(1).await, Err(StateError::Gone));
        assert_eq!(room.send(b"old").await, Err(RoomError::Gone));
        assert_eq!(room.set(1, b"x").await, Err(crate::StateError::Gone));
        assert_eq!(room.get(1).await, Err(crate::StateError::Gone));
        let opened = room.open_stream(crate::StreamKind::Voice).await;
        assert_eq!(opened.err(), Some(crate::StreamError::Closed));
        let routed = room.route(new.me().await.unwrap(), crate::Route::Everyone);
        assert_eq!(routed.await, Err(crate::StreamError::Closed));
        // The meter belongs to the new session, and looks four times a second.
        soon(async {
            while client
                .server_quality()
                .await
                .is_none_or(|q| q.round_trip.is_zero())
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        new.send(b"new").await.unwrap();
        until(&mut server, |e| matches!(e, Event::Message { .. })).await;
    }

    /// A server that starts again also counts its rooms from the start. So a room that was
    /// joined again may get the id that another one had, which is still to be joined.
    #[tokio::test]
    async fn rooms_that_had_the_same_id_are_told_apart_when_they_are_joined_again() {
        let (identity, c) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let (key, client_key, limits) = (identity.public(), c.public(), Limits::default());
        let listen = |at| Node::listen(at, identity.clone(), [client_key], limits);
        // The client dials again once its application knows of the loss.
        let lost = |e: &Event| matches!(e, Event::Disconnected { .. });
        /// The requests for "a" and "b", in this order.
        async fn both(server: &mut Node) -> [JoinRequest; 2] {
            let mut asked = vec![];
            while asked.len() < 2 {
                if let Event::JoinRequest(ask) = soon(server.next()).await.unwrap() {
                    asked.push(ask);
                }
            }
            asked.sort_by_key(|ask| ask.room().to_owned());
            asked.try_into().unwrap()
        }
        let mut server = soon(listen((Ipv4Addr::LOCALHOST, 0).into())).await.unwrap();
        let at = server.local_addr();
        let mut client = soon(Node::connect(at, key, c, limits)).await.unwrap();
        let join = async { tokio::join!(client.join("a", b""), client.join("b", b"")) };
        let ((a, b), _) = tokio::join!(soon(join), async {
            let [a, b] = both(&mut server).await;
            (a.accept().await.unwrap(), b.accept().await.unwrap())
        });
        let (a, b) = (a.unwrap(), b.unwrap());

        // Now "b" is the first, and the server goes before it has answered for "a".
        soon(server.close()).await;
        let mut server = soon(listen(at)).await.unwrap();
        until(&mut client, lost).await;
        let [_unanswered, ask] = both(&mut server).await;
        ask.accept().await.unwrap();
        let rejoined = until(&mut client, |e| matches!(e, Event::Rejoined { .. })).await;
        let Event::Rejoined { room: second, was } = rejoined else {
            unreachable!()
        };
        assert_eq!(was, b.number());
        assert_eq!(second.id(), a.id(), "this shows nothing");

        soon(server.close()).await;
        let mut server = soon(listen(at)).await.unwrap();
        until(&mut client, lost).await;
        let asked = both(&mut server).await;
        for (ask, old) in asked.into_iter().zip([a, second]) {
            let new = ask.accept().await.unwrap();
            let rejoined = until(&mut client, |e| matches!(e, Event::Rejoined { .. })).await;
            let Event::Rejoined { room, was } = rejoined else {
                unreachable!()
            };
            assert_eq!((room.id(), was), (new.id(), old.number()));
        }
    }

    /// It used to hear nothing, took itself for lost after the idle timeout, came back and took
    /// the place of the next one, for ever.
    #[tokio::test]
    async fn a_client_that_was_replaced_hears_so_and_stays_away() {
        let limits = Limits {
            sessions_per_key: 2,
            ..Limits::default()
        };
        let (s, secret) = (Identity::generate().unwrap(), [9; 32]);
        let (key, client) = (s.public(), || Identity::from_private(secret));
        let local = (Ipv4Addr::LOCALHOST, 0).into();
        let server = Node::listen(local, s, [client().public()], limits);
        let mut server = soon(server).await.unwrap();
        let at = server.local_addr();
        let ended = |e: &Event| match e {
            Event::Disconnected { peer, reason, .. } => Some((*peer, *reason)),
            _ => None,
        };
        let (mut devices, mut gone) = (vec![], vec![]);
        for _ in 0..3 {
            let device = Node::connect(at, key, client(), limits);
            let mut device = soon(device).await.unwrap();
            until(&mut device, |e| matches!(e, Event::Connected { .. })).await;
            loop {
                match soon(server.next()).await.unwrap() {
                    Event::Connected { .. } => break,
                    e => gone.extend(ended(&e)),
                }
            }
            devices.push(device);
        }
        let told = until(&mut devices[0], |e| matches!(e, Event::Disconnected { .. })).await;
        let Event::Disconnected {
            reason,
            reconnecting,
            ..
        } = told
        else {
            unreachable!()
        };
        assert_eq!((reason, reconnecting), (Reason::Replaced, false));
        let end = soon(devices[0].next()).await;
        assert!(
            matches!(end, Err(Error::Ended(Reason::Replaced))),
            "{end:?}"
        );
        while gone.is_empty() {
            gone.extend(ended(&soon(server.next()).await.unwrap()));
        }
        assert_eq!(gone, [(PeerId(1), Reason::Replaced)]);
        // The others stay.
        let sessions = server.handle.ask(|hub| hub.sessions()).await.unwrap();
        assert_eq!(sessions, 2);
    }

    #[tokio::test]
    async fn a_client_says_when_it_will_not_come_back() {
        let brief = Limits {
            reconnect: Duration::from_millis(600),
            ..Limits::default()
        };
        // The server puts it out, or stops and stays away.
        for stops in [false, true] {
            let (s, c) = (Identity::generate().unwrap(), Identity::generate().unwrap());
            let (key, client_key) = (s.public(), c.public());
            let local = (Ipv4Addr::LOCALHOST, 0).into();
            let server = Node::listen(local, s, [client_key], brief);
            let mut server = soon(server).await.unwrap();
            let client = Node::connect(server.local_addr(), key, c, brief);
            let mut client = soon(client).await.unwrap();
            let met = soon(server.next()).await.unwrap();
            let Event::Connected { peer, .. } = met else {
                panic!("{met:?}");
            };
            soon(client.next()).await.unwrap();
            let expected = if stops {
                soon(server.close()).await;
                Reason::Shutdown
            } else {
                server.disconnect(peer, 5).await.unwrap();
                Reason::Remote(5)
            };
            let event = soon(client.next()).await.unwrap();
            assert!(matches!(event, Event::Disconnected { reason, .. } if reason == expected));
            let over = soon(client.next()).await;
            assert!(
                matches!(over, Err(Error::Ended(reason)) if reason == expected),
                "{over:?}"
            );
            assert!(matches!(soon(client.next()).await, Err(Error::Closed)));
            soon(client.close()).await;
        }
    }

    #[tokio::test]
    async fn without_reconnect_a_node_stays_as_it_was() {
        let (s, c) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let (key, client_key) = (s.public(), c.public());
        let never = Limits {
            reconnect: Duration::ZERO,
            ..Limits::default()
        };
        let local = (Ipv4Addr::LOCALHOST, 0).into();
        let server = Node::listen(local, s, [client_key], never);
        let server = soon(server).await.unwrap();
        let client = Node::connect(server.local_addr(), key, c, never);
        let mut client = soon(client).await.unwrap();
        soon(client.next()).await.unwrap();
        soon(server.close()).await;
        soon(client.next()).await.unwrap();
        let more = timeout(Duration::from_millis(500), client.next()).await;
        assert!(more.is_err(), "{more:?}");
        soon(client.close()).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_busy_client_hears_of_every_key_by_the_time_it_is_resynced() {
        let ids: Vec<_> = (0..3).map(|_| Identity::generate().unwrap()).collect();
        let [s, c, d] = <[Identity; 3]>::try_from(ids).ok().unwrap();
        let (key, limits) = (s.public(), Limits::default());
        let local = (Ipv4Addr::LOCALHOST, 0).into();
        let allowed = [c.public(), d.public()];
        let mut server = soon(Node::listen(local, s, allowed, limits)).await.unwrap();
        let at = server.local_addr();
        let mut client = soon(Node::connect(at, key, c, limits)).await.unwrap();
        let other = soon(Node::connect(at, key, d, limits)).await.unwrap();
        let (mine, set) = tokio::join!(soon(client.join("a", b"")), let_in(&mut server));
        let mine = mine.unwrap();
        // Somebody else keeps the room alive.
        let (_theirs, _) = tokio::join!(soon(other.join("a", b"")), let_in(&mut server));
        let me = mine.me().await.unwrap();
        while timeout(Duration::from_millis(300), client.next())
            .await
            .is_ok()
        {}

        set.set(1, b"new").await.unwrap();
        soon(async {
            while mine.get(1).await.unwrap().is_none() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        // The application of the client is busy, and more arrives than may wait. The limit
        // is lowered from 256 MiB so that the test is quick; nothing else is changed.
        client.inbox.lock().most_by_peer = 100_000;
        for _ in 0..3 {
            let _ = set.send_to(me, &[0; 60_000]).await;
        }
        let lost = |e: &Event| matches!(e, Event::Disconnected { .. });
        until(&mut server, lost).await;

        let (mut told, mut arrived, mut reason) = (None, 0, None);
        let mut back = None;
        soon(async {
            loop {
                tokio::select! {
                    event = client.next() => match event.unwrap() {
                        Event::State { key: 1, value, .. } => told = value,
                        Event::Message { .. } => arrived += 1,
                        Event::Disconnected { reason: why, .. } => reason = Some(why),
                        Event::Rejoined { room, .. } => back = Some(room),
                        Event::Resynced { .. } => break,
                        _ => {}
                    },
                    event = server.next() => {
                        if let Event::JoinRequest(ask) = event.unwrap() {
                            ask.accept().await.unwrap();
                        }
                    }
                }
            }
        })
        .await;
        assert_eq!((reason, arrived), (Some(Reason::Slow), 0));
        let held = back.unwrap().get(1).await.unwrap();
        assert_eq!(held.as_deref(), Some(&b"new"[..]));
        assert_eq!(told, held, "the value is there and was never reported");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn video_and_the_quality_of_the_way_over_real_sockets() {
        let (mut server, mut client, _) = pair().await;
        let (room, _served) = tokio::join!(soon(client.join("a", b"")), let_in(&mut server));
        let camera = room.unwrap().open_stream(StreamKind::Video).await.unwrap();
        assert_eq!(crate::StreamId::from(camera.id().get()), camera.id());
        assert_eq!(camera.next_number(), 0);
        assert!(camera.bitrate() >= Limits::default().video_floor);
        camera
            .push_video(Duration::ZERO, FrameKind::Key, &[0; 1000])
            .unwrap();
        // The counters are looked at four times a second.
        tokio::time::sleep(Duration::from_millis(600)).await;
        let quality = soon(client.server_quality()).await.unwrap();
        assert!(quality.round_trip > Duration::ZERO);
        assert_eq!(camera.next_number(), 1);
        let stats = soon(client.server_stats()).await.unwrap();
        assert!(stats.packets_sent > 0 && stats.smoothed_rtt.is_some());
        // Neither side ended the session over what the other said.
        let ended = |e: &Event| matches!(e, Event::Disconnected { .. });
        for node in [&mut server, &mut client] {
            while let Ok(event) = timeout(Duration::from_millis(100), node.next()).await {
                assert!(!ended(&event.unwrap()));
            }
        }
    }

    #[test]
    fn only_the_newest_quality_of_a_peer_waits() {
        let mut waiting = Waiting::new(Role::Server);
        let said = |peer, loss| {
            let quality = Quality {
                loss,
                ..Quality::default()
            };
            Event::Quality {
                peer: PeerId(peer),
                quality,
            }
        };
        for (peer, loss) in [(1, 1), (2, 2), (1, 3)] {
            waiting.push(None, said(peer, loss));
        }
        assert_eq!(waiting.pop(), Some(said(2, 2)));
        assert_eq!(waiting.pop(), Some(said(1, 3)));
        assert_eq!((waiting.pop(), waiting.bytes), (None, 0));
    }
}
