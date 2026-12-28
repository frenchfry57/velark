//! A node with its own thread, and what the caller only knows by number.
use super::{RawKitEvent, constants::*};
use crate::{Failure, Outcome, constants::*};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    future::Future,
    net::SocketAddr,
    pin::{Pin, pin},
    task::{Context, Poll, Waker},
    time::Duration,
};
use tokio::{
    runtime::{Builder, Runtime},
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::timeout,
};
use velark_kit::{
    Call, CallError, Error, Event, FrameKind, Grade, Hear, Identity, IntroduceError, Introduction,
    JoinError, JoinRequest, Limits, MeetError, MemberId, PeerId, PipeError, PipeOffer, PipeReader,
    PipeWriter, PublicKey, Reason, Room, RoomError, Route, StateError, Stream, StreamError,
    StreamId, StreamKind,
};

/// How long a function that asks the thread of the node waits for it, and how long the peers
/// have to hear that a node stops.
const PATIENCE: Duration = Duration::from_secs(1);
/// Things to do that may wait for the thread.
const JOBS: usize = 1024;
/// As many introductions as one client can be part of at once. Older ones are of no use.
const INTRODUCTIONS: usize = 8;

/// `velark_node_config`
#[derive(Clone)]
pub struct NodeConfig {
    pub(super) identity: Identity,
    pub(super) allowed: Vec<PublicKey>,
    pub(super) limits: Limits,
}

type Job = Pin<Box<dyn Future<Output = ()> + Send>>;
/// Why a node ended, and why its session did if that is what it was.
type End = (Failure, Option<Reason>);

/// The end of something that was asked for earlier.
enum Done {
    Joined(u32, Result<(Room, MemberId), JoinError>),
    Called(u32, Result<Vec<u8>, CallError>),
    Failed(u64, Failure),
}

/// Offers of one peer that wait for an answer. Further ones are refused, or a peer could fill the
/// memory of a program that does not answer. The kit holds four at once, and the others are
/// those that were taken back and of which the program has not heard.
const UNANSWERED: usize = 16;
/// What the caller knows as a pipe.
enum Pipe {
    Offered(PipeOffer),
    Reading(PipeReader),
    /// `short` if the caller had more than there was room for.
    Writing {
        writer: PipeWriter,
        short: bool,
    },
    Finishing(Pin<Box<dyn Future<Output = Result<(), PipeError>> + Send>>),
}
enum News {
    Data(Vec<u8>),
    Writable,
    Ended(Result<(), PipeError>),
}
impl Pipe {
    /// Losing this future loses nothing.
    async fn news(&mut self) -> News {
        match self {
            Self::Offered(offer) => News::Ended(Err(offer.withdrawn().await)),
            Self::Reading(reader) => match reader.read().await {
                Ok(Some(data)) => News::Data(data),
                Ok(None) => News::Ended(Ok(())),
                Err(e) => News::Ended(Err(e)),
            },
            Self::Writing {
                writer,
                short: true,
            } => match writer.writable().await {
                Ok(()) => News::Writable,
                Err(e) => News::Ended(Err(e)),
            },
            Self::Writing { writer, .. } => News::Ended(Err(writer.stopped().await)),
            Self::Finishing(end) => News::Ended(end.await),
        }
    }
}

enum State {
    Dialing(JoinHandle<Result<velark_kit::Node, End>>),
    Up(Box<velark_kit::Node>),
    Over,
}

/// `velark_node`
pub struct Node {
    state: State,
    limits: Limits,
    jobs: mpsc::Sender<Job>,
    done: mpsc::UnboundedSender<Done>,
    finished: mpsc::UnboundedReceiver<Done>,
    asks: HashMap<u32, JoinRequest>,
    calls: HashMap<u32, Call>,
    introductions: BTreeMap<u32, Introduction>,
    streams: HashMap<u32, (u64, Stream)>,
    /// With the peer at the other end.
    pipes: BTreeMap<u32, (u64, Pipe)>,
    /// The pipe that had news last. The one after it is looked at first.
    turn: u32,
    /// Why the node ended. Said after the end of every pipe, which may still hold data.
    ended: Option<End>,
    /// The rooms of a client, by the id that they have in this session.
    rooms: HashMap<u16, u64>,
    /// Those of a session that was lost.
    parked: HashSet<u64>,
    /// Joins without an answer.
    joins: usize,
    /// What the caller must not see before the answer to a join.
    held: Option<Event>,
    last_number: u32,
    /// What the caller may still be reading.
    lent: Lent,
    /// Last, so that everything above goes while it still runs.
    runtime: Runtime,
}
#[derive(Default)]
struct Lent {
    data: Vec<u8>,
    ask: Option<JoinRequest>,
    call: Option<Call>,
}

/// Run `f` until it is done or first has to wait.
fn now<T>(f: impl Future<Output = T>) -> Option<T> {
    match pin!(f).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(done) => Some(done),
        Poll::Pending => None,
    }
}

impl Node {
    fn start() -> Outcome<(Runtime, mpsc::Sender<Job>)> {
        let runtime = Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("velark")
            .enable_all()
            .build()
            .map_err(|_| VELARK_ERROR_SYSTEM)?;
        let (jobs, mut waiting) = mpsc::channel::<Job>(JOBS);
        // One after the other, which keeps the order.
        runtime.spawn(async move {
            while let Some(job) = waiting.recv().await {
                job.await;
            }
        });
        Ok((runtime, jobs))
    }
    fn new(runtime: Runtime, jobs: mpsc::Sender<Job>, state: State, limits: Limits) -> Self {
        let (done, finished) = mpsc::unbounded_channel();
        Self {
            state,
            limits,
            jobs,
            done,
            finished,
            asks: HashMap::new(),
            calls: HashMap::new(),
            introductions: BTreeMap::new(),
            streams: HashMap::new(),
            pipes: BTreeMap::new(),
            turn: 0,
            ended: None,
            rooms: HashMap::new(),
            parked: HashSet::new(),
            joins: 0,
            held: None,
            last_number: 0,
            lent: Lent::default(),
            runtime,
        }
    }
    pub(super) fn listen(local: SocketAddr, config: NodeConfig) -> Outcome<Self> {
        let (runtime, jobs) = Self::start()?;
        let NodeConfig {
            identity,
            allowed,
            limits,
        } = config;
        let node = runtime.block_on(velark_kit::Node::listen(local, identity, allowed, limits));
        let node = node.map_err(|e| ending(&e).0)?;
        Ok(Self::new(runtime, jobs, State::Up(Box::new(node)), limits))
    }
    pub(super) fn connect(remote: SocketAddr, key: PublicKey, config: NodeConfig) -> Outcome<Self> {
        let (runtime, jobs) = Self::start()?;
        let dial = velark_kit::Node::connect(remote, key, config.identity, config.limits);
        let dialing = runtime.spawn(async move { dial.await.map_err(|e| ending(&e)) });
        let state = State::Dialing(dialing);
        Ok(Self::new(runtime, jobs, state, config.limits))
    }
    /// A node for the other client of an introduction, or one that says why there is none.
    pub(super) fn meet(&mut self, request: u32, limits: Option<Limits>) -> Outcome<Self> {
        let limits = limits.unwrap_or(self.limits);
        let (runtime, jobs) = Self::start()?;
        let introduction = self.introductions.remove(&request);
        let introduction = introduction.ok_or(VELARK_ERROR_GONE)?;
        let meeting = self.up()?.meet(introduction, limits);
        let meeting = runtime.spawn(async move { meeting.await.map_err(meet_error) });
        Ok(Self::new(runtime, jobs, State::Dialing(meeting), limits))
    }
    pub(super) fn decline(&mut self, request: u32) -> Outcome {
        let introduction = self.introductions.remove(&request);
        introduction.ok_or(VELARK_ERROR_GONE)?.refuse();
        Ok(())
    }
    pub(super) fn introduce(&self, host: u64, guest: u64) -> Outcome {
        let node = self.up()?;
        let introduced =
            async { timeout(PATIENCE, node.introduce(host.into(), guest.into())).await };
        let introduced = self.runtime.block_on(introduced);
        introduced
            .map_err(|_| VELARK_ERROR_FULL)?
            .map_err(introduce_error)
    }
    /// End all sessions and tell the peers.
    pub(super) fn close(mut self) {
        // These first: they need the node for their goodbye.
        self.streams.clear();
        self.pipes.clear();
        let State::Up(node) = std::mem::replace(&mut self.state, State::Over) else {
            return self.runtime.shutdown_background();
        };
        let (last, reached) = oneshot::channel();
        let marked = self.jobs.try_send(Box::pin(async move {
            let _ = last.send(());
        }));
        self.runtime.block_on(async {
            let _ = timeout(PATIENCE, async {
                // What was queued before still goes out.
                if marked.is_ok() {
                    let _ = reached.await;
                }
                node.close().await;
            })
            .await;
        });
        self.runtime.shutdown_background();
    }

    fn number(&mut self) -> u32 {
        // 0 is never one.
        self.last_number = self.last_number.checked_add(1).unwrap_or(1);
        self.last_number
    }
    fn up(&self) -> Outcome<&velark_kit::Node> {
        match &self.state {
            State::Up(node) => Ok(node),
            State::Dialing(_) => Err(VELARK_ERROR_NOT_CONNECTED),
            State::Over => Err(VELARK_ERROR_GONE),
        }
    }
    fn room(&self, room: u64) -> Outcome<Room> {
        Ok(self.up()?.room(room))
    }
    /// Do it after everything that was queued before, and wait for it. If that takes too long
    /// it is given up.
    fn ask<T: Send + 'static>(
        &self,
        job: impl Future<Output = Result<T, Failure>> + Send + 'static,
    ) -> Outcome<T> {
        let (mut reply, answer) = oneshot::channel();
        self.push(Box::pin(async move {
            tokio::select! {
                done = job => drop(reply.send(done)),
                () = reply.closed() => {}
            }
        }))?;
        let answered = async { timeout(PATIENCE, answer).await };
        match self.runtime.block_on(answered) {
            Ok(Ok(done)) => done,
            Ok(Err(_)) => Err(VELARK_ERROR_GONE),
            Err(_) => Err(VELARK_ERROR_FULL),
        }
    }
    /// Do it after everything that was queued before. `room` is what a failure is about.
    fn queue(
        &self,
        room: u64,
        job: impl Future<Output = Result<(), Failure>> + Send + 'static,
    ) -> Outcome {
        self.up()?;
        let done = self.done.clone();
        self.push(Box::pin(async move {
            if let Err(error) = job.await {
                let _ = done.send(Done::Failed(room, error));
            }
        }))
    }
    fn push(&self, job: Job) -> Outcome {
        self.jobs.try_send(job).map_err(|_| VELARK_ERROR_FULL)
    }
    /// Begin it after everything that was queued before, but let the next ones not wait for it.
    fn begin(&self, job: impl Future<Output = Done> + Send + 'static) -> Outcome {
        let done = self.done.clone();
        self.push(Box::pin(async move {
            tokio::spawn(async move {
                let _ = done.send(job.await);
            });
        }))
    }

    // ---- events ----

    pub(super) fn next(&mut self, wait: Duration) -> Option<RawKitEvent> {
        self.lent = Lent::default();
        loop {
            if let Some(event) = self.held.take_if(|e| !waits(e, self.joins, &self.rooms)) {
                match self.show(event) {
                    Some(shown) => return Some(shown),
                    None => continue,
                }
            }
            if let Some(e) = self.ended.take_if(|_| self.pipes.is_empty()) {
                return Some(over(e));
            }
            let held = self.held.is_some();
            // Timers and sockets are the business of the other thread, so without waiting a
            // single look is enough.
            let next = match wait.is_zero() {
                true => {
                    let _inside = self.runtime.enter();
                    now(wake(
                        &mut self.state,
                        &mut self.finished,
                        &mut self.pipes,
                        self.turn,
                        held,
                    ))
                }
                false => {
                    let next = wake(
                        &mut self.state,
                        &mut self.finished,
                        &mut self.pipes,
                        self.turn,
                        held,
                    );
                    let within = async { timeout(wait, next).await.ok() };
                    self.runtime.block_on(within)
                }
            };
            let next = next?;
            let shown = match next {
                Next::Done(done) => Some(self.finish(done)),
                Next::Up(node) => {
                    self.state = State::Up(node);
                    None
                }
                Next::Event(event) => {
                    self.held = Some(event);
                    None
                }
                Next::Over(e) => {
                    self.state = State::Over;
                    self.streams.clear();
                    self.pipes
                        .retain(|_, (_, p)| !matches!(p, Pipe::Offered(_)));
                    self.ended = Some(e);
                    None
                }
                Next::Pipe(number, news) => Some(self.pipe_news(number, news)),
            };
            if shown.is_some() {
                return shown;
            }
        }
    }
    fn finish(&mut self, done: Done) -> RawKitEvent {
        self.joins -= usize::from(matches!(done, Done::Joined(..)));
        match done {
            Done::Joined(request, Ok((room, me))) => {
                let number = room.number();
                self.rooms.insert(room.id().get(), number);
                RawKitEvent {
                    request,
                    room: number,
                    member: me.get(),
                    ..RawKitEvent::new(VELARK_KIT_JOINED)
                }
            }
            Done::Joined(request, Err(e)) => {
                let (error, code) = join_error(e);
                RawKitEvent {
                    request,
                    error,
                    code,
                    ..RawKitEvent::new(VELARK_KIT_JOIN_FAILED)
                }
            }
            Done::Called(request, Ok(body)) => RawKitEvent {
                request,
                ..self.lend(VELARK_KIT_ANSWER, body)
            },
            Done::Called(request, Err(e)) => {
                let (error, code) = match e {
                    CallError::Refused(code) => (VELARK_ERROR_REFUSED, code.into()),
                    CallError::NotRun => (VELARK_ERROR_NOT_RUN, 0),
                    CallError::TooMany => (VELARK_ERROR_FULL, 0),
                    CallError::TooLarge => (VELARK_ERROR_TOO_LARGE, 0),
                    CallError::NotConnected => (VELARK_ERROR_NOT_CONNECTED, 0),
                    // `Unknown`, and it is the safe answer for whatever is added.
                    _ => (VELARK_ERROR_UNKNOWN, 0),
                };
                RawKitEvent {
                    request,
                    error,
                    code,
                    ..RawKitEvent::new(VELARK_KIT_CALL_FAILED)
                }
            }
            Done::Failed(room, error) => RawKitEvent {
                room,
                error,
                ..RawKitEvent::new(VELARK_KIT_FAILED)
            },
        }
    }
    fn pipe_news(&mut self, number: u32, news: News) -> RawKitEvent {
        self.turn = number;
        let peer = self.pipes.get(&number).map_or(0, |(peer, _)| *peer);
        let event = match news {
            News::Data(data) => self.lend(VELARK_KIT_PIPE_DATA, data),
            News::Writable => {
                if let Some((_, Pipe::Writing { short, .. })) = self.pipes.get_mut(&number) {
                    *short = false;
                }
                RawKitEvent::new(VELARK_KIT_PIPE_WRITABLE)
            }
            News::Ended(how) => {
                self.pipes.remove(&number);
                let (error, code) = how.map_or_else(pipe_error, |()| (0, 0));
                RawKitEvent {
                    error,
                    code,
                    ..RawKitEvent::new(VELARK_KIT_PIPE_ENDED)
                }
            }
        };
        RawKitEvent {
            request: number,
            peer,
            ..event
        }
    }
    /// An event with data that stays until the next one.
    fn lend(&mut self, kind: u32, data: Vec<u8>) -> RawKitEvent {
        self.lent.data = data;
        RawKitEvent {
            data: self.lent.data.as_ptr(),
            len: self.lent.data.len(),
            ..RawKitEvent::new(kind)
        }
    }
    fn show(&mut self, event: Event) -> Option<RawKitEvent> {
        let new = RawKitEvent::new;
        Some(match event {
            Event::Connected { peer, key } => RawKitEvent {
                peer: peer.get(),
                key,
                ..new(VELARK_KIT_CONNECTED)
            },
            Event::Disconnected {
                peer,
                reason,
                reconnecting,
            } => {
                self.asks.retain(|_, a| a.peer() != peer);
                self.calls.retain(|_, c| c.peer() != peer);
                self.introductions.clear();
                let gone = |p: &Pipe| matches!(p, Pipe::Offered(o) if o.peer() == peer);
                self.pipes.retain(|_, (_, p)| !gone(p));
                self.parked.extend(self.rooms.drain().map(|(_, room)| room));
                self.streams.clear();
                let (reason, code) = reason_code(reason);
                RawKitEvent {
                    peer: peer.get(),
                    reason,
                    code,
                    value: reconnecting.into(),
                    ..new(VELARK_KIT_DISCONNECTED)
                }
            }
            Event::JoinRequest(ask) => {
                let request = self.number();
                self.asks.insert(request, ask.clone());
                let ask = self.lent.ask.insert(ask);
                RawKitEvent {
                    request,
                    peer: ask.peer().get(),
                    key: ask.key(),
                    name: ask.room().as_ptr(),
                    name_len: ask.room().len(),
                    data: ask.ticket().as_ptr(),
                    len: ask.ticket().len(),
                    ..new(VELARK_KIT_JOIN_REQUEST)
                }
            }
            Event::Message { room, from, body } => RawKitEvent {
                room: room.number(),
                member: from.get(),
                ..self.lend(VELARK_KIT_MESSAGE, body)
            },
            Event::MemberJoined { room, member, peer } => RawKitEvent {
                room: room.number(),
                member: member.get(),
                peer: peer.map_or(0, PeerId::get),
                ..new(VELARK_KIT_MEMBER_JOINED)
            },
            Event::MemberLeft { room, member, peer } => RawKitEvent {
                room: room.number(),
                member: member.get(),
                peer: peer.map_or(0, PeerId::get),
                ..new(VELARK_KIT_MEMBER_LEFT)
            },
            Event::Removed { room, code } => {
                let room = room.number();
                self.forget(room);
                RawKitEvent {
                    room,
                    code: code.into(),
                    ..new(VELARK_KIT_REMOVED)
                }
            }
            Event::Rejoined { room, was } => {
                let old = self.parked.take(&was).unwrap_or(0);
                self.rooms.insert(room.id().get(), room.number());
                RawKitEvent {
                    room: room.number(),
                    value: old,
                    ..new(VELARK_KIT_REJOINED)
                }
            }
            Event::RejoinFailed { was, error } => {
                let (error, code) = join_error(error);
                RawKitEvent {
                    value: self.parked.take(&was).unwrap_or(0),
                    error,
                    code,
                    ..new(VELARK_KIT_REJOIN_FAILED)
                }
            }
            Event::State { room, key, value } => RawKitEvent {
                room: room.number(),
                item: key,
                value: value.is_none().into(),
                ..self.lend(VELARK_KIT_STATE, value.unwrap_or_default())
            },
            Event::Resynced { room } => RawKitEvent {
                room: room.number(),
                ..new(VELARK_KIT_RESYNCED)
            },
            Event::Call(call) => {
                // Nobody waits for the answers to these any more.
                self.calls.retain(|_, c| !c.time_left().is_zero());
                let request = self.number();
                self.calls.insert(request, call.clone());
                let call = self.lent.call.insert(call);
                RawKitEvent {
                    request,
                    peer: call.peer().get(),
                    method: call.method().into(),
                    data: call.body().as_ptr(),
                    len: call.body().len(),
                    ..new(VELARK_KIT_CALL)
                }
            }
            Event::StreamOpened {
                room,
                from,
                stream,
                kind,
            } => RawKitEvent {
                room: room.number(),
                member: from.get(),
                stream: stream.get().into(),
                stream_kind: kind_number(kind),
                ..new(VELARK_KIT_STREAM_OPENED)
            },
            Event::Stream {
                room,
                from,
                stream,
                kind,
                frame,
            } => RawKitEvent {
                room: room.number(),
                member: from.get(),
                stream: stream.get().into(),
                stream_kind: kind_number(kind),
                number: frame.number,
                value: micros(frame.captured_at),
                ..self.lend(VELARK_KIT_STREAM, frame.data)
            },
            Event::StreamClosed { room, from, stream } => RawKitEvent {
                room: room.number(),
                member: from.get(),
                stream: stream.get().into(),
                ..new(VELARK_KIT_STREAM_CLOSED)
            },
            Event::Bitrate {
                room,
                stream,
                bits_per_second,
            } => RawKitEvent {
                room: room.number(),
                stream: self.ours(&room, stream)?,
                value: bits_per_second,
                ..new(VELARK_KIT_BITRATE)
            },
            Event::KeyFrameWanted { room, stream } => RawKitEvent {
                room: room.number(),
                stream: self.ours(&room, stream)?,
                ..new(VELARK_KIT_KEY_WANTED)
            },
            Event::Quality { peer, quality } => RawKitEvent {
                peer: peer.get(),
                code: match quality.grade {
                    Grade::Good => 0,
                    Grade::Fair => 1,
                    Grade::Poor => 2,
                },
                value: micros(quality.round_trip),
                ..new(VELARK_KIT_QUALITY)
            },
            Event::Pipe(offer) => {
                let peer = offer.peer().get();
                let open =
                    |(p, pipe): &&(u64, Pipe)| *p == peer && matches!(pipe, Pipe::Offered(_));
                if self.pipes.values().filter(open).count() >= UNANSWERED {
                    offer.refuse(0);
                    return None;
                }
                let request = self.number();
                let label = offer.label().to_vec();
                self.pipes.insert(request, (peer, Pipe::Offered(offer)));
                RawKitEvent {
                    request,
                    peer,
                    ..self.lend(VELARK_KIT_PIPE_OFFERED, label)
                }
            }
            Event::Introduced(introduction) => {
                let request = self.number();
                let (key, hosts) = (introduction.key(), introduction.hosts());
                self.introductions.insert(request, introduction);
                if self.introductions.len() > INTRODUCTIONS {
                    self.introductions.pop_first();
                }
                RawKitEvent {
                    request,
                    key,
                    value: hosts.into(),
                    ..new(VELARK_KIT_INTRODUCED)
                }
            }
            // One that the header has no number for yet.
            _ => return None,
        })
    }
    /// The number of a stream that we opened.
    fn ours(&self, room: &Room, id: velark_kit::StreamId) -> Option<u32> {
        let room = room.number();
        let mut all = self.streams.iter();
        let found = all.find(|(_, (r, s))| *r == room && s.id() == id);
        found.map(|(number, _)| *number)
    }
    fn forget(&mut self, room: u64) {
        self.rooms.retain(|_, r| *r != room);
        self.parked.remove(&room);
        self.streams.retain(|_, (r, _)| *r != room);
    }

    // ---- requests ----

    pub(super) fn local_address(&self) -> Outcome<SocketAddr> {
        Ok(self.up()?.local_addr())
    }
    pub(super) fn allow(&self, key: PublicKey) -> Outcome {
        let allowed = self.up()?.allow(key);
        self.queue(0, async move { allowed.await.map_err(|e| ending(&e).0) })
    }
    pub(super) fn revoke(&self, key: PublicKey, code: u8) -> Outcome {
        let revoked = self.up()?.revoke(key, code);
        self.queue(0, async move { revoked.await.map_err(|e| ending(&e).0) })
    }
    pub(super) fn disconnect(&self, peer: u64, code: u8) -> Outcome {
        let ended = self.up()?.disconnect(peer.into(), code);
        self.queue(0, async move { ended.await.map_err(|e| ending(&e).0) })
    }

    pub(super) fn open_room(&self, name: &[u8]) -> Outcome<u64> {
        let name = str::from_utf8(name).map_err(|_| VELARK_ERROR_ARGUMENT)?;
        let opening = self.up()?.open_room(name);
        let room = self.ask(async move { opening.await.map_err(room_error) })?;
        Ok(room.number())
    }
    pub(super) fn close_room(&mut self, room: u64, code: u8) -> Outcome {
        let at = self.room(room)?;
        self.ask(async move { at.close(code).await.map_err(room_error) })?;
        self.forget(room);
        Ok(())
    }
    pub(super) fn join(&mut self, name: &[u8], ticket: &[u8]) -> Outcome<u32> {
        let name = str::from_utf8(name).map_err(|_| VELARK_ERROR_ARGUMENT)?;
        let joining = self.up()?.join(name, ticket);
        let request = self.number();
        self.begin(async move {
            let joined = async {
                let room = joining.await?;
                // If the session is lost right now, `Disconnected` follows.
                let me = room.me().await.unwrap_or(MemberId::SERVER);
                Ok((room, me))
            };
            Done::Joined(request, joined.await)
        })?;
        self.joins += 1;
        Ok(request)
    }
    pub(super) fn admit(&mut self, request: u32) -> Outcome<(u64, u32)> {
        let ask = self.asks.remove(&request).ok_or(VELARK_ERROR_GONE)?;
        let admitted = async move { ask.admit().await.map_err(room_error) };
        let (room, member) = self.ask(admitted)?;
        Ok((room.number(), member.get()))
    }
    pub(super) fn turn_away(&mut self, request: u32, code: u8) -> Outcome {
        let ask = self.asks.get(&request).ok_or(VELARK_ERROR_GONE)?.clone();
        self.queue(0, async move { ask.refuse(code).await.map_err(room_error) })?;
        self.asks.remove(&request);
        Ok(())
    }

    pub(super) fn send(&self, room: u64, data: &[u8]) -> Outcome {
        let (to, data) = (self.room(room)?, data.to_vec());
        let send = async move { to.send(&data).await.map_err(room_error) };
        self.queue(room, send)
    }
    pub(super) fn send_to(&self, room: u64, from: u32, to: u32, data: &[u8]) -> Outcome {
        let (at, data) = (self.room(room)?, data.to_vec());
        let (from, to) = (MemberId::from(from), MemberId::from(to));
        self.queue(room, async move {
            let sent = match from {
                MemberId::SERVER => at.send_to(to, &data).await,
                _ => at.pass_on(from, to, &data).await,
            };
            sent.map_err(room_error)
        })
    }
    pub(super) fn send_to_others(&self, room: u64, from: u32, data: &[u8]) -> Outcome {
        let (at, data) = (self.room(room)?, data.to_vec());
        self.queue(room, async move {
            let sent = at.send_to_others(from.into(), &data).await;
            sent.map_err(room_error)
        })
    }
    pub(super) fn kick(&self, room: u64, member: u32, code: u8) -> Outcome {
        let at = self.room(room)?;
        self.queue(room, async move {
            at.kick(member.into(), code).await.map_err(room_error)
        })
    }
    pub(super) fn leave(&mut self, room: u64) -> Outcome {
        let at = self.room(room)?;
        self.ask(async move { at.leave().await.map_err(room_error) })?;
        self.forget(room);
        Ok(())
    }
    pub(super) fn members(&self, room: u64) -> Outcome<Vec<MemberId>> {
        let at = self.room(room)?;
        self.ask(async move { at.members().await.map_err(room_error) })
    }
    pub(super) fn set(&self, room: u64, item: u32, value: Option<&[u8]>) -> Outcome {
        let (at, value) = (self.room(room)?, value.map(<[u8]>::to_vec));
        self.queue(room, async move {
            let done = match value {
                Some(value) => at.set(item, &value).await,
                None => at.remove(item).await,
            };
            done.map_err(state_error)
        })
    }
    pub(super) fn set_for(
        &self,
        room: u64,
        item: u32,
        value: &[u8],
        members: impl Iterator<Item = u32>,
    ) -> Outcome {
        let (at, value) = (self.room(room)?, value.to_vec());
        let members: Vec<_> = members.map(MemberId::from).collect();
        self.queue(room, async move {
            let done = at.set_for(item, &value, &members).await;
            done.map_err(state_error)
        })
    }

    pub(super) fn call(
        &mut self,
        peer: u64,
        method: u16,
        data: &[u8],
        within: Duration,
    ) -> Outcome<u32> {
        let node = self.up()?;
        let request = self.last_number.checked_add(1).unwrap_or(1);
        let finished = move |answer| Done::Called(request, answer);
        match peer {
            0 => {
                let calling = node.call(method, data, within);
                self.begin(async move { finished(calling.await) })
            }
            _ => {
                let calling = node.call_peer(peer.into(), method, data, within);
                self.begin(async move { finished(calling.await) })
            }
        }?;
        Ok(self.number())
    }
    pub(super) fn answer(&mut self, request: u32, answer: Result<&[u8], u16>) -> Outcome {
        let call = self.calls.get(&request).ok_or(VELARK_ERROR_GONE)?.clone();
        if answer.is_ok_and(|body| body.len() > velark_kit::MAX_CALL_BODY) {
            return Err(VELARK_ERROR_TOO_LARGE);
        }
        let answer = answer.map(<[u8]>::to_vec);
        self.queue(0, async move {
            let sent = match answer {
                Ok(body) => call.answer(&body).await,
                Err(code) => call.refuse(code).await,
            };
            sent.map_err(|_| VELARK_ERROR_GONE)
        })?;
        self.calls.remove(&request);
        Ok(())
    }

    /// To one member, or to all.
    pub(super) fn open_stream(&mut self, room: u64, to: Option<u32>, kind: u32) -> Outcome<u32> {
        let kind = stream_kind(kind)?;
        let at = self.room(room)?;
        let stream = self.ask(async move {
            let stream = match to {
                Some(member) => at.open_stream_to(member.into(), kind).await,
                None => at.open_stream(kind).await,
            };
            stream.map_err(stream_error)
        })?;
        let number = self.number();
        self.streams.insert(number, (room, stream));
        Ok(number)
    }
    pub(super) fn hear(&mut self, room: u64, kind: u32, hear: u32) -> Outcome {
        let kind = stream_kind(kind)?;
        let hear = match hear {
            VELARK_HEAR_OFF => Hear::Off,
            VELARK_HEAR_TOO => Hear::Too,
            VELARK_HEAR_ALONE => Hear::Alone,
            _ => return Err(VELARK_ERROR_ARGUMENT),
        };
        let at = self.room(room)?;
        self.ask(async move { at.hear(kind, hear).await.map_err(stream_error) })
    }
    pub(super) fn route(
        &self,
        room: u64,
        member: u32,
        stream: Option<u32>,
        route: u32,
        listeners: &[u32],
    ) -> Outcome {
        let route = match route {
            VELARK_ROUTE_EVERYONE => Route::Everyone,
            VELARK_ROUTE_ONLY => Route::Only(listeners.iter().map(|&m| m.into()).collect()),
            _ => return Err(VELARK_ERROR_ARGUMENT),
        };
        let member = MemberId::from(member);
        let stream = match stream {
            // The caller knows its own by another number than the members do.
            Some(own) if member == MemberId::SERVER => match self.streams.get(&own) {
                Some((at, stream)) if *at == room => Some(stream.id()),
                _ => return Err(VELARK_ERROR_GONE),
            },
            Some(id) => Some(StreamId::from(
                u16::try_from(id).map_err(|_| VELARK_ERROR_ARGUMENT)?,
            )),
            None => None,
        };
        let at = self.room(room)?;
        self.queue(room, async move {
            let routed = match stream {
                Some(stream) => at.route_stream(member, stream, route).await,
                None => at.route(member, route).await,
            };
            routed.map_err(stream_error)
        })
    }
    pub(super) fn push_frame(
        &self,
        stream: u32,
        captured_us: u64,
        frame: u32,
        data: &[u8],
    ) -> Outcome {
        let (_, stream) = self.streams.get(&stream).ok_or(VELARK_ERROR_GONE)?;
        let at = Duration::from_micros(captured_us);
        let frame = match frame {
            VELARK_FRAME_KEY => FrameKind::Key,
            VELARK_FRAME_DELTA => FrameKind::Delta,
            VELARK_FRAME_DISPOSABLE => FrameKind::Disposable,
            _ => return Err(VELARK_ERROR_ARGUMENT),
        };
        stream.push_video(at, frame, data).map_err(stream_error)
    }
    pub(super) fn close_stream(&mut self, stream: u32) -> Outcome {
        let closed = self.streams.remove(&stream);
        closed.map(drop).ok_or(VELARK_ERROR_GONE)
    }

    pub(super) fn open_pipe(&mut self, peer: u64, label: &[u8]) -> Outcome<u32> {
        let node = self.up()?;
        let error = |e| pipe_error(e).0;
        let writer = match peer {
            0 => {
                let opening = node.open_pipe(label);
                self.ask(async move { opening.await.map_err(error) })
            }
            _ => {
                let opening = node.open_pipe_to(peer.into(), label);
                self.ask(async move { opening.await.map_err(error) })
            }
        }?;
        let number = self.number();
        let short = false;
        let pipe = Pipe::Writing { writer, short };
        self.pipes.insert(number, (peer, pipe));
        Ok(number)
    }
    #[cfg(test)]
    pub(super) fn pipes(&self) -> usize {
        self.pipes.len()
    }
    pub(super) fn accept_pipe(&mut self, number: u32) -> Outcome {
        let Some((_, pipe @ Pipe::Offered(_))) = self.pipes.get_mut(&number) else {
            return Err(VELARK_ERROR_GONE);
        };
        let Pipe::Offered(offer) = &*pipe else {
            return Err(VELARK_ERROR_GONE);
        };
        *pipe = Pipe::Reading(offer.clone().accept().ok_or(VELARK_ERROR_GONE)?);
        Ok(())
    }
    /// How much of it was taken.
    pub(super) fn write_pipe(&mut self, number: u32, data: &[u8]) -> Outcome<usize> {
        let Some((_, Pipe::Writing { writer, short })) = self.pipes.get_mut(&number) else {
            return Err(VELARK_ERROR_GONE);
        };
        let taken = writer.try_write(data).map_err(|e| pipe_error(e).0)?;
        *short = taken < data.len();
        Ok(taken)
    }
    pub(super) fn finish_pipe(&mut self, number: u32) -> Outcome {
        match self.pipes.remove(&number) {
            Some((peer, Pipe::Writing { writer, .. })) => {
                let mut end: Pin<Box<dyn Future<Output = _> + Send>> = Box::pin(writer.finish());
                // It says so when it is first looked at, which must not wait for `next`.
                let _inside = self.runtime.enter();
                if let Some(ended) = now(end.as_mut()) {
                    end = Box::pin(std::future::ready(ended));
                }
                self.pipes.insert(number, (peer, Pipe::Finishing(end)));
                Ok(())
            }
            Some(other) => {
                self.pipes.insert(number, other);
                Err(VELARK_ERROR_ARGUMENT)
            }
            None => Err(VELARK_ERROR_GONE),
        }
    }
    pub(super) fn stop_pipe(&mut self, number: u32, code: u16) -> Outcome {
        match self.pipes.remove(&number).ok_or(VELARK_ERROR_GONE)?.1 {
            Pipe::Offered(offer) => offer.refuse(code),
            Pipe::Reading(reader) => reader.stop(code),
            // Dropping it says that the rest will not come.
            Pipe::Writing { .. } | Pipe::Finishing(_) => {}
        }
        Ok(())
    }
}

enum Next {
    Done(Done),
    Up(Box<velark_kit::Node>),
    Event(Event),
    Over(End),
    Pipe(u32, News),
}
/// Whether an event has to wait for the answer to a join: the caller does not know its room yet,
/// or would hear of a lost session before it hears that it is in a room.
fn waits(event: &Event, joins: usize, rooms: &HashMap<u16, u64>) -> bool {
    let room = match event {
        _ if joins == 0 => return false,
        Event::Disconnected { .. } => return true,
        Event::Message { room, .. }
        | Event::MemberJoined { room, .. }
        | Event::MemberLeft { room, .. }
        | Event::Removed { room, .. }
        | Event::State { room, .. }
        | Event::StreamOpened { room, .. }
        | Event::Stream { room, .. }
        | Event::StreamClosed { room, .. } => room,
        _ => return false,
    };
    rooms.get(&room.id().get()) != Some(&room.number())
}
/// What comes next. Losing this future loses nothing.
async fn wake(
    state: &mut State,
    finished: &mut mpsc::UnboundedReceiver<Done>,
    pipes: &mut BTreeMap<u32, (u64, Pipe)>,
    turn: u32,
    held: bool,
) -> Next {
    let network = async {
        match state {
            _ if held => std::future::pending().await,
            State::Dialing(dialing) => match dialing.await {
                Ok(Ok(node)) => Next::Up(Box::new(node)),
                Ok(Err(e)) => Next::Over(e),
                Err(_) => Next::Over(ending(&Error::Closed)),
            },
            State::Up(node) => match node.next().await {
                Ok(event) => Next::Event(event),
                Err(e) => Next::Over(ending(&e)),
            },
            State::Over => std::future::pending().await,
        }
    };
    // Last, so that a large file never holds up anything else.
    let piped = async {
        let mut all: Vec<_> = (pipes.iter_mut())
            .map(|(&number, (_, pipe))| (number, Box::pin(pipe.news())))
            .collect();
        let first = all.partition_point(|(number, _)| *number <= turn);
        all.rotate_left(first);
        std::future::poll_fn(|context| {
            for (number, news) in &mut all {
                if let Poll::Ready(news) = news.as_mut().poll(context) {
                    return Poll::Ready(Next::Pipe(*number, news));
                }
            }
            Poll::Pending
        })
        .await
    };
    tokio::select! {
        biased;
        Some(done) = finished.recv() => Next::Done(done),
        next = network => next,
        next = piped => next,
    }
}

fn micros(d: Duration) -> u64 {
    u64::try_from(d.as_micros()).unwrap_or(u64::MAX)
}
fn stream_kind(number: u32) -> Outcome<StreamKind> {
    Ok(match number {
        VELARK_STREAM_VOICE => StreamKind::Voice,
        VELARK_STREAM_VIDEO => StreamKind::Video,
        VELARK_STREAM_DATA => StreamKind::Data,
        _ => return Err(VELARK_ERROR_ARGUMENT),
    })
}
fn kind_number(kind: StreamKind) -> u32 {
    match kind {
        StreamKind::Voice => VELARK_STREAM_VOICE,
        StreamKind::Video => VELARK_STREAM_VIDEO,
        StreamKind::Data => VELARK_STREAM_DATA,
        // One that the header has no number for yet.
        _ => u32::MAX,
    }
}
fn reason_code(reason: Reason) -> (u32, u32) {
    let mut code = 0;
    let reason = match reason {
        Reason::Local => VELARK_REASON_LOCAL,
        Reason::Remote(c) => {
            code = c.into();
            VELARK_REASON_REMOTE
        }
        Reason::Lost => VELARK_REASON_LOST,
        Reason::Version => VELARK_REASON_VERSION,
        Reason::Violation => VELARK_REASON_VIOLATION,
        Reason::Slow => VELARK_REASON_SLOW,
        Reason::Replaced => VELARK_REASON_REPLACED,
        Reason::Shutdown => VELARK_REASON_SHUTDOWN,
        _ => VELARK_REASON_OTHER,
    };
    (reason, code)
}
fn ending(e: &Error) -> End {
    match e {
        Error::Io(_) => (VELARK_ERROR_SYSTEM, None),
        Error::Refused(reason) => (VELARK_ERROR_REFUSED, Some(*reason)),
        Error::Ended(reason) => (VELARK_ERROR_GONE, Some(*reason)),
        _ => (VELARK_ERROR_GONE, None),
    }
}
fn meet_error(e: MeetError) -> End {
    let error = match e {
        MeetError::Declined => VELARK_ERROR_REFUSED,
        MeetError::NotAClient => VELARK_ERROR_WRONG_ROLE,
        MeetError::Io(_) => VELARK_ERROR_SYSTEM,
        // `NoWay`
        _ => VELARK_ERROR_NOT_CONNECTED,
    };
    (error, None)
}
fn introduce_error(e: IntroduceError) -> Failure {
    match e {
        IntroduceError::Unsupported => VELARK_ERROR_UNSUPPORTED,
        IntroduceError::Busy => VELARK_ERROR_FULL,
        _ => VELARK_ERROR_GONE,
    }
}
fn over((error, reason): End) -> RawKitEvent {
    let (reason, code) = reason.map_or((0, 0), reason_code);
    RawKitEvent {
        error,
        reason,
        code,
        ..RawKitEvent::new(VELARK_KIT_ENDED)
    }
}
fn join_error(e: JoinError) -> (Failure, u32) {
    let error = match e {
        JoinError::Refused(code) => return (VELARK_ERROR_REFUSED, code.into()),
        JoinError::Dropped => VELARK_ERROR_REFUSED,
        JoinError::Full => VELARK_ERROR_FULL,
        JoinError::AlreadyJoined | JoinError::BadName => VELARK_ERROR_ARGUMENT,
        JoinError::TicketTooLarge => VELARK_ERROR_TOO_LARGE,
        JoinError::LimitsTooSmall => VELARK_ERROR_CONFIG,
        JoinError::WrongRole => VELARK_ERROR_WRONG_ROLE,
        _ => VELARK_ERROR_NOT_CONNECTED,
    };
    (error, 0)
}
fn pipe_error(e: PipeError) -> (Failure, u32) {
    let error = match e {
        PipeError::Stopped(code) => return (VELARK_ERROR_REFUSED, code.into()),
        PipeError::NotConnected | PipeError::Lost => VELARK_ERROR_NOT_CONNECTED,
        PipeError::Unsupported => VELARK_ERROR_UNSUPPORTED,
        PipeError::TooMany => VELARK_ERROR_FULL,
        PipeError::TooLong => VELARK_ERROR_TOO_LARGE,
        // `Cut`
        _ => VELARK_ERROR_GONE,
    };
    (error, 0)
}
fn room_error(e: RoomError) -> Failure {
    match e {
        RoomError::TooLarge => VELARK_ERROR_TOO_LARGE,
        RoomError::Full => VELARK_ERROR_FULL,
        RoomError::BadName => VELARK_ERROR_ARGUMENT,
        RoomError::WrongRole => VELARK_ERROR_WRONG_ROLE,
        _ => VELARK_ERROR_GONE,
    }
}
fn state_error(e: StateError) -> Failure {
    match e {
        StateError::NotServer => VELARK_ERROR_WRONG_ROLE,
        StateError::TooLarge => VELARK_ERROR_TOO_LARGE,
        StateError::TooManyKeys | StateError::Full => VELARK_ERROR_FULL,
        _ => VELARK_ERROR_GONE,
    }
}
fn stream_error(e: StreamError) -> Failure {
    match e {
        StreamError::Unsupported => VELARK_ERROR_UNSUPPORTED,
        StreamError::TooMany | StreamError::TooFast | StreamError::Busy => VELARK_ERROR_FULL,
        StreamError::TooLarge => VELARK_ERROR_TOO_LARGE,
        _ => VELARK_ERROR_GONE,
    }
}
