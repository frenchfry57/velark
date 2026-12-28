//! Voice and video frames that arrive in time or not at all, see "Streams" in
//! `docs/framework.md`.
//!
//! A client opens and closes streams on the messages channel and sends frames on the voice
//! or video channel. The server relays them, stamping the member id of the sender.
//!
//! Opens and closes share the channel of joins and leaves, both ways, so none of them
//! overtakes the membership that it belongs to. Channels do not wait for each other, so a
//! frame may still come before the open of its stream, or long before its close.
use crate::{
    bitrate::{Estimator, for_listeners},
    event::Event,
    handle::{Handle, Room},
    hello::{Agreed, DATA, Limits, VIDEO_FEEDBACK},
    hub::Parts,
    jitter::{Frame, Jitter, newer},
    part::{MemberId, Membership, Out, Part, PeerId, Role, RoomId, Violation},
    video::{Chain, FrameKind},
    wire::{Channel, Reader},
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

// From a client.
const OPEN: u8 = 0x40;
const CLOSE: u8 = 0x41;
const VOICE: u8 = 0x42;
const VIDEO: u8 = 0x43;
/// A video frame that says what it needs.
const CHAINED: u8 = 0x44;
const NEED_KEY: u8 = 0x45;
/// Only with a peer that has `DATA`, as `HEARD_DATA` and all else about such a stream.
const QUICK: u8 = 0x46;
// From the server. Kinds of their own, so that neither can pass for the other.
const OPENED: u8 = 0x48;
const CLOSED: u8 = 0x49;
const HEARD_VOICE: u8 = 0x4a;
const HEARD_VIDEO: u8 = 0x4b;
// Only to a peer with `VIDEO_FEEDBACK`, as are the two above from a client.
const HEARD_CHAINED: u8 = 0x4c;
const KEY_WANTED: u8 = 0x4d;
const BITRATE: u8 = 0x4e;
const HEARD_DATA: u8 = 0x4f;

/// Kind, room, member, stream, number and capture time of a relayed frame.
const HEADER: usize = 1 + 2 + 4 + 2 + 4 + 8;
/// What fits the voice and video channels once the server has added its header.
const MAX_VOICE: usize = 2 * 1024 - HEADER;
const MAX_VIDEO: usize = 256 * 1024 - HEADER;
const MAX_DATA: usize = 16 * 1024 - HEADER;
/// What a chained frame needs beside: the number of the frame it builds on, and its kind.
const CHAIN: usize = 4 + 1;
/// How often the server works out what the listeners can take.
const ADVISE_EVERY: Duration = Duration::from_millis(500);
/// Advice that did not change is said again after this long.
const REPEAT_AFTER: Duration = Duration::from_secs(5);
/// A video stream without a frame for this long is not sending.
const ACTIVE: Duration = Duration::from_secs(2);
/// Key frames are asked of one stream at most this often, whoever asks.
const KEY_AGAIN: Duration = Duration::from_millis(500);

/// Every open is passed on to a whole room on a reliable channel, so they are rationed. A
/// client holds itself to the stricter rate, and delay on the way cannot push it past the
/// other one.
const CLIENT_OPENS: Ration = Ration {
    burst: 16,
    every: Duration::from_secs(1),
};
const SERVER_OPENS: Ration = Ration {
    burst: 48,
    every: Duration::from_millis(500),
};
/// Channels do not wait for each other, so the last frames can arrive after the close. A
/// closed stream takes them for this long: longer than either channel keeps trying.
const LINGER: Duration = Duration::from_millis(250);
/// What the server relays of one client, over all its streams, because every frame costs a
/// copy for each listener. Frames beyond it are dropped. 1000 frames a second, which is ten
/// voices at 100 each, and as many at once after an outage.
const FRAMES: Ration = Ration {
    burst: 1000,
    every: Duration::from_millis(1),
};
/// Bytes of relayed messages: 8 MB a second (64 Mbit/s), and 4 MB at once.
const BYTES: Ration = Ration {
    burst: 4_000_000,
    every: Duration::from_nanos(125),
};
/// Closed streams that a client remembers, so that late frames do not revive them.
const REMEMBERED: usize = 256;
/// Members that one route can name.
const MAX_LISTENERS: usize = 1024;

/// What a stream carries, which decides how it is delivered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum StreamKind {
    /// Frames of at most 2027 bytes, played through a jitter buffer.
    Voice,
    /// Frames of at most 256 KiB less 21 bytes. The newest wins and nothing waits.
    Video,
    /// Anything else that is only of use at once, in pieces of at most 16 KiB less 21 bytes:
    /// positions, pointers, input, sensors. Every piece that arrives is handed over at once
    /// and once, also after a later one. `Frame::number` tells the order.
    Data,
}
impl StreamKind {
    fn max_frame(self) -> usize {
        match self {
            Self::Voice => MAX_VOICE,
            Self::Video => MAX_VIDEO,
            Self::Data => MAX_DATA,
        }
    }
    fn byte(self) -> u8 {
        match self {
            Self::Voice => 0,
            Self::Video => 1,
            Self::Data => 2,
        }
    }
    fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            0 => Some(Self::Voice),
            1 => Some(Self::Video),
            2 => Some(Self::Data),
            _ => None,
        }
    }
    fn channel(self) -> Channel {
        match self {
            Self::Voice => Channel::Voice,
            Self::Video => Channel::Video,
            Self::Data => Channel::Data,
        }
    }
}

/// Names one stream of a member. The member does not use it again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct StreamId(pub(crate) u16);
impl StreamId {
    /// To name it in a message of your own. Only the member it belongs to gives it a meaning.
    pub fn get(self) -> u16 {
        self.0
    }
}
/// From the number that `get` gave.
impl From<u16> for StreamId {
    fn from(id: u16) -> Self {
        Self(id)
    }
}

/// Whether the application of a server gets what members send in streams of one kind.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Hear {
    /// It does not, as at first.
    #[default]
    Off,
    /// As well as the members that `route` allows.
    Too,
    /// The server and nobody else, whatever `route` says. Members do not even learn of streams
    /// that others open from now on. For what clients tell a server that decides.
    Alone,
}

/// Who hears a member. Nobody hears themselves, whatever the route says.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Route {
    /// All other members of the room.
    #[default]
    Everyone,
    /// Only these members. An empty list means nobody.
    Only(Vec<MemberId>),
}

/// Why a stream cannot be opened, or a frame not sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum StreamError {
    /// This client, or the member that a server wants to tell something, is not in the room.
    NotInRoom,
    /// The other side has a version that does not know this kind, or a server wanted to send
    /// video.
    Unsupported,
    /// As many streams are open as `Limits::streams` allows.
    TooMany,
    /// Streams were opened too often. Try again in a second.
    TooFast,
    /// The frame is larger than its kind allows.
    TooLarge,
    /// The node has too much to do. The frame is dropped.
    Busy,
    /// The stream, the room, the session or the node is gone.
    Closed,
}
impl std::fmt::Display for StreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(self, f)
    }
}
impl std::error::Error for StreamError {}

/// Set once a stream is over, by whoever ends it.
type Over = Arc<AtomicBool>;

/// What the jitter buffer and the chain of a stream of somebody else have done so far.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct StreamStats {
    /// How long voice waits in the jitter buffer, beyond the fastest path. Video does not
    /// wait.
    pub delay: Duration,
    /// Frames handed to the application.
    pub played: u64,
    /// Frames that came after their turn, so were not played.
    pub late: u64,
    /// Numbers that were skipped and never came.
    pub lost: u64,
    /// Video frames that came but were not shown, because what they build on did not.
    pub skipped: u64,
}

/// A stream of this node. Dropping it closes it.
#[derive(Debug)]
pub struct Stream {
    id: StreamId,
    /// What the part knows it by. On a client the same as the id.
    slot: u64,
    kind: StreamKind,
    over: Over,
    next: AtomicU32,
    /// The number of the latest frame that others may build on.
    reference: AtomicU32,
    target: Arc<AtomicU64>,
    handle: Handle,
}
impl Stream {
    /// The id under which the others hear of it.
    pub fn id(&self) -> StreamId {
        self.id
    }
    /// What it was opened for.
    pub fn kind(&self) -> StreamKind {
        self.kind
    }
    /// The `Frame::number` that the next push gets. For who keeps what they sent, to give it
    /// again to somebody who lost it.
    pub fn next_number(&self) -> u32 {
        self.next.load(Relaxed)
    }
    /// Send one encoded unit that was captured at `captured_at` of your own clock. Never
    /// waits: if the node is busy the frame is dropped.
    pub fn push(&self, captured_at: Duration, data: &[u8]) -> Result<(), StreamError> {
        self.push_as(captured_at, None, data)
    }
    /// The same, but while the node is busy it waits and drops nothing. For a server that has
    /// something else to say to each of many members at once.
    pub async fn push_wait(&self, captured_at: Duration, data: &[u8]) -> Result<(), StreamError> {
        let send = self.prepare(captured_at, None, data)?;
        let sent = self.handle.queue(send).await;
        sent.then_some(()).ok_or(StreamError::Closed)
    }
    /// Send one video frame and say what it needs. Receivers then never show a frame whose
    /// reference is missing, and ask for a key frame with `Event::KeyFrameWanted`. When the
    /// server is older than this, or the stream is voice, the same as `push`.
    pub fn push_video(
        &self,
        captured_at: Duration,
        kind: FrameKind,
        data: &[u8],
    ) -> Result<(), StreamError> {
        let kind = (self.kind == StreamKind::Video).then_some(kind);
        self.push_as(captured_at, kind, data)
    }
    /// The bits a second that the way to the listeners can carry for this video stream,
    /// for the encoder. `Event::Bitrate` says when it changes.
    pub fn bitrate(&self) -> u64 {
        self.target.load(Relaxed)
    }
    fn push_as(
        &self,
        captured_at: Duration,
        frame: Option<FrameKind>,
        data: &[u8],
    ) -> Result<(), StreamError> {
        let send = self.prepare(captured_at, frame, data)?;
        self.handle.try_with(send).map_err(|gone| match gone {
            true => StreamError::Closed,
            false => StreamError::Busy,
        })
    }
    /// What the task of the node has to do for one frame.
    fn prepare(
        &self,
        captured_at: Duration,
        frame: Option<FrameKind>,
        data: &[u8],
    ) -> Result<impl FnOnce(&mut Parts, Instant, &mut Out) + Send + use<>, StreamError> {
        if self.over.load(Relaxed) {
            return Err(StreamError::Closed);
        }
        let spare = if frame.is_some() { CHAIN } else { 0 };
        if data.len() > self.kind.max_frame() - spare {
            return Err(StreamError::TooLarge);
        }
        // A dropped frame keeps its number, so that receivers see the gap.
        let number = self.next.fetch_add(1, Relaxed);
        let chain = frame.map(|kind| {
            let needs = match kind {
                FrameKind::Key => number,
                FrameKind::Delta => self.reference.load(Relaxed),
                FrameKind::Disposable => self.reference.load(Relaxed),
            };
            if kind != FrameKind::Disposable {
                self.reference.store(number, Relaxed);
            }
            (needs, kind)
        });
        let micros = u64::try_from(captured_at.as_micros()).unwrap_or(u64::MAX);
        let (slot, over, data) = (self.slot, self.over.clone(), data.to_vec());
        Ok(move |parts: &mut Parts, now: Instant, out: &mut Out| {
            let meta = (number, micros, chain);
            parts.streams.push(now, slot, &over, meta, &data, out);
        })
    }
    /// The same as dropping it.
    pub fn close(self) {}
}
impl Drop for Stream {
    fn drop(&mut self) {
        let (slot, over) = (self.slot, self.over.clone());
        // Queued behind the frames pushed before, so that they still go out.
        let asked = self
            .handle
            .try_with(move |parts, _, out| parts.streams.close(slot, &over, out));
        if asked.is_err() {
            // The queue is full, so the task is busy and will look at this in `tick`.
            self.over.store(true, Relaxed);
        }
    }
}

impl Room {
    /// Start talking or showing in this room. What a server opens is heard by every member,
    /// also by those that come later, as a stream of `MemberId::SERVER`. A server cannot send
    /// video. Its streams end with the room.
    pub async fn open_stream(&self, kind: StreamKind) -> Result<Stream, StreamError> {
        self.start(None, kind).await
    }
    /// The same for one member. Nobody else hears of the stream, and it ends when the member
    /// leaves. For what only that member may know, or what differs for each. Servers only.
    pub async fn open_stream_to(
        &self,
        member: MemberId,
        kind: StreamKind,
    ) -> Result<Stream, StreamError> {
        self.start(Some(member), kind).await
    }
    /// Get the frames of this kind that the members send, as `Event::Stream`. Servers only. Off
    /// at first, and again once the room has ended.
    pub async fn hear(&self, kind: StreamKind, hear: Hear) -> Result<(), StreamError> {
        let (room, era) = (self.id, self.handle.era());
        let done = self.handle.with(move |parts, _, _| {
            if parts.rooms.stale(room, era) {
                return Err(StreamError::Closed);
            }
            parts.streams.hear(room, kind, hear)
        });
        done.await.map_err(|_| StreamError::Closed)?
    }
    async fn start(&self, to: Option<MemberId>, kind: StreamKind) -> Result<Stream, StreamError> {
        let (room, era) = (self.id, self.handle.era());
        let handle = self.handle.clone();
        // Made in the task of the node: if this call is given up, the stream is dropped
        // unread, which closes it.
        let opened = self
            .handle
            .with(move |parts, now, out| {
                if parts.rooms.stale(room, era) {
                    return Err(StreamError::Closed);
                }
                let (slot, id, over, target) = parts.streams.start(now, room, to, kind, out)?;
                Ok(Stream {
                    id,
                    slot,
                    kind,
                    over,
                    next: AtomicU32::new(0),
                    reference: AtomicU32::new(0),
                    target,
                    handle,
                })
            })
            .await;
        opened.map_err(|_| StreamError::Closed)?
    }
    /// How the stream of somebody else has fared. Clients only, and `None` for a stream
    /// that is not there.
    pub async fn stream_stats(&self, member: MemberId, stream: StreamId) -> Option<StreamStats> {
        let (room, era) = (self.id, self.handle.era());
        let asked = self.handle.with(move |parts, _, _| {
            // A room of the session before must not answer for the one that took its id.
            let current = !parts.rooms.stale(room, era);
            current.then(|| parts.streams.stats((room, member, stream.0)))?
        });
        asked.await.ok().flatten()
    }
    /// Choose who hears all streams of a member, also those it opens later. Servers only.
    /// Forgotten when the member leaves.
    pub async fn route(&self, member: MemberId, route: Route) -> Result<(), StreamError> {
        self.set_route(member, None, route).await
    }
    /// Choose who hears one stream, instead of what `route` says about its member. Ignored
    /// until `Event::StreamOpened` has told of the stream. A server may name
    /// `MemberId::SERVER` and a stream of its own that is for the whole room.
    pub async fn route_stream(
        &self,
        member: MemberId,
        stream: StreamId,
        route: Route,
    ) -> Result<(), StreamError> {
        self.set_route(member, Some(stream), route).await
    }
    async fn set_route(
        &self,
        member: MemberId,
        stream: Option<StreamId>,
        route: Route,
    ) -> Result<(), StreamError> {
        let (room, era) = (self.id, self.handle.era());
        let done = self.handle.with(move |parts, _, _| {
            if parts.rooms.stale(room, era) {
                return Err(StreamError::Closed);
            }
            parts.streams.route(room, member, stream, route);
            Ok(())
        });
        done.await.map_err(|_| StreamError::Closed)?
    }
}

struct Ration {
    burst: u32,
    every: Duration,
}
impl Ration {
    /// `spent` is the time until which the past has used up the ration.
    fn take(&self, spent: &mut Option<Instant>, now: Instant) -> bool {
        let after = self.after(*spent, now, 1);
        *spent = after.or(*spent);
        after.is_some()
    }
    /// What `spent` becomes with so many more, if the ration has room for them.
    fn after(&self, spent: Option<Instant>, now: Instant, units: u32) -> Option<Instant> {
        let to = spent.map_or(now, |s| s.max(now)) + self.every * units;
        (to - now <= self.every * self.burst).then_some(to)
    }
}

/// Listeners as a set, for a quick look on every frame. `None` means everyone.
type Listeners = Option<BTreeSet<MemberId>>;
fn listeners(route: Route) -> Listeners {
    match route {
        Route::Everyone => None,
        Route::Only(members) => Some(members.into_iter().take(MAX_LISTENERS).collect()),
    }
}

// ---- server ----

struct Member {
    peer: PeerId,
    era: u32,
    heard_by: Listeners,
}

/// A stream of a client, as the server knows it.
struct Source {
    room: RoomId,
    era: u32,
    member: MemberId,
    kind: StreamKind,
    heard_by: Option<Listeners>,
    /// Opened too often. Nobody hears of it.
    muted: bool,
    /// The members were not told of it.
    secret: bool,
    /// Closed, and relayed until then.
    closing: Option<Instant>,
    /// Bytes relayed to the server since the last advice, and the rate that they made.
    bytes: u64,
    rate: f64,
    last_frame: Option<Instant>,
    /// The advice that was sent last, and when.
    advised: Option<(u64, Instant)>,
    /// When a key frame was last asked for.
    asked: Option<Instant>,
}
impl Source {
    fn over(&self, now: Instant) -> bool {
        self.closing.is_some_and(|end| end <= now)
    }
}

/// A stream of the server itself.
struct Own {
    room: RoomId,
    id: u16,
    kind: StreamKind,
    /// The only member that hears of it.
    to: Option<MemberId>,
    heard_by: Listeners,
    over: Over,
}
/// Streams for one member have ids from here on, so that they do not meet those for all.
const FOR_ONE: u16 = 0x8000;

/// The way from the server to one client.
struct Listener {
    estimator: Estimator,
    /// Bytes sent its way since the last sample.
    offered: u64,
    /// The way takes far less video than there is.
    hopeless: bool,
    sampled: Option<Instant>,
}

#[derive(Default)]
struct Speaker {
    sources: BTreeMap<u16, Source>,
    /// The highest id that an open has named. Opens arrive in order, so a frame of a lower
    /// id without a source belongs to a closed stream.
    opened: u16,
    spent: Option<Instant>,
    frames: Option<Instant>,
    bytes: Option<Instant>,
}
impl Speaker {
    fn live(&self) -> impl Iterator<Item = (&u16, &Source)> {
        self.sources.iter().filter(|(_, s)| s.closing.is_none())
    }
    /// Take one frame of so many bytes off both rations, or neither.
    fn afford(&mut self, now: Instant, size: usize) -> bool {
        let size = u32::try_from(size).unwrap_or(u32::MAX);
        let frames = FRAMES.after(self.frames, now, 1);
        let bytes = BYTES.after(self.bytes, now, size);
        let (Some(frames), Some(bytes)) = (frames, bytes) else {
            return false;
        };
        (self.frames, self.bytes) = (Some(frames), Some(bytes));
        true
    }
}

// ---- client ----

struct Local {
    room: RoomId,
    kind: StreamKind,
    over: Over,
    target: Arc<AtomicU64>,
    /// What the server says that the listeners take.
    advice: Option<u64>,
    reported: (u64, Option<Instant>),
    last_frame: Option<Instant>,
}

/// Room, member and stream of somebody else.
type Key = (RoomId, MemberId, u16);

struct Incoming {
    /// What events name the room by.
    room: Room,
    kind: StreamKind,
    voice: Jitter,
    chain: Chain,
    /// The number of the frame handed over last.
    last: Option<u32>,
    stats: StreamStats,
    heard: Instant,
    /// Closed by the sender: takes late frames until then, and plays out what arrived.
    closing: Option<Instant>,
}

pub(crate) struct Streams {
    role: Role,
    /// Streams that one client may have open.
    most: usize,
    /// Streams of others that a client keeps.
    most_incoming: usize,

    // Server.
    members: BTreeMap<(RoomId, MemberId), Member>,
    seats: BTreeMap<(PeerId, RoomId), MemberId>,
    speakers: BTreeMap<PeerId, Speaker>,
    own: BTreeMap<u64, Own>,
    last_slot: u64,
    /// The latest id of an own stream, for a room and for each member. An id comes back only
    /// after all others, when nobody remembers it.
    last_ids: BTreeMap<(RoomId, Option<MemberId>), u16>,
    /// What the application listens to.
    ears: BTreeMap<(RoomId, u8), Hear>,
    /// Server: rooms that stay without members, and so do the two above for them.
    kept: BTreeSet<RoomId>,
    /// Closed streams by when they end.
    lingering: BTreeSet<(Instant, PeerId, u16)>,
    /// Clients that have `VIDEO_FEEDBACK`.
    modern: BTreeSet<PeerId>,
    /// Those that know streams of data. Nobody else is told of one.
    quick: BTreeSet<PeerId>,
    listeners: BTreeMap<PeerId, Listener>,
    advise_at: Option<Instant>,

    // Client.
    /// The server and the `era` of each room that we are in.
    rooms: BTreeMap<RoomId, (PeerId, u32)>,
    /// Fills events until `Event::attach` gives them the real one.
    unattached: Handle,
    local: BTreeMap<u16, Local>,
    last_id: u16,
    spent: Option<Instant>,
    incoming: BTreeMap<Key, Incoming>,
    closed: VecDeque<Key>,
    /// The server has `VIDEO_FEEDBACK`.
    feedback: bool,
    /// The way to the server, and the bytes pushed into it since the last sample.
    uplink: Estimator,
    pushed: u64,
    sampled: Option<Instant>,
    floor: u64,
    ceiling: u64,
}
impl Streams {
    pub fn new(role: Role, limits: &Limits) -> Self {
        Self {
            role,
            most: limits.streams.into(),
            most_incoming: usize::from(limits.incoming_streams).max(1),
            members: BTreeMap::new(),
            seats: BTreeMap::new(),
            speakers: BTreeMap::new(),
            own: BTreeMap::new(),
            last_slot: 0,
            last_ids: BTreeMap::new(),
            ears: BTreeMap::new(),
            kept: BTreeSet::new(),
            lingering: BTreeSet::new(),
            rooms: BTreeMap::new(),
            unattached: Handle::new().0,
            local: BTreeMap::new(),
            last_id: 0,
            spent: None,
            incoming: BTreeMap::new(),
            closed: VecDeque::new(),
            modern: BTreeSet::new(),
            quick: BTreeSet::new(),
            listeners: BTreeMap::new(),
            advise_at: None,
            feedback: false,
            uplink: Estimator::new(limits.video_floor, limits.video_ceiling),
            pushed: 0,
            sampled: None,
            floor: limits.video_floor.min(limits.video_ceiling),
            ceiling: limits.video_ceiling,
        }
    }

    fn room(&self, id: RoomId, era: u32) -> Room {
        Room {
            id,
            handle: self.unattached.at(era),
        }
    }

    // ---- what both do, each in its own way ----

    #[allow(clippy::type_complexity)]
    pub(crate) fn start(
        &mut self,
        now: Instant,
        room: RoomId,
        to: Option<MemberId>,
        kind: StreamKind,
        out: &mut Out,
    ) -> Result<(u64, StreamId, Over, Arc<AtomicU64>), StreamError> {
        match (self.role, to) {
            (Role::Server, _) => {
                let (slot, id, over) = self.open_own(room, to, kind, out)?;
                Ok((slot, id, over, Arc::new(AtomicU64::new(self.ceiling))))
            }
            (Role::Client, None) => {
                let (id, over, target) = self.open(now, room, kind, out)?;
                Ok((id.0.into(), id, over, target))
            }
            (Role::Client, Some(_)) => Err(StreamError::NotInRoom),
        }
    }
    pub(crate) fn push(
        &mut self,
        now: Instant,
        slot: u64,
        over: &Over,
        meta: (u32, u64, Option<(u32, FrameKind)>),
        data: &[u8],
        out: &mut Out,
    ) {
        match (self.role, u16::try_from(slot)) {
            (Role::Server, _) => self.say(slot, (meta.0, meta.1), data, out),
            (Role::Client, Ok(id)) => self.send(now, StreamId(id), over, meta, data, out),
            _ => {}
        }
    }
    fn close(&mut self, slot: u64, over: &Over, out: &mut Out) {
        // The flag tells a stream of an earlier session from one with the same id now.
        let found = match self.role {
            Role::Server => self.own.get(&slot).map(|o| &o.over),
            Role::Client => (u16::try_from(slot).ok())
                .and_then(|id| self.local.get(&id))
                .map(|l| &l.over),
        };
        if found.is_some_and(|o| Arc::ptr_eq(o, over)) {
            over.store(true, Relaxed);
            self.sweep(out);
        }
    }

    // ---- what a client does ----

    pub(crate) fn open(
        &mut self,
        now: Instant,
        room: RoomId,
        kind: StreamKind,
        out: &mut Out,
    ) -> Result<(StreamId, Over, Arc<AtomicU64>), StreamError> {
        let &(server, _) = self.rooms.get(&room).ok_or(StreamError::NotInRoom)?;
        if !self.knows(server, kind) {
            return Err(StreamError::Unsupported);
        }
        self.sweep(out);
        if self.local.len() >= self.most {
            return Err(StreamError::TooMany);
        }
        // All ids of a session used up.
        let id = self.last_id.checked_add(1).ok_or(StreamError::TooMany)?;
        if !CLIENT_OPENS.take(&mut self.spent, now) {
            return Err(StreamError::TooFast);
        }
        self.last_id = id;
        let over = Over::default();
        let start = (self.uplink.target() as u64).clamp(self.floor, self.ceiling);
        let target = Arc::new(AtomicU64::new(start));
        let local = Local {
            room,
            kind,
            over: over.clone(),
            target: target.clone(),
            advice: None,
            reported: (start, None),
            last_frame: None,
        };
        self.local.insert(id, local);
        let mut message = vec![OPEN];
        message.extend(room.0.to_be_bytes());
        message.extend(id.to_be_bytes());
        message.push(kind.byte());
        out.send(server, Channel::Messages, message);
        Ok((StreamId(id), over, target))
    }

    pub(crate) fn send(
        &mut self,
        now: Instant,
        id: StreamId,
        over: &Over,
        (number, micros, chain): (u32, u64, Option<(u32, FrameKind)>),
        data: &[u8],
        out: &mut Out,
    ) {
        // The flag tells a stream of an earlier session from one with the same id now.
        let Some(local) = self.local.get_mut(&id.0) else {
            return;
        };
        let Some(&(server, _)) = self.rooms.get(&local.room) else {
            return;
        };
        if !Arc::ptr_eq(&local.over, over) || data.len() > local.kind.max_frame() {
            return;
        }
        let kind = match local.kind {
            StreamKind::Voice => VOICE,
            StreamKind::Video => VIDEO,
            StreamKind::Data => QUICK,
        };
        let chain = chain.filter(|_| self.feedback);
        let mut message = Vec::with_capacity(17 + CHAIN + data.len());
        message.push(if chain.is_some() { CHAINED } else { kind });
        message.extend(local.room.0.to_be_bytes());
        message.extend(id.0.to_be_bytes());
        message.extend(number.to_be_bytes());
        message.extend(micros.to_be_bytes());
        if let Some((needs, frame)) = chain {
            message.extend(needs.to_be_bytes());
            message.push(frame.byte());
        }
        message.extend(data);
        self.pushed += message.len() as u64;
        local.last_frame = Some(now);
        out.send(server, local.kind.channel(), message);
    }

    /// Tell the other side about the streams that are over.
    fn sweep(&mut self, out: &mut Out) {
        let (members, quick) = (&self.members, &self.quick);
        self.own.retain(|_, o| {
            let over = o.over.load(Relaxed);
            for peer in own_listeners(members, quick, o, false).filter(|_| over) {
                out.send(
                    peer,
                    Channel::Messages,
                    over_now(o.room, MemberId::SERVER, o.id),
                );
            }
            !over
        });
        let rooms = &self.rooms;
        self.local.retain(|&id, l| {
            let over = l.over.load(Relaxed);
            if over && let Some(&(server, _)) = rooms.get(&l.room) {
                let mut message = vec![CLOSE];
                message.extend(l.room.0.to_be_bytes());
                message.extend(id.to_be_bytes());
                out.send(server, Channel::Messages, message);
            }
            !over
        });
    }

    /// Whether this peer may hear of such a stream. Another kind than it knows would end its
    /// session.
    fn knows(&self, peer: PeerId, kind: StreamKind) -> bool {
        kind != StreamKind::Data || self.quick.contains(&peer)
    }

    // ---- what a server does ----

    pub(crate) fn hear(
        &mut self,
        room: RoomId,
        kind: StreamKind,
        hear: Hear,
    ) -> Result<(), StreamError> {
        if self.role == Role::Client || self.ended_room(room) {
            return Err(StreamError::NotInRoom);
        }
        match hear {
            Hear::Off => self.ears.remove(&(room, kind.byte())),
            _ => self.ears.insert((room, kind.byte()), hear),
        };
        Ok(())
    }
    /// Nobody is in it, and it does not stay without.
    fn ended_room(&self, room: RoomId) -> bool {
        !self.kept.contains(&room) && members_of(&self.members, room).next().is_none()
    }
    /// Whether our own streams and `hear` stay when the room has no members. If not, and it has
    /// none, they end.
    pub(crate) fn keep(&mut self, room: RoomId, yes: bool) {
        if yes {
            self.kept.insert(room);
        } else if self.kept.remove(&room) && self.ended_room(room) {
            self.end_room(room);
        }
    }
    fn end_room(&mut self, room: RoomId) {
        self.end_own(|o| o.room == room);
        self.last_ids.remove(&(room, None));
        self.ears.retain(|ear, _| ear.0 != room);
    }
    fn end_own(&mut self, which: impl Fn(&Own) -> bool) {
        self.own.retain(|_, o| {
            let over = which(o);
            if over {
                o.over.store(true, Relaxed);
            }
            !over
        });
    }
    /// The members get nothing of this kind from each other.
    fn alone(&self, room: RoomId, kind: StreamKind) -> bool {
        self.ears.get(&(room, kind.byte())) == Some(&Hear::Alone)
    }

    fn open_own(
        &mut self,
        room: RoomId,
        to: Option<MemberId>,
        kind: StreamKind,
        out: &mut Out,
    ) -> Result<(u64, StreamId, Over), StreamError> {
        match to {
            Some(to) => {
                let member = self.members.get(&(room, to));
                let peer = member.ok_or(StreamError::NotInRoom)?.peer;
                if !self.knows(peer, kind) {
                    return Err(StreamError::Unsupported);
                }
            }
            None if self.ended_room(room) => {
                return Err(StreamError::NotInRoom);
            }
            None => {}
        }
        // Video needs an answer to requests for key frames, and a bit rate.
        if kind == StreamKind::Video {
            return Err(StreamError::Unsupported);
        }
        self.sweep(out);
        let same = self.own.values().filter(|o| o.room == room && o.to == to);
        let used: Vec<_> = same.map(|o| o.id).collect();
        if used.len() >= self.most {
            return Err(StreamError::TooMany);
        }
        let last = self.last_ids.entry((room, to)).or_default();
        let id = loop {
            *last = *last % (FOR_ONE - 1) + 1;
            let id = *last + if to.is_some() { FOR_ONE } else { 0 };
            if !used.contains(&id) {
                break id;
            }
        };
        self.last_slot += 1;
        let own = Own {
            room,
            id,
            kind,
            to,
            heard_by: None,
            over: Over::default(),
        };
        for peer in own_listeners(&self.members, &self.quick, &own, false) {
            out.send(
                peer,
                Channel::Messages,
                opened(room, MemberId::SERVER, id, kind),
            );
        }
        let over = own.over.clone();
        self.own.insert(self.last_slot, own);
        Ok((self.last_slot, StreamId(id), over))
    }

    fn say(&mut self, slot: u64, (number, micros): (u32, u64), data: &[u8], out: &mut Out) {
        // A slot is never used again.
        let Some(own) = self.own.get(&slot) else {
            return;
        };
        let mut message = Vec::with_capacity(HEADER + data.len());
        message.push(plain(own.kind));
        message.extend(own.room.0.to_be_bytes());
        message.extend(MemberId::SERVER.0.to_be_bytes());
        message.extend(own.id.to_be_bytes());
        message.extend(number.to_be_bytes());
        message.extend(micros.to_be_bytes());
        message.extend(data);
        for peer in own_listeners(&self.members, &self.quick, own, true) {
            if let Some(listener) = self.listeners.get_mut(&peer) {
                listener.offered += message.len() as u64;
            }
            out.send(peer, own.kind.channel(), message.clone());
        }
    }

    pub(crate) fn route(
        &mut self,
        room: RoomId,
        member: MemberId,
        stream: Option<StreamId>,
        route: Route,
    ) {
        if member == MemberId::SERVER {
            let own = self.own.values_mut().find(|o| {
                o.room == room && o.to.is_none() && stream.is_some_and(|stream| stream.0 == o.id)
            });
            if let Some(own) = own {
                own.heard_by = listeners(route);
            }
            return;
        }
        let Some(m) = self.members.get_mut(&(room, member)) else {
            return;
        };
        let Some(stream) = stream else {
            m.heard_by = listeners(route);
            return;
        };
        let source = self
            .speakers
            .get_mut(&m.peer)
            .and_then(|s| s.sources.get_mut(&stream.0));
        if let Some(source) = source
            && source.room == room
        {
            source.heard_by = Some(listeners(route));
        }
    }

    fn client_said(
        &mut self,
        now: Instant,
        peer: PeerId,
        kind: u8,
        body: &[u8],
        out: &mut Out,
    ) -> Result<(), Violation> {
        let mut r = Reader(body);
        let room = RoomId(r.u16().ok_or(Violation)?);
        let id = r.u16().ok_or(Violation)?;
        match kind {
            OPEN => {
                let kind = r.u8().and_then(StreamKind::from_byte).ok_or(Violation)?;
                if !r.0.is_empty() {
                    return Err(Violation);
                }
                self.opened(now, peer, room, id, kind, out)
            }
            CLOSE => {
                if !r.0.is_empty() {
                    return Err(Violation);
                }
                let speaker = self.speakers.get_mut(&peer).ok_or(Violation)?;
                // The open came before on the same channel.
                if id > speaker.opened {
                    return Err(Violation);
                }
                self.close_later(now, peer, room, id, out);
                Ok(())
            }
            VOICE | VIDEO | CHAINED | QUICK => {
                let media = match kind {
                    VOICE => StreamKind::Voice,
                    QUICK => StreamKind::Data,
                    _ => StreamKind::Video,
                };
                let header = r.bytes(12).ok_or(Violation)?;
                let chain = match kind {
                    CHAINED => {
                        let chain = r.bytes(CHAIN).ok_or(Violation)?;
                        FrameKind::from_byte(chain[4]).ok_or(Violation)?;
                        Some(chain)
                    }
                    _ => None,
                };
                let max = media.max_frame() - chain.map_or(0, |_| CHAIN);
                if id == 0 || r.0.len() > max {
                    return Err(Violation);
                }
                self.relay(now, peer, room, id, media, (header, chain), r.0, out)
            }
            NEED_KEY => {
                let member = MemberId(r.u32().ok_or(Violation)?);
                if !r.0.is_empty() {
                    return Err(Violation);
                }
                self.ask_key(now, peer, room, member, id, out);
                Ok(())
            }
            _ => Err(Violation),
        }
    }

    /// A listener cannot go on without a key frame. Only one that hears the stream may
    /// say so, and the sender hears of it now and then, however many ask.
    fn ask_key(
        &mut self,
        now: Instant,
        peer: PeerId,
        room: RoomId,
        member: MemberId,
        id: u16,
        out: &mut Out,
    ) {
        let Some(&listener) = self.seats.get(&(peer, room)) else {
            return;
        };
        let Some(sender) = self.members.get(&(room, member)) else {
            return;
        };
        // Its requests would only make the sender spend more for nothing.
        let hopeless = self.listeners.get(&peer).is_some_and(|l| l.hopeless);
        if hopeless || !self.modern.contains(&sender.peer) {
            return;
        }
        let speaker = self.speakers.get_mut(&sender.peer);
        let Some(source) = speaker.and_then(|s| s.sources.get_mut(&id)) else {
            return;
        };
        let heard_by = source.heard_by.as_ref().unwrap_or(&sender.heard_by);
        if source.room != room
            || source.kind != StreamKind::Video
            || source.muted
            || heard_by.as_ref().is_some_and(|l| !l.contains(&listener))
            || source.asked.is_some_and(|at| now < at + KEY_AGAIN)
        {
            return;
        }
        source.asked = Some(now);
        let mut message = vec![KEY_WANTED];
        message.extend(room.0.to_be_bytes());
        message.extend(id.to_be_bytes());
        out.send(sender.peer, Channel::Messages, message);
    }

    fn opened(
        &mut self,
        now: Instant,
        peer: PeerId,
        room: RoomId,
        id: u16,
        kind: StreamKind,
        out: &mut Out,
    ) -> Result<(), Violation> {
        let speaker = self.speakers.entry(peer).or_default();
        if id <= speaker.opened {
            return Err(Violation);
        }
        speaker.opened = id;
        if let Some(source) = speaker.sources.get(&id) {
            // Its frames came first.
            let same = source.kind == kind && source.room == room;
            return same.then_some(()).ok_or(Violation);
        }
        // Too many is refused and not punished: the other side may allow more than we do.
        let open = speaker.live().filter(|&(&other, _)| other <= id).count();
        if open < self.most && speaker.live().count() < 2 * self.most {
            self.add(now, peer, room, id, kind, out);
        }
        Ok(())
    }

    /// Keep a new stream and tell the room, if the peer is in it.
    fn add(
        &mut self,
        now: Instant,
        peer: PeerId,
        room: RoomId,
        id: u16,
        kind: StreamKind,
        out: &mut Out,
    ) {
        // Not in the room any more.
        let Some(&member) = self.seats.get(&(peer, room)) else {
            return;
        };
        let Some(era) = self.members.get(&(room, member)).map(|m| m.era) else {
            return;
        };
        let secret = self.alone(room, kind);
        let speaker = self.speakers.entry(peer).or_default();
        let muted = !SERVER_OPENS.take(&mut speaker.spent, now);
        let source = Source {
            room,
            era,
            member,
            kind,
            heard_by: None,
            muted,
            secret,
            closing: None,
            bytes: 0,
            rate: 0.0,
            last_frame: None,
            advised: None,
            asked: None,
        };
        speaker.sources.insert(id, source);
        if muted {
            return;
        }
        for (&(_, other), m) in members_of(&self.members, room) {
            if !secret && other != member && self.knows(m.peer, kind) {
                out.send(m.peer, Channel::Messages, opened(room, member, id, kind));
            }
        }
        out.event(Event::StreamOpened {
            room: self.room(room, era),
            from: member,
            stream: StreamId(id),
            kind,
        });
    }

    fn close_later(&mut self, now: Instant, peer: PeerId, room: RoomId, id: u16, out: &mut Out) {
        let Some(speaker) = self.speakers.get_mut(&peer) else {
            return;
        };
        let source = speaker.sources.get_mut(&id);
        let Some(source) = source.filter(|s| s.room == room && s.closing.is_none()) else {
            return;
        };
        let end = now + LINGER;
        source.closing = Some(end);
        self.lingering.insert((end, peer, id));
        // Only so many may linger. The one that has longest ends now.
        let closing = (speaker.sources.iter()).filter_map(|(&id, s)| Some((s.closing?, id)));
        if closing.clone().count() > self.most
            && let Some((end, id)) = closing.min()
        {
            self.lingering.remove(&(end, peer, id));
            self.remove(peer, id, out);
        }
    }

    fn remove(&mut self, peer: PeerId, id: u16, out: &mut Out) {
        let speaker = self.speakers.get_mut(&peer);
        if let Some(source) = speaker.and_then(|s| s.sources.remove(&id)) {
            self.ended(id, &source, out);
        }
    }

    /// End the streams that have lingered long enough. Returns when the next one has.
    fn expire(&mut self, now: Instant, out: &mut Out) -> Option<Instant> {
        while let Some(&(end, peer, id)) = self.lingering.first() {
            if end > now {
                return Some(end);
            }
            self.lingering.pop_first();
            // It may be gone already, with its member.
            let speaker = self.speakers.get(&peer);
            if speaker.is_some_and(|s| s.sources.get(&id).is_some_and(|s| s.closing == Some(end))) {
                self.remove(peer, id, out);
            }
        }
        None
    }

    fn ended(&self, id: u16, source: &Source, out: &mut Out) {
        if source.muted {
            return;
        }
        let (room, member) = (source.room, source.member);
        // A frame may have told of it once others were allowed to hear it.
        let quiet = source.secret && self.alone(room, source.kind);
        for (&(_, other), m) in members_of(&self.members, room) {
            if !quiet && other != member && self.knows(m.peer, source.kind) {
                out.send(m.peer, Channel::Messages, over_now(room, member, id));
            }
        }
        out.event(Event::StreamClosed {
            room: self.room(room, source.era),
            from: member,
            stream: StreamId(id),
        });
    }

    #[allow(clippy::too_many_arguments)]
    fn relay(
        &mut self,
        now: Instant,
        peer: PeerId,
        room: RoomId,
        id: u16,
        kind: StreamKind,
        (header, chain): (&[u8], Option<&[u8]>),
        data: &[u8],
        out: &mut Out,
    ) -> Result<(), Violation> {
        let speaker = self.speakers.entry(peer).or_default();
        if !speaker.sources.contains_key(&id) {
            // It may have overtaken its open. Only so many can be ahead.
            let ahead = id > speaker.opened
                && speaker.live().count() < 2 * self.most
                && speaker.sources.range(speaker.opened + 1..).count() < self.most;
            if ahead {
                self.add(now, peer, room, id, kind, out);
            }
        }
        let Some(speaker) = self.speakers.get_mut(&peer) else {
            return Ok(());
        };
        let Some(source) = speaker.sources.get(&id) else {
            return Ok(());
        };
        if source.kind != kind {
            return Err(Violation);
        }
        if source.room != room || source.muted || source.over(now) {
            return Ok(());
        }
        let size = HEADER + chain.map_or(0, <[u8]>::len) + data.len();
        if !speaker.afford(now, size) {
            return Ok(());
        }
        let Some(source) = speaker.sources.get_mut(&id) else {
            return Ok(());
        };
        let member = source.member;
        if kind == StreamKind::Video {
            source.bytes += size as u64;
            source.last_frame = Some(now);
        }
        let Some(sender) = self.members.get(&(room, member)) else {
            return Ok(());
        };
        if self.ears.contains_key(&(room, kind.byte()))
            && let (Some(number), Some(micros)) = {
                let mut header = Reader(header);
                (header.u32(), header.u64())
            }
        {
            let frame = Frame {
                number,
                captured_at: Duration::from_micros(micros),
                data: data.to_vec(),
            };
            let name = Room {
                id: room,
                handle: self.unattached.at(source.era),
            };
            out.event(heard(name, (room, member, id), kind, frame));
        }
        if self.ears.get(&(room, kind.byte())) == Some(&Hear::Alone) {
            return Ok(());
        }
        let heard_by = source.heard_by.as_ref().unwrap_or(&sender.heard_by);
        // One message for those that know of chains, and one for those that do not.
        let build = |kind: u8, chain: Option<&[u8]>| {
            let mut message = Vec::with_capacity(size);
            message.push(kind);
            message.extend(room.0.to_be_bytes());
            message.extend(member.0.to_be_bytes());
            message.extend(id.to_be_bytes());
            message.extend(header);
            message.extend(chain.unwrap_or_default());
            message.extend(data);
            message
        };
        let (mut old, mut new) = (None, None);
        // One copy for every listener.
        hearers(&self.members, room, heard_by).for_each(|(other, m)| {
            let deaf = kind == StreamKind::Data && !self.quick.contains(&m.peer);
            if other == member || deaf {
                return;
            }
            let listener = self.listeners.get_mut(&m.peer);
            let message = match chain {
                Some(chain) if self.modern.contains(&m.peer) => {
                    new.get_or_insert_with(|| build(HEARD_CHAINED, Some(chain)))
                }
                _ => old.get_or_insert_with(|| build(plain(kind), None)),
            };
            if let Some(listener) = listener {
                listener.offered += message.len() as u64;
            }
            out.send(m.peer, kind.channel(), message.clone());
        });
        Ok(())
    }

    // ---- the bit rate ----

    /// The counters of a session, sampled now and then.
    pub(crate) fn measured(&mut self, now: Instant, peer: PeerId, stats: &velark_native::Stats) {
        let rate = |bytes: u64, since: Option<Instant>| {
            let passed = since.map(|at| now.saturating_duration_since(at).as_secs_f64());
            passed
                .filter(|&s| s > 0.0)
                .map_or(0.0, |s| bytes as f64 * 8.0 / s)
        };
        match self.role {
            Role::Server => {
                let (floor, ceiling) = (self.floor, self.ceiling);
                let listener = self.listeners.entry(peer).or_insert_with(|| Listener {
                    estimator: Estimator::new(floor, ceiling),
                    offered: 0,
                    hopeless: false,
                    sampled: None,
                });
                let used = rate(std::mem::take(&mut listener.offered), listener.sampled);
                listener.sampled = Some(now);
                listener.estimator.update(now, stats, used);
            }
            Role::Client => {
                let used = rate(std::mem::take(&mut self.pushed), self.sampled);
                self.sampled = Some(now);
                self.uplink.update(now, stats, used);
            }
        }
    }

    /// Work out what each video stream may use, after all sessions were sampled.
    pub(crate) fn advise(&mut self, now: Instant, out: &mut Out) {
        match self.role {
            Role::Server => self.advise_senders(now, out),
            Role::Client => self.follow_advice(now, out),
        }
    }

    fn advise_senders(&mut self, now: Instant, out: &mut Out) {
        let before = self.advise_at;
        if before.is_some_and(|at| now < at + ADVISE_EVERY) {
            return;
        }
        self.advise_at = Some(now);
        let passed = before.map_or(ADVISE_EVERY, |at| now - at).as_secs_f64();

        // Every video stream that is sending, with those who hear it.
        let mut streams = Vec::new();
        for (&peer, speaker) in &mut self.speakers {
            for (&id, s) in &mut speaker.sources {
                let rate = std::mem::take(&mut s.bytes) as f64 * 8.0 / passed;
                s.rate = if s.rate == 0.0 {
                    rate
                } else {
                    (s.rate + rate) / 2.0
                };
                let sending = s.last_frame.is_some_and(|at| now < at + ACTIVE);
                if s.kind != StreamKind::Video || s.muted || !sending {
                    continue;
                }
                let Some(sender) = self.members.get(&(s.room, s.member)) else {
                    continue;
                };
                let alone = self.ears.get(&(s.room, s.kind.byte())) == Some(&Hear::Alone);
                let heard_by = s.heard_by.as_ref().unwrap_or(&sender.heard_by);
                let listeners: Vec<PeerId> = members_of(&self.members, s.room)
                    .filter(|&(&(_, m), _)| {
                        !alone && m != s.member && heard_by.as_ref().is_none_or(|l| l.contains(&m))
                    })
                    .map(|(_, m)| m.peer)
                    .collect();
                streams.push((peer, id, s.room, s.rate, listeners));
            }
        }
        // How many streams share the way to each listener, and how much they are.
        let mut load: BTreeMap<PeerId, (u32, f64)> = BTreeMap::new();
        for (.., rate, listeners) in &streams {
            for peer in listeners {
                let load = load.entry(*peer).or_default();
                load.0 += 1;
                load.1 += rate;
            }
        }
        // A key frame would not reach one that is full with less than half of what there is.
        for (peer, listener) in &mut self.listeners {
            let (count, demand) = load.get(peer).copied().unwrap_or_default();
            listener.estimator.shared_by(count);
            let way = &listener.estimator;
            listener.hopeless = way.full(now) && way.target() < demand / 2.0;
        }
        for (peer, id, room, _, listeners) in streams {
            if !self.modern.contains(&peer) {
                continue;
            }
            let shares = listeners.iter().filter_map(|p| {
                let target = self.listeners.get(p)?.estimator.target();
                Some(target / f64::from(load.get(p)?.0))
            });
            let bits = for_listeners(shares.collect()).map_or(self.ceiling, |b| b as u64);
            let bits = bits.clamp(self.floor, self.ceiling);
            let Some(s) = (self.speakers.get_mut(&peer)).and_then(|s| s.sources.get_mut(&id))
            else {
                continue;
            };
            if let Some((said, at)) = s.advised
                && said.abs_diff(bits) <= said / 20
                && now < at + REPEAT_AFTER
            {
                continue;
            }
            s.advised = Some((bits, now));
            let mut message = vec![BITRATE];
            message.extend(room.0.to_be_bytes());
            message.extend(id.to_be_bytes());
            message.extend(u32::try_from(bits).unwrap_or(u32::MAX).to_be_bytes());
            out.send(peer, Channel::Messages, message);
        }
    }

    fn follow_advice(&mut self, now: Instant, out: &mut Out) {
        let sending = |l: &Local| {
            l.kind == StreamKind::Video && l.last_frame.is_some_and(|at| now < at + ACTIVE)
        };
        let count = self.local.values().filter(|l| sending(l)).count().max(1);
        self.uplink.shared_by(count as u32);
        let share = self.uplink.target() as u64 / count as u64;
        for (&id, local) in &mut self.local {
            if local.kind != StreamKind::Video {
                continue;
            }
            let bits = share.min(local.advice.unwrap_or(self.ceiling));
            let bits = bits.clamp(self.floor, self.ceiling);
            local.target.store(bits, Relaxed);
            // Told when it has moved by a tenth, and not more often than every half
            // second unless it is a fall.
            let (said, at) = local.reported;
            let fell = bits < said - said / 10;
            let rose = bits > said + said / 10 && at.is_none_or(|at| now >= at + ADVISE_EVERY);
            if !(fell || rose) {
                continue;
            }
            let Some(&(_, era)) = self.rooms.get(&local.room) else {
                continue;
            };
            local.reported = (bits, Some(now));
            out.event(Event::Bitrate {
                room: Room {
                    id: local.room,
                    handle: self.unattached.at(era),
                },
                stream: StreamId(id),
                bits_per_second: bits,
            });
        }
    }

    fn stats(&self, key: Key) -> Option<StreamStats> {
        let s = self.incoming.get(&key)?;
        let mut stats = s.stats;
        stats.late += s.voice.late + s.chain.counts.late;
        stats.skipped = s.chain.counts.skipped;
        // What came late or was held back is not lost as well.
        stats.lost = stats.lost.saturating_sub(stats.late + stats.skipped);
        if s.kind == StreamKind::Voice {
            stats.delay = s.voice.delay();
        }
        Some(stats)
    }

    /// A member left: its streams are over, and it hears nothing any more.
    fn left(&mut self, peer: PeerId, room: RoomId, out: &mut Out) {
        let Some(member) = self.seats.remove(&(peer, room)) else {
            return;
        };
        self.members.remove(&(room, member));
        self.last_ids.remove(&(room, Some(member)));
        self.end_own(|o| o.room == room && o.to == Some(member));
        if self.ended_room(room) {
            self.end_room(room);
        }
        let Some(speaker) = self.speakers.get_mut(&peer) else {
            return;
        };
        let ids: Vec<_> = (speaker.sources.iter())
            .filter(|(_, s)| s.room == room)
            .map(|(&id, _)| id)
            .collect();
        let sources: Vec<_> = (ids.iter())
            .filter_map(|id| speaker.sources.remove_entry(id))
            .collect();
        for (id, source) in sources {
            self.ended(id, &source, out);
        }
    }

    fn entered(&mut self, m: Membership, out: &mut Out) {
        let Membership {
            peer,
            room,
            member,
            era,
            ..
        } = m;
        self.seats.insert((peer, room), member);
        let new = Member {
            peer,
            era,
            heard_by: None,
        };
        self.members.insert((room, member), new);
        // Tell the newcomer who is already talking.
        for o in self.own.values() {
            if o.room == room && o.to.is_none() && self.knows(peer, o.kind) {
                let message = opened(room, MemberId::SERVER, o.id, o.kind);
                out.send(peer, Channel::Messages, message);
            }
        }
        for (&(_, other), m) in members_of(&self.members, room) {
            let Some(speaker) = self.speakers.get(&m.peer).filter(|_| other != member) else {
                continue;
            };
            for (&id, s) in &speaker.sources {
                let told = !s.muted && !self.alone(room, s.kind);
                if s.room == room && told && self.knows(peer, s.kind) {
                    out.send(peer, Channel::Messages, opened(room, other, id, s.kind));
                }
            }
        }
    }

    // ---- what a client hears ----

    fn server_said(
        &mut self,
        now: Instant,
        kind: u8,
        body: &[u8],
        out: &mut Out,
    ) -> Result<(), Violation> {
        if matches!(kind, KEY_WANTED | BITRATE) {
            return self.told(kind, body, out);
        }
        let mut r = Reader(body);
        let room = RoomId(r.u16().ok_or(Violation)?);
        let member = MemberId(r.u32().ok_or(Violation)?);
        let key = (room, member, r.u16().ok_or(Violation)?);
        let inside = self.rooms.contains_key(&room);
        match kind {
            OPENED => {
                let media = r.u8().and_then(StreamKind::from_byte).ok_or(Violation)?;
                if !r.0.is_empty() {
                    return Err(Violation);
                }
                if inside {
                    self.incoming(now, key, media, out);
                }
            }
            CLOSED => {
                if !r.0.is_empty() {
                    return Err(Violation);
                }
                if inside {
                    self.finish(now, key);
                }
            }
            HEARD_VOICE | HEARD_VIDEO | HEARD_CHAINED | HEARD_DATA => {
                let media = match kind {
                    HEARD_VOICE => StreamKind::Voice,
                    HEARD_DATA => StreamKind::Data,
                    _ => StreamKind::Video,
                };
                let number = r.u32().ok_or(Violation)?;
                let micros = r.u64().ok_or(Violation)?;
                let chain = match kind {
                    HEARD_CHAINED => {
                        let needs = r.u32().ok_or(Violation)?;
                        let frame = r.u8().and_then(FrameKind::from_byte).ok_or(Violation)?;
                        Some((needs, frame))
                    }
                    _ => None,
                };
                if r.0.len() > media.max_frame() {
                    return Err(Violation);
                }
                if !inside {
                    return Ok(());
                }
                let Some(stream) = self.incoming(now, key, media, out) else {
                    return Ok(());
                };
                let frame = Frame {
                    number,
                    captured_at: Duration::from_micros(micros),
                    data: r.0.to_vec(),
                };
                if stream.closing.is_some_and(|end| end <= now) {
                    return Ok(());
                }
                if media == StreamKind::Voice {
                    stream.voice.push(now, frame);
                } else if let Some((needs, kind)) = chain {
                    let mut show = vec![];
                    stream.chain.push(now, frame, needs, kind, &mut show);
                    for frame in show {
                        stream.hand_over(key, media, frame, out);
                    }
                } else if media == StreamKind::Data || stream.last.is_none_or(|n| newer(number, n))
                {
                    stream.hand_over(key, media, frame, out);
                } else {
                    stream.stats.late += 1;
                }
            }
            _ => return Err(Violation),
        }
        Ok(())
    }

    /// A word about one of our own streams.
    fn told(&mut self, kind: u8, body: &[u8], out: &mut Out) -> Result<(), Violation> {
        let mut r = Reader(body);
        let room = RoomId(r.u16().ok_or(Violation)?);
        let id = r.u16().ok_or(Violation)?;
        let bits = match kind {
            BITRATE => Some(r.u32().ok_or(Violation)?),
            _ => None,
        };
        if !r.0.is_empty() {
            return Err(Violation);
        }
        // It may have been closed meanwhile.
        let Some(local) = self
            .local
            .get_mut(&id)
            .filter(|l| l.room == room && l.kind == StreamKind::Video)
        else {
            return Ok(());
        };
        if let Some(bits) = bits {
            local.advice = Some(u64::from(bits).clamp(self.floor, self.ceiling));
        } else if let Some(&(_, era)) = self.rooms.get(&room) {
            out.event(Event::KeyFrameWanted {
                room: self.room(room, era),
                stream: StreamId(id),
            });
        }
        Ok(())
    }

    /// The stream of somebody else, new if need be. `None` if it was closed, or the server
    /// says one thing and then another about it.
    fn incoming(
        &mut self,
        now: Instant,
        key: Key,
        kind: StreamKind,
        out: &mut Out,
    ) -> Option<&mut Incoming> {
        if !self.incoming.contains_key(&key) {
            self.rooms.get(&key.0)?;
            if self.closed.contains(&key) {
                return None;
            }
            if self.incoming.len() >= self.most_incoming {
                // Make room by giving up the one that has been silent the longest.
                let quiet = self.incoming.iter().min_by_key(|(_, s)| s.heard);
                let quiet = *quiet?.0;
                if let Some(old) = self.incoming.remove(&quiet) {
                    out.event(closed(old.room, quiet));
                    if old.closing.is_some() {
                        self.remember(quiet);
                    }
                }
            }
            let &(_, era) = self.rooms.get(&key.0)?;
            let room = self.room(key.0, era);
            let new = Incoming {
                room: room.clone(),
                kind,
                voice: Jitter::default(),
                chain: Chain::default(),
                last: None,
                stats: StreamStats::default(),
                heard: now,
                closing: None,
            };
            self.incoming.insert(key, new);
            let (_, from, stream) = key;
            out.event(Event::StreamOpened {
                room,
                from,
                stream: StreamId(stream),
                kind,
            });
        }
        let stream = self.incoming.get_mut(&key).filter(|s| s.kind == kind)?;
        stream.heard = now;
        Some(stream)
    }

    /// The sender closed a stream. Late frames are still welcome for a moment.
    fn finish(&mut self, now: Instant, key: Key) {
        match self.incoming.get_mut(&key) {
            Some(s) => {
                s.closing.get_or_insert(now + LINGER);
            }
            None => self.remember(key),
        }
    }
    fn remember(&mut self, key: Key) {
        if self.closed.contains(&key) {
            return;
        }
        if self.closed.len() >= REMEMBERED {
            self.closed.pop_front();
        }
        self.closed.push_back(key);
    }

    /// This client left a room.
    fn leave(&mut self, room: RoomId, out: &mut Out) {
        self.rooms.remove(&room);
        self.local.retain(|_, l| {
            if l.room == room {
                l.over.store(true, Relaxed);
            }
            l.room != room
        });
        self.incoming.retain(|&key, stream| {
            if key.0 == room {
                out.event(closed(stream.room.clone(), key));
            }
            key.0 != room
        });
        self.closed.retain(|key| key.0 != room);
    }

    fn play(&mut self, now: Instant, out: &mut Out) -> Option<Instant> {
        let mut next: Option<Instant> = None;
        let mut done = vec![];
        for (&key, stream) in &mut self.incoming {
            while let Some(frame) = stream.voice.pop(now) {
                stream.hand_over(key, StreamKind::Voice, frame, out);
            }
            if stream.chain.tick(now)
                && self.feedback
                && let Some(&(server, _)) = self.rooms.get(&key.0)
            {
                let (room, member, id) = key;
                let mut message = vec![NEED_KEY];
                message.extend(room.0.to_be_bytes());
                message.extend(id.to_be_bytes());
                message.extend(member.0.to_be_bytes());
                out.send(server, Channel::Messages, message);
            }
            let mut wake = [stream.voice.wake(), stream.chain.wake()]
                .into_iter()
                .flatten()
                .min();
            match stream.closing {
                Some(end) if end > now => wake = Some(wake.map_or(end, |w| w.min(end))),
                Some(_) if wake.is_none() => done.push(key),
                _ => {}
            }
            next = [next, wake].into_iter().flatten().min();
        }
        for key in done {
            if let Some(stream) = self.incoming.remove(&key) {
                out.event(closed(stream.room, key));
            }
            self.remember(key);
        }
        next
    }
}

impl Incoming {
    /// Give one frame to the application and count what was passed over.
    fn hand_over(&mut self, key: Key, kind: StreamKind, frame: Frame, out: &mut Out) {
        if let Some(last) = self.last {
            if !newer(frame.number, last) {
                // Data that was overtaken, and counted as lost by what did that.
                self.stats.lost = self.stats.lost.saturating_sub(1);
                self.stats.played += 1;
                return out.event(heard(self.room.clone(), key, kind, frame));
            }
            let gap = frame.number.wrapping_sub(last).wrapping_sub(1);
            // A huge one is a sender that jumped, not so many frames.
            self.stats.lost += u64::from(gap.min(1000));
        }
        self.last = Some(frame.number);
        self.stats.played += 1;
        out.event(heard(self.room.clone(), key, kind, frame));
    }
}

/// Those of a room who hear a stream, in order. When they were named, nobody else is looked at:
/// in a large room most members may be out of earshot.
fn hearers<'a>(
    members: &'a BTreeMap<(RoomId, MemberId), Member>,
    room: RoomId,
    heard_by: &'a Listeners,
) -> impl Iterator<Item = (MemberId, &'a Member)> {
    let everyone = heard_by.is_none().then(|| members_of(members, room));
    let everyone = everyone.into_iter().flatten().map(|(&(_, id), m)| (id, m));
    let named = heard_by.iter().flatten();
    everyone.chain(named.filter_map(move |&id| Some((id, members.get(&(room, id))?))))
}
fn members_of(
    members: &BTreeMap<(RoomId, MemberId), Member>,
    room: RoomId,
) -> impl Iterator<Item = (&(RoomId, MemberId), &Member)> {
    members.range((room, MemberId(0))..=(room, MemberId(u32::MAX)))
}
/// Those that a stream of the server is for, and with `now` only those that hear it.
fn own_listeners<'a>(
    members: &'a BTreeMap<(RoomId, MemberId), Member>,
    quick: &'a BTreeSet<PeerId>,
    own: &'a Own,
    now: bool,
) -> impl Iterator<Item = PeerId> + 'a {
    let range = match own.to {
        Some(to) => (own.room, to)..=(own.room, to),
        None => (own.room, MemberId(0))..=(own.room, MemberId(u32::MAX)),
    };
    let hears =
        move |member: &MemberId| !now || own.heard_by.as_ref().is_none_or(|l| l.contains(member));
    (members.range(range))
        .filter(move |((_, member), m)| {
            hears(member) && (own.kind != StreamKind::Data || quick.contains(&m.peer))
        })
        .map(|(_, m)| m.peer)
}
/// The message that carries a frame to those that hear it.
fn plain(kind: StreamKind) -> u8 {
    match kind {
        StreamKind::Voice => HEARD_VOICE,
        StreamKind::Video => HEARD_VIDEO,
        StreamKind::Data => HEARD_DATA,
    }
}
fn over_now(room: RoomId, member: MemberId, id: u16) -> Vec<u8> {
    let mut message = vec![CLOSED];
    message.extend(room.0.to_be_bytes());
    message.extend(member.0.to_be_bytes());
    message.extend(id.to_be_bytes());
    message
}
fn opened(room: RoomId, member: MemberId, id: u16, kind: StreamKind) -> Vec<u8> {
    let mut message = vec![OPENED];
    message.extend(room.0.to_be_bytes());
    message.extend(member.0.to_be_bytes());
    message.extend(id.to_be_bytes());
    message.push(kind.byte());
    message
}
fn heard(room: Room, (_, from, stream): Key, kind: StreamKind, frame: Frame) -> Event {
    Event::Stream {
        room,
        from,
        stream: StreamId(stream),
        kind,
        frame,
    }
}
fn closed(room: Room, (_, from, stream): Key) -> Event {
    Event::StreamClosed {
        room,
        from,
        stream: StreamId(stream),
    }
}

impl Part for Streams {
    fn came(&mut self, _now: Instant, peer: PeerId, agreed: &Agreed, _out: &mut Out) {
        if agreed.features & DATA != 0 {
            self.quick.insert(peer);
        }
        let modern = agreed.features & VIDEO_FEEDBACK != 0;
        match self.role {
            Role::Server if modern => {
                self.modern.insert(peer);
            }
            Role::Server => {}
            Role::Client => self.feedback = modern,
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
        match self.role {
            Role::Server => self.client_said(now, from, kind, body, out),
            Role::Client => self.server_said(now, kind, body, out),
        }
    }
    fn moved(&mut self, _now: Instant, m: Membership, out: &mut Out) {
        match (self.role, m.inside) {
            (Role::Server, true) => self.entered(m, out),
            (Role::Server, false) => self.left(m.peer, m.room, out),
            (Role::Client, true) => {
                self.rooms.insert(m.room, (m.peer, m.era));
            }
            (Role::Client, false) => self.leave(m.room, out),
        }
    }
    fn tick(&mut self, now: Instant, out: &mut Out) -> Option<Instant> {
        self.sweep(out);
        match self.role {
            Role::Server => self.expire(now, out),
            Role::Client => self.play(now, out),
        }
    }
    fn gone(&mut self, _now: Instant, peer: PeerId, out: &mut Out) {
        self.quick.remove(&peer);
        match self.role {
            Role::Server => {
                let rooms: Vec<_> = (self
                    .seats
                    .range((peer, RoomId(0))..=(peer, RoomId(u16::MAX))))
                .map(|(&(_, room), _)| room)
                .collect();
                for room in rooms {
                    self.left(peer, room, out);
                }
                self.speakers.remove(&peer);
                self.modern.remove(&peer);
                self.listeners.remove(&peer);
            }
            Role::Client => {
                let rooms: Vec<_> = self.rooms.keys().copied().collect();
                for room in rooms {
                    self.leave(room, out);
                }
                // The next session starts over. Old handles are already marked as over.
                self.last_id = 0;
                self.spent = None;
                self.uplink = Estimator::new(self.floor, self.ceiling);
                (self.pushed, self.sampled, self.feedback) = (0, None, false);
            }
        }
    }
}

#[cfg(test)]
impl Streams {
    pub(crate) fn test_open(&mut self, now: Instant, room: RoomId, out: &mut Out) {
        self.open(now, room, StreamKind::Video, out).unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Identity, Node,
        jitter::MAX_DELAY,
        sim::{Link, Pipe, World},
    };
    use velark_native::PublicKey;

    const ROOM: RoomId = RoomId(1);
    const MS: Duration = Duration::from_millis(1);

    fn member(i: usize) -> MemberId {
        MemberId(i as u32 * 10)
    }

    #[test]
    fn a_route_reaches_only_who_is_in_the_room() {
        let mut members = BTreeMap::new();
        for (room, i) in [(1, 1), (1, 2), (1, 4), (2, 3), (2, 4)] {
            let peer = PeerId(room * 10 + i);
            let m = Member {
                peer,
                era: 0,
                heard_by: None,
            };
            members.insert((RoomId(room as u16), MemberId(i as u32)), m);
        }
        let peers = |route| {
            let heard_by = listeners(route);
            let peers = hearers(&members, ROOM, &heard_by).map(|(id, m)| (id.0, m.peer.0));
            peers.collect::<Vec<_>>()
        };
        assert_eq!(peers(Route::Everyone), [(1, 11), (2, 12), (4, 14)]);
        // The third is only in the other room, the ninth in none, and one is named twice.
        let named = [9, 4, 3, 1, 4].map(MemberId).to_vec();
        assert_eq!(peers(Route::Only(named)), [(1, 11), (4, 14)]);
        assert_eq!(peers(Route::Only(vec![])), []);
    }

    /// A server and clients that are all in one room, without the part that would do this.
    struct Call {
        w: World,
        /// The server's name for each client, and the client's for the server.
        peers: Vec<(PeerId, PeerId)>,
        /// What each node has heard, and when.
        heard: Vec<Vec<(Instant, Event)>>,
    }
    impl Call {
        fn new(seed: u64, clients: usize, link: Link) -> Self {
            Self::with_old(seed, clients, link, &[])
        }
        /// The nodes in `old` are from before there were any features.
        fn with_old(seed: u64, clients: usize, link: Link, old: &[usize]) -> Self {
            let mut w = World::new(seed, clients, link);
            for &i in old {
                w.nodes[i].hub.without_features();
            }
            let connected = |e: &Event| match e {
                Event::Connected { peer, .. } => Some(*peer),
                _ => None,
            };
            let mut peers = vec![(PeerId(0), PeerId(0))];
            for i in 1..=clients {
                w.dial(i);
                let met =
                    |w: &mut World| w.nodes[0].events.len() == i && !w.nodes[i].events.is_empty();
                assert!(w.run(Duration::from_secs(20), met));
                let there = connected(&w.nodes[0].events[i - 1]).unwrap();
                peers.push((there, connected(&w.nodes[i].events[0]).unwrap()));
            }
            let mut call = Self {
                w,
                peers,
                heard: vec![vec![]; clients + 1],
            };
            for i in 1..=clients {
                call.join(i);
            }
            call.run(200 * MS);
            call
        }
        fn moved(&mut self, i: usize, inside: bool) {
            let (there, here) = self.peers[i];
            for (node, peer) in [(0, there), (i, here)] {
                let m = Membership {
                    room: ROOM,
                    peer,
                    member: member(i),
                    era: 0,
                    inside,
                };
                let now = self.w.now;
                self.w.nodes[node].hub.with(now, |_, _, out| out.moved(m));
            }
        }
        fn join(&mut self, i: usize) {
            self.moved(i, true);
        }
        fn with<T>(&mut self, i: usize, f: impl FnOnce(&mut Streams, Instant, &mut Out) -> T) -> T {
            let now = self.w.now;
            self.w.nodes[i]
                .hub
                .with(now, |p, now, out| f(&mut p.streams, now, out))
        }
        fn open(&mut self, i: usize, kind: StreamKind) -> (StreamId, Over) {
            self.with(i, |s, now, out| s.open(now, ROOM, kind, out))
                .map(|(id, over, _)| (id, over))
                .unwrap()
        }
        fn push(&mut self, i: usize, stream: &(StreamId, Over), number: u32, captured: Duration) {
            let data = number.to_be_bytes();
            let micros = captured.as_micros() as u64;
            self.with(i, |s, now, out| {
                let meta = (number, micros, None);
                s.send(now, stream.0, &stream.1, meta, &data, out)
            });
        }
        fn run(&mut self, time: Duration) {
            let heard = &mut self.heard;
            self.w.run(time, |w| {
                for (i, n) in w.nodes.iter_mut().enumerate() {
                    heard[i].extend(n.events.drain(..).map(|e| (w.now, e)));
                }
                false
            });
        }
        /// Numbers and playout times of the frames that reached a node.
        fn frames(&self, i: usize) -> Vec<(u32, Instant)> {
            let all = self.heard[i].iter();
            all.filter_map(|(at, e)| match e {
                Event::Stream { frame, .. } => {
                    assert_eq!(frame.data, frame.number.to_be_bytes());
                    Some((frame.number, *at))
                }
                _ => None,
            })
            .collect()
        }
        fn count(&self, i: usize, f: impl Fn(&Event) -> bool) -> usize {
            self.heard[i].iter().filter(|(_, e)| f(e)).count()
        }
    }

    /// The limit that the buffer keeps: a frame plays at most 150 ms after it arrived, and
    /// at most 150 ms after the fastest path that the buffer knows of could have brought it.
    /// That is the fastest of the last 256 arrivals within 6 s, which can be well above the
    /// ideal path, so the delay against the ideal path has no tighter bound.
    fn check_the_limit(call: &mut Call, sent: &[Instant]) {
        let log = call.with(2, |s, _, _| {
            s.incoming.values().next().unwrap().voice.log.clone()
        });
        let transit = |&(n, at): &(u32, Instant)| at - sent[n as usize];
        for (number, played) in call.frames(2) {
            let arrived = log.iter().filter(|a| a.1 <= played).count();
            let own = log.iter().find(|a| a.0 == number).unwrap();
            assert!(
                played - own.1 <= MAX_DELAY + MS,
                "frame {number} held too long"
            );
            let newest = log[arrived - 1].1;
            let known = log[..arrived].iter().rev().take(256);
            let known = known.take_while(|a| newest - a.1 < Duration::from_secs(6));
            let fastest = known.map(transit).min().unwrap();
            let took = played - sent[number as usize];
            assert!(
                took <= fastest + MAX_DELAY + MS,
                "frame {number}: {took:?}, fastest {fastest:?}"
            );
        }
    }

    /// Talk for so many frames, 20 ms apart. Returns the percent that played and how long
    /// the slowest and the median one took.
    fn talk(seed: u64, link: Link, frames: u32) -> (f64, Duration, Duration) {
        let mut call = Call::new(seed, 2, link);
        let stream = call.open(1, StreamKind::Voice);
        let mut sent = vec![];
        for i in 0..frames {
            sent.push(call.w.now);
            call.push(1, &stream, i, Duration::from_secs(99) + i * 20 * MS);
            call.run(20 * MS);
        }
        call.run(Duration::from_secs(1));
        check_the_limit(&mut call, &sent);
        let played = call.frames(2);
        assert!(played.windows(2).all(|w| w[1].0 > w[0].0), "out of order");
        let mut took: Vec<_> = played
            .iter()
            .map(|&(n, at)| at - sent[n as usize])
            .collect();
        took.sort();
        let percent = 100.0 * played.len() as f64 / f64::from(frames);
        (percent, took[took.len() - 1], took[took.len() / 2])
    }

    impl Call {
        /// The server opens a stream.
        fn announce(&mut self, to: Option<MemberId>, kind: StreamKind) -> (u64, StreamId, Over) {
            self.with(0, |s, now, out| s.start(now, ROOM, to, kind, out))
                .map(|(slot, id, over, _)| (slot, id, over))
                .unwrap()
        }
        fn say(&mut self, slot: u64, number: u32) {
            let data = number.to_be_bytes();
            self.with(0, |s, now, out| {
                s.push(now, slot, &Over::default(), (number, 7, None), &data, out)
            });
        }
        fn opens(&self, i: usize) -> Vec<(MemberId, StreamId)> {
            (self.heard[i].iter())
                .filter_map(|(_, e)| match e {
                    Event::StreamOpened { from, stream, .. } => Some((*from, *stream)),
                    _ => None,
                })
                .collect()
        }
        fn numbers(&self, i: usize) -> Vec<u32> {
            let mut all: Vec<_> = self.frames(i).iter().map(|f| f.0).collect();
            all.sort();
            all
        }
    }

    #[test]
    fn a_server_hears_what_it_asked_for_at_once_and_once() {
        for seed in 1..=20 {
            let link = Link {
                loss: 10,
                repeat: 5,
                ..Link::good()
            };
            let mut call = Call::new(seed, 2, link);
            let input = call.open(1, StreamKind::Data);
            let mic = call.open(1, StreamKind::Voice);
            call.push(1, &input, 0, MS);
            call.run(500 * MS);
            assert!(call.frames(0).is_empty(), "not asked for");
            let hear = |call: &mut Call, how| {
                call.with(0, |s, _, _| s.hear(ROOM, StreamKind::Data, how))
                    .unwrap();
            };
            hear(&mut call, Hear::Too);
            // Nobody else has to hear it.
            call.with(0, |s, _, _| {
                s.route(ROOM, member(1), None, Route::Only(vec![]))
            });
            let before = call.frames(2).len();
            let mut sent = vec![];
            for i in 1..=200 {
                sent.push(call.w.now);
                call.push(1, &input, i, i * MS);
                call.push(1, &mic, i, i * MS);
                call.run(10 * MS);
            }
            call.run(500 * MS);
            let got = call.frames(0);
            let numbers: BTreeSet<_> = got.iter().map(|f| f.0).collect();
            assert_eq!(numbers.len(), got.len(), "twice");
            assert!(got.len() >= 190, "seed {seed}: {}", got.len());
            // Those that were not lost took the way and nothing more.
            let quick = |&&(n, at): &&(u32, Instant)| at - sent[n as usize - 1] <= 21 * MS;
            assert!(got.iter().filter(quick).count() >= 150, "seed {seed}");
            assert_eq!(call.frames(2).len(), before, "routed to nobody");
            assert!(call.heard[0].iter().all(|(_, e)| match e {
                Event::Stream { frame, from, .. } =>
                    frame.captured_at == frame.number * MS && *from == member(1),
                _ => true,
            }));
            hear(&mut call, Hear::Off);
            call.push(1, &input, 999, MS);
            call.run(500 * MS);
            assert_eq!(call.frames(0).len(), got.len());
        }
    }

    #[test]
    fn what_is_for_the_server_alone_stays_there() {
        let mut call = Call::new(1, 3, Link::good());
        let hear = |call: &mut Call, how| {
            call.with(0, |s, _, _| s.hear(ROOM, StreamKind::Data, how))
                .unwrap();
        };
        hear(&mut call, Hear::Alone);
        call.moved(3, false);
        let input = call.open(1, StreamKind::Data);
        let gone = call.open(1, StreamKind::Data);
        let mic = call.open(1, StreamKind::Voice);
        for i in 0..5 {
            call.push(1, &input, i, MS);
            call.push(1, &mic, 100 + i, i * 20 * MS);
            call.run(20 * MS);
        }
        call.join(3);
        call.with(1, |s, _, out| s.close(gone.0.0.into(), &gone.1, out));
        call.run(Duration::from_secs(1));
        assert_eq!(call.numbers(0), [0, 1, 2, 3, 4]);
        // Other kinds go on, and nobody hears that there was more.
        assert_eq!(call.numbers(2), [100, 101, 102, 103, 104]);
        for i in [2, 3] {
            assert_eq!(call.opens(i), [(member(1), mic.0)]);
            let closed = |e: &Event| matches!(e, Event::StreamClosed { .. });
            assert_eq!(call.count(i, closed), 0);
        }
        // From now on the others hear it too. The first frame tells them of the stream.
        hear(&mut call, Hear::Too);
        call.push(1, &input, 5, MS);
        call.run(500 * MS);
        assert_eq!(call.numbers(0).last(), Some(&5));
        for i in [2, 3] {
            assert!(call.numbers(i).contains(&5));
            assert_eq!(call.opens(i).last(), Some(&(member(1), input.0)));
        }
        call.with(1, |s, _, out| s.close(input.0.0.into(), &input.1, out));
        call.run(Duration::from_secs(1));
        let closed =
            |e: &Event| matches!(e, Event::StreamClosed { stream, .. } if *stream == input.0);
        assert_eq!([0, 2, 3].map(|i| call.count(i, closed)), [1, 1, 1]);
    }

    #[test]
    fn a_server_speaks_to_all_or_to_one() {
        let mut call = Call::with_old(1, 4, Link::good(), &[4]);
        let (all, all_id, _) = call.announce(None, StreamKind::Data);
        let (one, one_id, one_over) = call.announce(Some(member(2)), StreamKind::Data);
        let (voice, voice_id, _) = call.announce(None, StreamKind::Voice);
        call.run(100 * MS);
        for i in 0..5 {
            call.say(all, i);
            call.say(one, 100 + i);
            call.say(voice, 200 + i);
            call.run(20 * MS);
        }
        call.run(500 * MS);
        let data = [0, 1, 2, 3, 4];
        let own = data.map(|i| i + 100);
        let spoken = data.map(|i| i + 200);
        assert_eq!(call.numbers(1), [data, spoken].concat());
        assert_eq!(call.numbers(2), [data, own, spoken].concat());
        // From before data. It hears the rest, and its session goes on.
        assert_eq!(call.numbers(4), spoken);
        let from = MemberId::SERVER;
        let [a, o, v] = [all_id, one_id, voice_id].map(|id| (from, id));
        assert_eq!(call.opens(1), [a, v]);
        assert_eq!(call.opens(2), [a, o, v]);
        assert_eq!(call.opens(4), [v]);
        assert_eq!(call.opens(0), [], "the server knows what it opened");
        let refused = |call: &mut Call, to, kind| {
            call.with(0, |s, now, out| s.start(now, ROOM, to, kind, out).err())
        };
        for (to, kind, why) in [
            (Some(4), StreamKind::Data, StreamError::Unsupported),
            (None, StreamKind::Video, StreamError::Unsupported),
            (Some(9), StreamKind::Data, StreamError::NotInRoom),
        ] {
            assert_eq!(refused(&mut call, to.map(member), kind), Some(why));
        }

        // Only some of the room.
        let only = Route::Only(vec![member(3)]);
        call.with(0, |s, _, _| s.route(ROOM, from, Some(all_id), only));
        call.say(all, 50);
        call.with(0, |s, _, out| s.close(one, &one_over, out));
        call.say(one, 51);
        call.run(500 * MS);
        assert_eq!(
            [1, 2, 3].map(|i| call.numbers(i).contains(&50)),
            [false, false, true]
        );
        assert!(!call.numbers(2).contains(&51));
        let closed =
            |e: &Event| matches!(e, Event::StreamClosed { stream, .. } if *stream == one_id);
        assert_eq!([1, 2, 3].map(|i| call.count(i, closed)), [0, 1, 0]);
    }

    #[test]
    fn streams_of_a_server_end_with_their_member_and_room() {
        let mut call = Call::new(1, 2, Link::good());
        call.moved(2, false);
        let (all, _, all_over) = call.announce(None, StreamKind::Data);
        let (_, _, one_over) = call.announce(Some(member(1)), StreamKind::Data);
        call.with(0, |s, _, _| s.hear(ROOM, StreamKind::Data, Hear::Too))
            .unwrap();
        call.run(100 * MS);
        // A newcomer hears of the stream for all and nothing of the other.
        call.join(2);
        call.say(all, 1);
        call.run(100 * MS);
        assert_eq!((call.opens(2).len(), call.frames(2).len()), (1, 1));
        call.moved(1, false);
        assert!(one_over.load(Relaxed) && !all_over.load(Relaxed));
        call.moved(2, false);
        assert!(all_over.load(Relaxed));
        call.with(0, |s, now, out| {
            assert!(s.own.is_empty() && s.ears.is_empty() && s.last_ids.is_empty());
            let start = s.start(now, ROOM, None, StreamKind::Data, out);
            assert_eq!(start.err(), Some(StreamError::NotInRoom));
            let heard = s.hear(ROOM, StreamKind::Data, Hear::Too);
            assert_eq!(heard, Err(StreamError::NotInRoom));
        });
        // A client can do none of this.
        call.join(1);
        call.with(1, |s, now, out| {
            assert!(s.hear(ROOM, StreamKind::Data, Hear::Too).is_err());
            let start = s.start(now, ROOM, Some(member(2)), StreamKind::Data, out);
            assert_eq!(start.err(), Some(StreamError::NotInRoom));
        });
    }

    #[test]
    fn ids_of_a_server_come_back_only_after_all_others() {
        let mut call = Call::new(1, 1, Link::good());
        let all = usize::from(FOR_ONE) - 1;
        call.with(0, |s, now, out| {
            for to in [None, Some(member(1))] {
                let (_, kept, _, _) = s.start(now, ROOM, to, StreamKind::Data, out).unwrap();
                let mut last = BTreeMap::new();
                for i in 0..2 * all {
                    let (slot, id, over, _) =
                        s.start(now, ROOM, to, StreamKind::Data, out).unwrap();
                    assert_eq!(id.0 >= FOR_ONE, to.is_some());
                    assert!(id != kept && id.0 & !FOR_ONE != 0);
                    if let Some(before) = last.insert(id, i) {
                        assert_eq!(i - before, all - 1);
                    }
                    s.close(slot, &over, out);
                    out.sends.clear();
                }
            }
            // One is open already.
            for left in (0..s.most).rev() {
                let more = s.start(now, ROOM, Some(member(1)), StreamKind::Data, out);
                let full = (left == 0).then_some(StreamError::TooMany);
                assert_eq!(more.err(), full);
            }
            out.sends.clear();
        });
    }

    #[test]
    fn data_is_handed_over_at_once_and_every_piece_once() {
        for seed in crate::sim::seeds(20) {
            let mut call = Call::new(seed, 3, Link::bad(5));
            let stream = call.open(1, StreamKind::Data);
            let mut sent = vec![];
            for i in 0..500 {
                sent.push(call.w.now);
                call.push(1, &stream, i, Duration::ZERO);
                call.run(4 * MS);
            }
            call.run(Duration::from_secs(1));
            for listener in [2, 3] {
                let got = call.frames(listener);
                let mut numbers: Vec<_> = got.iter().map(|g| g.0).collect();
                assert!(!numbers.is_sorted(), "nothing was overtaken");
                numbers.sort();
                numbers.dedup();
                assert_eq!(numbers.len(), got.len(), "seed {seed}: one came twice");
                // Both legs lose some, and little of that comes a second time.
                assert!(got.len() >= 430, "seed {seed}: {} of 500", got.len());
                let mut took: Vec<_> = got.iter().map(|&(n, at)| at - sent[n as usize]).collect();
                took.sort();
                // Two legs of 20 to 60 ms, and no waiting for anything.
                let median = took[took.len() / 2];
                assert!(median < 90 * MS, "seed {seed}: {median:?}");
                let key = (ROOM, member(1), stream.0.0);
                let stats = call.with(listener, |s, _, _| s.stats(key)).unwrap();
                assert_eq!(stats.played, got.len() as u64);
                let newest = u64::from(*numbers.last().unwrap()) + 1;
                let first = u64::from(got[0].0);
                let missing = newest - stats.played;
                assert!(
                    stats.lost.abs_diff(missing) <= first,
                    "{stats:?}, {missing} missing"
                );
            }
        }
    }

    #[test]
    fn who_does_not_know_data_hears_nothing_of_it() {
        // Node 2 is old. Node 3 joins later and is old as well.
        let mut call = Call::with_old(5, 4, Link::good(), &[2, 3]);
        call.moved(3, false);
        let mic = call.open(1, StreamKind::Voice);
        let stream = call.open(1, StreamKind::Data);
        for i in 0..20 {
            call.push(1, &stream, i, Duration::ZERO);
            call.push(1, &mic, i, i * 20 * MS);
            call.run(20 * MS);
        }
        call.join(3);
        call.run(200 * MS);
        call.with(1, |s, _, out| s.close(stream.0.0.into(), &stream.1, out));
        call.run(Duration::from_secs(2));
        let opened = |call: &Call, i| {
            call.count(i, |e| {
                matches!(
                    e,
                    Event::StreamOpened {
                        kind: StreamKind::Data,
                        ..
                    }
                )
            })
        };
        assert_eq!([0, 2, 3, 4].map(|i| opened(&call, i)), [1, 0, 0, 1]);
        let quick = |e: &Event| {
            matches!(
                e,
                Event::Stream {
                    kind: StreamKind::Data,
                    ..
                }
            )
        };
        assert_eq!([2, 3, 4].map(|i| call.count(i, quick)), [0, 0, 20]);
        let voice = |e: &Event| {
            matches!(
                e,
                Event::Stream {
                    kind: StreamKind::Voice,
                    ..
                }
            )
        };
        assert_eq!(call.count(2, voice), 20);
        assert_eq!(call.w.nodes[0].hub.sessions(), 4, "somebody was put out");
        // An old server says so at once.
        let mut call = Call::with_old(6, 1, Link::good(), &[0]);
        let opened = call.with(1, |s, now, out| s.open(now, ROOM, StreamKind::Data, out));
        assert_eq!(opened.map(|_| ()).unwrap_err(), StreamError::Unsupported);
        call.with(1, |s, now, out| {
            s.open(now, ROOM, StreamKind::Voice, out).map(|_| ())
        })
        .unwrap();
        call.run(Duration::from_secs(1));
        assert_eq!(call.w.nodes[0].hub.sessions(), 1);
    }

    #[test]
    fn calls_get_through_when_voice_is_more_than_the_line_carries() {
        let mut call = Call::new(1, 1, Link::good());
        // Voice is 20 kB/s without any headers.
        call.w.nodes[1].up = Some(Pipe::new(17_000, 8_000));
        let (id, over) = call.open(1, StreamKind::Voice);
        let (begun, limit) = (call.w.now, Duration::from_secs(100));
        for i in 0..1000 {
            let captured = i * 20 * MS;
            call.with(1, |s, now, out| {
                let meta = (i, captured.as_micros() as u64, None);
                s.send(now, id, &over, meta, &[7; 400], out);
            });
            if i % 25 == 0 {
                // Too long for what the voices leave in a packet.
                let mut body = i.to_be_bytes().to_vec();
                body.resize(500, 0);
                let now = call.w.now;
                call.w.nodes[1].hub.with(now, |p, now, out| {
                    let answer = p.calls.start(now, None, 1, &body, now + limit, out);
                    drop(answer.unwrap());
                });
            }
            call.run(20 * MS);
        }
        let took = call.heard[0].iter().filter_map(|(at, e)| match e {
            Event::Call(c) => {
                let i = u32::from_be_bytes(c.body()[..4].try_into().unwrap());
                Some(*at - (begun + i * 20 * MS))
            }
            _ => None,
        });
        let took: Vec<_> = took.collect();
        assert!(took.len() >= 38, "only {} of 40 came", took.len());
        let slowest = *took.iter().max().unwrap();
        assert!(slowest < Duration::from_secs(2), "{slowest:?}");
    }

    /// Who comes into a room needs to know what is in it, however much the others show.
    #[test]
    fn the_first_state_does_not_wait_behind_video() {
        for loss in [0, 5] {
            let link = Link {
                loss,
                ..Link::good()
            };
            let mut call = Call::new(3, 2, link);
            call.moved(2, false);
            let now = call.w.now;
            call.w.nodes[0].hub.with(now, |p, _, _| {
                (0..20).for_each(|key| p.state.set(ROOM, key, &[7; 1000]).unwrap());
            });
            // Twice as much video as the line of the other takes.
            call.w.nodes[2].down = Some(Pipe::new(150_000, 40_000));
            let (id, over) = call.open(1, StreamKind::Video);
            let mut begun = call.w.now;
            let mut took = None;
            for i in 0..600u32 {
                if i == 30 {
                    call.join(2);
                    begun = call.w.now;
                }
                let captured = i * 33 * MS;
                call.with(1, |s, now, out| {
                    let meta = (i, captured.as_micros() as u64, None);
                    s.send(now, id, &over, meta, &[7; 10_000], out);
                });
                call.run(33 * MS);
                let now = call.w.now;
                let all = call.w.nodes[2].hub.with(now, |p, _, _| {
                    (0..20).all(|key| p.state.get(ROOM, key).is_some())
                });
                if all && i >= 30 {
                    took = Some(now - begun);
                    break;
                }
            }
            println!("{loss} %: the first state took {took:?}");
            assert!(took.is_some_and(|t| t < Duration::from_secs(2)), "{took:?}");
        }
    }

    /// Two legs of 20 ms each.
    const PATH: Duration = Duration::from_millis(40);

    #[test]
    fn voice_plays_in_order_and_in_time_on_a_bad_link() {
        for seed in crate::sim::seeds(30) {
            let loss = if seed % 2 == 0 { 10 } else { 20 };
            // `talk` checks the order and the limit.
            let (percent, ..) = talk(seed, Link::bad(loss), 300);
            // Both legs lose.
            let arrive = ((100 - loss) * (100 - loss)) as f64 / 100.0;
            assert!(percent > arrive - 6.0, "seed {seed}: {percent}");
        }
    }

    #[test]
    fn a_clean_link_adds_little_delay() {
        let (percent, worst, median) = talk(1, Link::good(), 500);
        println!(
            "clean: median added {:?}, worst {:?}",
            median - PATH,
            worst - PATH
        );
        assert_eq!(percent, 100.0);
        assert!(median <= PATH + 12 * MS, "{median:?}");
        assert!(worst <= PATH + 22 * MS, "{worst:?}");
    }

    #[test]
    fn a_routed_stream_reaches_only_its_listeners() {
        let mut call = Call::new(2, 4, Link::good());
        let route = |c: &mut Call, stream, route: Route| {
            c.with(0, |s, _, _| s.route(ROOM, member(1), stream, route))
        };
        // Set before the stream exists, so not even its first frame leaks.
        route(&mut call, None, Route::Only(vec![member(2), member(1)]));
        let first = call.open(1, StreamKind::Voice);
        let second = call.open(1, StreamKind::Video);
        call.push(1, &first, 0, Duration::ZERO);
        call.run(200 * MS);
        let got = |c: &Call| [1, 2, 3, 4].map(|i| c.frames(i).len());
        assert_eq!(got(&call), [0, 1, 0, 0]);
        route(&mut call, Some(second.0), Route::Only(vec![member(3)]));
        call.push(1, &first, 1, 200 * MS);
        call.push(1, &second, 2, Duration::ZERO);
        call.run(200 * MS);
        assert_eq!(got(&call), [0, 2, 1, 0]);
        route(&mut call, None, Route::Everyone);
        route(&mut call, Some(second.0), Route::Only(vec![]));
        call.push(1, &first, 3, 400 * MS);
        call.push(1, &second, 4, 200 * MS);
        call.run(200 * MS);
        assert_eq!(got(&call), [0, 3, 2, 1]);
    }

    #[test]
    fn newcomers_hear_of_streams_and_leaving_ends_them() {
        let mut call = Call::new(3, 3, Link::good());
        call.moved(3, false);
        call.run(200 * MS);
        let stream = call.open(1, StreamKind::Video);
        call.run(200 * MS);
        let opened = |e: &Event| matches!(e, Event::StreamOpened { .. });
        let closed = |e: &Event| matches!(e, Event::StreamClosed { .. });
        assert_eq!([0, 2, 3].map(|i| call.count(i, opened)), [1, 1, 0]);
        call.join(3);
        call.run(200 * MS);
        assert_eq!(call.count(3, opened), 1);
        call.moved(1, false);
        call.run(500 * MS);
        assert_eq!([0, 2, 3].map(|i| call.count(i, closed)), [1, 1, 1]);
        assert!(stream.1.load(Relaxed), "the handle knows");
        call.push(1, &stream, 0, Duration::ZERO);
        call.run(200 * MS);
        assert_eq!(call.frames(2).len(), 0);
    }

    #[test]
    fn a_lost_session_ends_its_streams_on_both_sides() {
        let mut call = Call::new(4, 2, Link::good());
        let stream = call.open(1, StreamKind::Voice);
        call.push(1, &stream, 0, Duration::ZERO);
        call.run(200 * MS);
        let there = call.peers[1].0;
        call.w.nodes[0].hub.disconnect(there, 1);
        call.run(Duration::from_secs(1));
        assert!(stream.1.load(Relaxed));
        let closed = |e: &Event| matches!(e, Event::StreamClosed { .. });
        assert_eq!([0, 2].map(|i| call.count(i, closed)), [1, 1]);
    }

    #[test]
    fn closing_tells_the_others_and_dropping_the_room_is_quiet() {
        let mut call = Call::new(5, 2, Link::bad(20));
        for _ in 0..5 {
            let stream = call.open(1, StreamKind::Voice);
            call.push(1, &stream, 0, Duration::ZERO);
            call.with(1, |s, _, out| s.close(stream.0.0.into(), &stream.1, out));
            call.run(Duration::from_secs(2));
        }
        let closed = |e: &Event| matches!(e, Event::StreamClosed { .. });
        assert_eq!([0, 2].map(|i| call.count(i, closed)), [5, 5]);
        assert!(call.with(2, |s, _, _| s.incoming.is_empty()));
    }

    /// Every client has heard of exactly the streams that the others have open.
    fn check_who_hears_what(call: &mut Call, open: &[Vec<(StreamId, Over)>], inside: &[bool]) {
        for i in 1..inside.len() {
            let has: Vec<Key> = call.with(i, |s, _, _| s.incoming.keys().copied().collect());
            let mut wanted: Vec<Key> = (1..inside.len())
                .filter(|&j| j != i && inside[i] && inside[j])
                .flat_map(|j| open[j].iter().map(move |s| (ROOM, member(j), s.0.0)))
                .collect();
            wanted.sort();
            assert_eq!(has, wanted, "client {i}");
            // Opened and closed take turns, and frames only come in between.
            let mut told = BTreeSet::new();
            for (_, event) in &call.heard[i] {
                match event {
                    Event::StreamOpened { from, stream, .. } => {
                        assert!(told.insert((*from, *stream)), "opened twice");
                    }
                    Event::StreamClosed { from, stream, .. } => {
                        assert!(told.remove(&(*from, *stream)), "closed unopened");
                    }
                    Event::Stream { from, stream, .. } => {
                        assert!(told.contains(&(*from, *stream)), "a frame of no stream");
                    }
                    _ => {}
                }
            }
        }
    }

    #[test]
    fn however_streams_come_and_go_all_agree_once_it_is_quiet() {
        for seed in crate::sim::seeds(10) {
            let mut state = seed * 0x9e37_79b9;
            let mut random = |below: u64| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state % below) as usize
            };
            let link = if seed % 2 == 0 {
                Link::bad(15)
            } else {
                Link::good()
            };
            let mut call = Call::new(seed, 3, link);
            let mut open = vec![vec![]; 4];
            let mut inside = [false, true, true, true];
            let mut number = 0;
            for _ in 0..12 {
                for _ in 0..25 {
                    let i = 1 + random(3);
                    match random(8) {
                        0 | 1 => {
                            let kind = [StreamKind::Voice, StreamKind::Video][random(2)];
                            let made = call.with(i, |s, now, out| s.open(now, ROOM, kind, out));
                            if let Ok((id, over, _)) = made {
                                open[i].push((id, over));
                            }
                        }
                        2 if !open[i].is_empty() => {
                            let at = random(open[i].len() as u64);
                            let (id, over) = open[i].swap_remove(at);
                            call.with(i, |s, _, out| s.close(id.0.into(), &over, out));
                        }
                        _ if !open[i].is_empty() => {
                            let at = random(open[i].len() as u64);
                            number += 1;
                            call.push(
                                i,
                                &open[i][at],
                                number,
                                Duration::from_millis(number.into()),
                            );
                        }
                        _ => {}
                    }
                    call.run(random(40) as u32 * MS);
                }
                call.run(Duration::from_secs(3));
                check_who_hears_what(&mut call, &open, &inside);
                // Somebody leaves or comes back, which ends the streams it had.
                let i = 1 + random(3);
                inside[i] = !inside[i];
                call.moved(i, inside[i]);
                if !inside[i] {
                    open[i].clear();
                }
                call.run(Duration::from_secs(3));
                check_who_hears_what(&mut call, &open, &inside);
            }
        }
    }

    // ---- the part alone ----

    const PEER: PeerId = PeerId(1);

    struct Alone {
        part: Streams,
        out: Out,
        now: Instant,
    }
    impl Alone {
        fn new(role: Role, limits: Limits) -> Self {
            let mut alone = Self {
                part: Streams::new(role, &limits),
                out: Out::default(),
                now: Instant::now(),
            };
            match role {
                Role::Server => {
                    alone.enter(PEER, 10, true);
                    alone.enter(PeerId(2), 20, true);
                }
                Role::Client => alone.enter(PEER, 10, true),
            }
            alone
        }
        fn server() -> Self {
            Self::new(Role::Server, Limits::default())
        }
        fn client() -> Self {
            Self::new(Role::Client, Limits::default())
        }
        fn enter(&mut self, peer: PeerId, id: u32, inside: bool) {
            let m = Membership {
                room: ROOM,
                peer,
                member: MemberId(id),
                era: 0,
                inside,
            };
            self.part.moved(self.now, m, &mut self.out);
        }
        pub(crate) fn hear(&mut self, message: &[u8]) -> Result<(), Violation> {
            let (&kind, body) = message.split_first().unwrap();
            self.part.receive(self.now, PEER, kind, body, &mut self.out)
        }
        fn events(&mut self) -> Vec<Event> {
            std::mem::take(&mut self.out.events)
        }
        /// How many messages went out.
        fn sent(&mut self) -> usize {
            std::mem::take(&mut self.out.sends).len()
        }
        fn tick(&mut self, after: Duration) -> Option<Instant> {
            self.now += after;
            self.part.tick(self.now, &mut self.out)
        }
    }

    fn bytes(parts: &[&[u8]]) -> Vec<u8> {
        parts.concat()
    }
    fn open(id: u16, kind: u8) -> Vec<u8> {
        bytes(&[&[OPEN], &ROOM.0.to_be_bytes(), &id.to_be_bytes(), &[kind]])
    }
    fn close(id: u16) -> Vec<u8> {
        bytes(&[&[CLOSE], &ROOM.0.to_be_bytes(), &id.to_be_bytes()])
    }
    fn frame(kind: u8, room: u16, id: u16, number: u32, data: usize) -> Vec<u8> {
        let head = bytes(&[&[kind], &room.to_be_bytes(), &id.to_be_bytes()]);
        bytes(&[&head, &number.to_be_bytes(), &[0; 8], &vec![7; data]])
    }
    fn voice(id: u16) -> Vec<u8> {
        frame(VOICE, ROOM.0, id, 0, 3)
    }
    fn relayed(kind: u8, id: u16, number: u32) -> Vec<u8> {
        let head = bytes(&[&[kind], &ROOM.0.to_be_bytes(), &30u32.to_be_bytes()]);
        let micros = u64::from(number) * 20_000;
        bytes(&[
            &head,
            &id.to_be_bytes(),
            &number.to_be_bytes(),
            &micros.to_be_bytes(),
            b"hi",
        ])
    }
    fn announced(id: u16, kind: u8) -> Vec<u8> {
        let mut m = opened(ROOM, MemberId(30), id, StreamKind::Voice);
        *m.last_mut().unwrap() = kind;
        m
    }
    fn gone(id: u16) -> Vec<u8> {
        let head = bytes(&[&[CLOSED], &ROOM.0.to_be_bytes(), &30u32.to_be_bytes()]);
        bytes(&[&head, &id.to_be_bytes()])
    }

    /// It is dropped to make room while it waits for its last frames.
    #[test]
    fn a_closed_stream_that_had_to_make_room_does_not_come_back() {
        let limits = Limits {
            incoming_streams: 1,
            ..Limits::default()
        };
        let mut c = Alone::new(Role::Client, limits);
        c.hear(&announced(1, 0)).unwrap();
        c.hear(&gone(1)).unwrap();
        c.hear(&announced(2, 0)).unwrap();
        c.events();
        c.hear(&relayed(HEARD_VOICE, 1, 0)).unwrap();
        assert_eq!(c.events(), []);
        // One that is still open does.
        c.hear(&announced(3, 0)).unwrap();
        c.events();
        c.hear(&relayed(HEARD_VOICE, 2, 0)).unwrap();
        let back = |e: &Event| matches!(e, Event::StreamOpened { stream, .. } if stream.0 == 2);
        assert!(c.events().iter().any(back));
    }

    #[test]
    fn cut_off_and_misdirected_messages_are_violations() {
        // With how much of each must be there.
        let client_says = [(open(1, 0), 6), (close(1), 5), (voice(1), 17)];
        let server_says = [
            (announced(1, 0), 10),
            (gone(1), 9),
            (relayed(HEARD_VOICE, 1, 0), 21),
            (relayed(HEARD_VIDEO, 2, 0), 21),
        ];
        for (role, says, others) in [
            (Role::Server, &client_says[..], &server_says[..]),
            (Role::Client, &server_says[..], &client_says[..]),
        ] {
            for (message, needed) in says {
                for n in 1..*needed {
                    let mut a = Alone::new(role, Limits::default());
                    assert_eq!(a.hear(&message[..n]), Err(Violation), "{message:?} {n}");
                }
            }
            for (message, _) in others {
                let mut a = Alone::new(role, Limits::default());
                assert_eq!(a.hear(message), Err(Violation), "{message:?}");
            }
            let mut a = Alone::new(role, Limits::default());
            assert_eq!(a.hear(&[0x4f, 0, 1, 0, 1, 0, 0, 0, 0]), Err(Violation));
        }
    }

    #[test]
    fn impossible_ids_and_sizes_are_violations() {
        let cases: [&[Vec<u8>]; 9] = [
            &[open(0, 0)],
            &[open(2, 0), open(2, 0)],
            &[open(1, 3)],
            &[bytes(&[&open(1, 0), &[0]])],
            &[close(1)],
            &[open(1, 0), close(2)],
            &[voice(0)],
            &[open(1, 1), voice(1)],
            &[frame(VOICE, 1, 1, 0, MAX_VOICE + 1)],
        ];
        for case in cases {
            let mut a = Alone::server();
            let (last, first) = case.split_last().unwrap();
            for message in first {
                a.hear(message).unwrap();
            }
            assert_eq!(a.hear(last), Err(Violation), "{case:?}");
        }
        let mut a = Alone::server();
        a.hear(&frame(VOICE, 1, 1, 0, MAX_VOICE)).unwrap();
        a.hear(&frame(VIDEO, 1, 2, 0, MAX_VIDEO)).unwrap();
        assert_eq!(
            a.hear(&frame(VIDEO, 1, 3, 0, MAX_VIDEO + 1)),
            Err(Violation)
        );
        let mut c = Alone::client();
        assert_eq!(c.hear(&announced(1, 9)), Err(Violation));
    }

    #[test]
    fn a_forged_room_or_stream_reaches_nobody_and_members_are_stamped() {
        let mut a = Alone::server();
        a.hear(&open(1, 0)).unwrap();
        a.sent();
        // A room that the peer is not in, and a stream that is in another room.
        for message in [frame(VOICE, 9, 1, 0, 3), frame(VOICE, 9, 2, 0, 3)] {
            assert_eq!(a.hear(&message), Ok(()));
            assert_eq!(a.sent(), 0);
        }
        a.hear(&voice(1)).unwrap();
        let (to, channel, message) = a.out.sends.pop().unwrap();
        assert_eq!((to, channel), (PeerId(2), Channel::Voice));
        // Whatever the client thinks, this is member 10.
        assert_eq!(message[..7], [HEARD_VOICE, 0, 1, 0, 0, 0, 10]);
    }

    #[test]
    fn a_frame_may_overtake_its_open_but_not_outlive_its_close() {
        let mut a = Alone::server();
        a.hear(&voice(1)).unwrap();
        assert_eq!(a.sent(), 2, "told and relayed");
        a.hear(&open(1, 0)).unwrap();
        assert_eq!((a.sent(), a.events().len()), (0, 1));
        a.hear(&close(1)).unwrap();
        a.tick(LINGER);
        assert_eq!(a.sent(), 1);
        a.hear(&voice(1)).unwrap();
        assert_eq!(a.sent(), 0);

        let mut c = Alone::client();
        c.hear(&relayed(HEARD_VOICE, 1, 0)).unwrap();
        c.hear(&announced(1, 0)).unwrap();
        assert!(matches!(c.events()[..], [Event::StreamOpened { .. }]));
        c.hear(&gone(1)).unwrap();
        assert!(c.events().is_empty(), "still to play");
        c.tick(20 * MS);
        assert!(matches!(c.events()[..], [Event::Stream { .. }]));
        c.tick(LINGER);
        assert!(matches!(c.events()[..], [Event::StreamClosed { .. }]));
        c.hear(&relayed(HEARD_VOICE, 1, 1)).unwrap();
        c.hear(&announced(1, 0)).unwrap();
        assert_eq!((c.tick(MS), c.events().len()), (None, 0));
    }

    #[test]
    fn the_wake_time_is_the_playout_time_and_none_when_idle() {
        let mut c = Alone::client();
        assert_eq!(c.tick(MS), None);
        c.hear(&relayed(HEARD_VOICE, 1, 0)).unwrap();
        c.events();
        let due = c.tick(Duration::ZERO).unwrap();
        assert_eq!(due - c.now, 20 * MS);
        c.tick(due - c.now - MS);
        assert!(c.events().is_empty());
        assert_eq!(c.tick(MS), None);
        assert_eq!(c.events().len(), 1);
    }

    #[test]
    fn a_frame_for_a_room_we_are_not_in_is_ignored() {
        let mut c = Alone::client();
        c.enter(PEER, 10, false);
        c.hear(&announced(1, 0)).unwrap();
        c.hear(&relayed(HEARD_VIDEO, 2, 0)).unwrap();
        c.hear(&gone(3)).unwrap();
        assert!(c.events().is_empty() && c.part.incoming.is_empty());
        assert!(c.part.closed.is_empty());
    }

    #[test]
    fn only_newer_video_is_shown_and_without_delay() {
        let mut c = Alone::client();
        for number in [u32::MAX - 1, 0, u32::MAX, 0, 2, 1] {
            c.hear(&relayed(HEARD_VIDEO, 1, number)).unwrap();
        }
        let shown: Vec<_> = c
            .events()
            .into_iter()
            .filter_map(|e| match e {
                Event::Stream { frame, .. } => Some(frame.number),
                _ => None,
            })
            .collect();
        assert_eq!(shown, [u32::MAX - 1, 0, 2]);
        assert_eq!(c.tick(MS), None);
    }

    #[test]
    fn a_client_opens_only_so_many_so_fast() {
        let mut c = Alone::client();
        let open = |c: &mut Alone| c.part.open(c.now, ROOM, StreamKind::Voice, &mut c.out);
        let mut all: Vec<_> = (0..8).map(|_| open(&mut c).unwrap()).collect();
        assert_eq!(open(&mut c).unwrap_err(), StreamError::TooMany);
        for _ in 0..8 {
            all.remove(0).1.store(true, Relaxed);
            all.push(open(&mut c).unwrap());
        }
        all.remove(0).1.store(true, Relaxed);
        assert_eq!(open(&mut c).unwrap_err(), StreamError::TooFast);
        c.now += Duration::from_secs(1);
        assert!(open(&mut c).is_ok());
        c.enter(PEER, 10, false);
        assert_eq!(open(&mut c).unwrap_err(), StreamError::NotInRoom);
        assert!(all.iter().all(|s| s.1.load(Relaxed)));
    }

    #[test]
    fn a_server_keeps_and_announces_only_so_much() {
        let mut a = Alone::server();
        for id in 1..=20 {
            a.hear(&open(id, 0)).unwrap();
        }
        assert_eq!((a.sent(), a.events().len()), (8, 8));
        // Frames that run ahead of their opens have the same bound.
        for id in 21..=60 {
            a.hear(&voice(id)).unwrap();
        }
        assert_eq!(a.part.speakers[&PEER].sources.len(), 16);
        // A stream past the limit stays silent, without a violation.
        a.sent();
        a.hear(&voice(9)).unwrap();
        assert_eq!(a.sent(), 0);
        // Nor does skipping the opens of streams that ran ahead add up.
        for round in 1..100 {
            for i in 0..9 {
                a.hear(&voice(round * 100 + i)).unwrap();
            }
            a.hear(&open(round * 100 + 50, 0)).unwrap();
        }
        assert!(a.part.speakers[&PEER].sources.len() <= 16);
        // Opening and closing in a loop stops reaching the others.
        let mut a = Alone::server();
        for id in 1..=1000 {
            a.hear(&open(id, 0)).unwrap();
            a.hear(&close(id)).unwrap();
        }
        a.tick(LINGER);
        assert_eq!(a.sent(), 2 * 48);
        a.now += Duration::from_secs(1);
        a.hear(&open(1001, 0)).unwrap();
        assert_eq!(a.sent(), 1);
    }

    #[test]
    fn a_client_keeps_only_so_much_of_a_hostile_server() {
        let limits = Limits {
            incoming_streams: 4,
            ..Limits::default()
        };
        let mut c = Alone::new(Role::Client, limits);
        for id in 0..1000 {
            c.now += MS;
            c.hear(&relayed(HEARD_VOICE, id, 0)).unwrap();
            c.hear(&gone(id.wrapping_add(10_000))).unwrap();
        }
        assert_eq!(c.part.incoming.len(), 4);
        assert_eq!(c.part.closed.len(), REMEMBERED);
        assert!(c.part.incoming.keys().all(|k| k.2 >= 996), "quietest go");
        // Video claimed for a voice stream is dropped.
        c.events();
        c.hear(&relayed(HEARD_VIDEO, 999, 5)).unwrap();
        assert!(c.events().is_empty());
    }

    #[test]
    fn a_route_names_only_so_many() {
        let names = (0..5000).map(MemberId).collect();
        assert_eq!(listeners(Route::Only(names)).unwrap().len(), MAX_LISTENERS);
    }

    #[test]
    fn the_end_of_a_sentence_survives_a_close_that_overtakes_it() {
        let (mut sent, mut got) = (0, 0);
        for seed in crate::sim::seeds(5) {
            let mut call = Call::new(seed, 2, Link::bad(20));
            for spurt in 0..12 {
                let stream = call.open(1, StreamKind::Voice);
                for i in 0..5 {
                    call.push(1, &stream, i, (spurt * 100 + i) * 20 * MS);
                    call.run(20 * MS);
                }
                // The last frame and the close leave together.
                call.push(1, &stream, 5, (spurt * 100 + 5) * 20 * MS);
                call.with(1, |s, _, out| s.close(stream.0.0.into(), &stream.1, out));
                call.run(Duration::from_secs(2));
                sent += 1;
                got += call.frames(2).iter().filter(|f| f.0 == 5).count();
                call.heard[2].clear();
            }
        }
        println!("last frames: {got} of {sent}");
        assert!(got * 100 >= sent * 90, "{got} of {sent}");
    }

    #[test]
    fn a_closed_stream_lingers_only_so_long() {
        let mut a = Alone::server();
        a.hear(&open(1, 0)).unwrap();
        a.sent();
        a.events();
        a.hear(&close(1)).unwrap();
        assert_eq!((a.sent(), a.events().len()), (0, 0), "not over yet");
        a.hear(&voice(1)).unwrap();
        assert_eq!(a.sent(), 1, "still relayed");
        let wake = a.tick(Duration::ZERO).unwrap();
        assert_eq!(wake - a.now, LINGER);
        assert_eq!(a.tick(LINGER), None);
        assert_eq!((a.sent(), a.events().len()), (1, 1));
        a.hear(&voice(1)).unwrap();
        assert_eq!(a.sent(), 0);

        let mut c = Alone::client();
        c.hear(&relayed(HEARD_VIDEO, 1, 0)).unwrap();
        c.hear(&gone(1)).unwrap();
        c.events();
        c.hear(&relayed(HEARD_VIDEO, 1, 1)).unwrap();
        assert_eq!(c.events().len(), 1, "still shown");
        assert_eq!(c.tick(LINGER), None);
        assert!(matches!(c.events()[..], [Event::StreamClosed { .. }]));
        c.hear(&relayed(HEARD_VIDEO, 1, 2)).unwrap();
        assert!(c.events().is_empty());
    }

    #[test]
    fn closing_in_a_loop_does_not_pile_up_lingering_streams() {
        let mut a = Alone::server();
        for id in 1..=1000 {
            a.hear(&open(id, 0)).unwrap();
            a.hear(&close(id)).unwrap();
            assert!(a.part.speakers[&PEER].sources.len() <= 16);
        }
        // A new stream is not refused because closed ones are still about.
        a.now += Duration::from_secs(10);
        a.sent();
        a.hear(&open(1001, 0)).unwrap();
        assert!(a.sent() >= 1);
    }

    #[test]
    fn a_flood_is_cut_to_the_ration_and_honest_use_is_not() {
        let mut a = Alone::server();
        let relayed = |a: &mut Alone, frames: u32, id: u16, data: usize, kind: u8| {
            a.sent();
            for n in 0..frames {
                a.hear(&frame(kind, ROOM.0, id, n, data)).unwrap();
            }
            a.sent()
        };
        a.hear(&open(1, 0)).unwrap();
        a.hear(&open(2, 0)).unwrap();
        a.hear(&open(3, 1)).unwrap();
        // Two streams share one ration.
        let both = relayed(&mut a, 800, 1, 1, VOICE) + relayed(&mut a, 800, 2, 1, VOICE);
        assert_eq!(both, FRAMES.burst as usize);
        a.now += 100 * MS;
        assert_eq!(relayed(&mut a, 800, 1, 1, VOICE), 100);
        a.now += Duration::from_secs(10);
        // Large frames run into the bytes first: 4 MB hold 19 of them.
        let bytes = relayed(&mut a, 100, 3, 200_000, VIDEO);
        assert_eq!(bytes, BYTES.burst as usize / (HEADER + 200_000));
        a.now += Duration::from_secs(10);
        // Ten seconds of four voices at 100 frames a second and 60 pictures at 48 Mbit/s.
        let mut through = 0;
        for tick in 0..1000u32 {
            a.now += 10 * MS;
            for _ in 0..4 {
                through += relayed(&mut a, 1, 1, 200, VOICE);
            }
            if tick % 5 < 3 {
                through += relayed(&mut a, 1, 3, 100_000, VIDEO);
            }
        }
        assert_eq!(through, 4600);
    }

    // ---- the handle ----

    #[test]
    fn a_stream_never_waits_and_closes_when_dropped() {
        let (handle, mut commands) = Handle::new();
        let stream = |id: u16| Stream {
            slot: id.into(),
            id: StreamId(id),
            kind: StreamKind::Voice,
            over: Over::default(),
            next: AtomicU32::new(0),
            reference: AtomicU32::new(0),
            target: Arc::default(),
            handle: handle.clone(),
        };
        let (first, second) = (stream(1), stream(2));
        let big = vec![0; MAX_VOICE + 1];
        assert_eq!(first.push(MS, &big), Err(StreamError::TooLarge));
        let mut queued = 0;
        while first.push(MS, b"x").is_ok() {
            queued += 1;
        }
        assert_eq!(first.push(MS, b"x"), Err(StreamError::Busy));
        assert!(queued >= 100);
        let over = second.over.clone();
        drop(second);
        assert!(over.load(Relaxed), "left for tick");
        while commands.try_recv().is_ok() {}
        let over = first.over.clone();
        drop(first);
        assert!(!over.load(Relaxed) && commands.try_recv().is_ok());
        drop(commands);
        assert_eq!(stream(3).push(MS, b"x"), Err(StreamError::Closed));
    }

    #[tokio::test]
    async fn voice_gets_from_one_node_to_another() {
        use tokio::time::timeout;
        async fn soon<T>(f: impl Future<Output = T>) -> T {
            timeout(Duration::from_secs(10), f).await.expect("stuck")
        }
        let limits = Limits::default();
        let identity = Identity::generate().unwrap();
        let key: PublicKey = identity.public();
        let ids = [0; 2].map(|_| Identity::generate().unwrap());
        let keys: Vec<_> = ids.iter().map(Identity::public).collect();
        let local = "127.0.0.1:0".parse().unwrap();
        let mut server = Node::listen(local, identity, keys, limits).await.unwrap();
        let (mut clients, mut rooms, mut members) = (vec![], vec![], vec![]);
        let mut server_room = None;
        for id in ids {
            let client = soon(Node::connect(server.local_addr(), key, id, limits))
                .await
                .unwrap();
            let asked = async {
                loop {
                    if let Event::JoinRequest(ask) = server.next().await.unwrap() {
                        break ask.accept().await.unwrap();
                    }
                }
            };
            let (joined, accepted) =
                soon(async { tokio::join!(client.join("call", b""), asked) }).await;
            loop {
                if let Event::MemberJoined { member, .. } = soon(server.next()).await.unwrap() {
                    members.push(member);
                    break;
                }
            }
            server_room = Some(accepted);
            rooms.push(joined.unwrap());
            clients.push(client);
        }
        let mic = soon(rooms[0].open_stream(StreamKind::Voice)).await.unwrap();
        let routed: Room = server_room.unwrap();
        soon(routed.route(members[0], Route::Only(vec![members[1]])))
            .await
            .unwrap();
        mic.push(MS, b"hello").unwrap();
        // Nothing else happens now, so the playout alarm alone has to deliver it.
        let frame = loop {
            let event = timeout(Duration::from_millis(500), clients[1].next()).await;
            if let Event::Stream { frame, .. } = event.expect("late").unwrap() {
                break frame;
            }
        };
        assert_eq!((frame.number, &frame.data[..]), (0, &b"hello"[..]));
        // The largest frames of both kinds pass the channels. A frame may be given up on a
        // busy machine, so it is pushed until one arrives.
        let screen = soon(rooms[0].open_stream(StreamKind::Video)).await.unwrap();
        for (stream, size) in [(&mic, MAX_VOICE), (&screen, MAX_VIDEO)] {
            soon(async {
                loop {
                    stream.push(MS, &vec![1; size]).unwrap();
                    let wait = Duration::from_millis(500);
                    let big = async {
                        loop {
                            let event = clients[1].next().await.unwrap();
                            if matches!(&event, Event::Stream { frame, .. } if frame.data.len() == size)
                            {
                                break;
                            }
                        }
                    };
                    if timeout(wait, big).await.is_ok() {
                        break;
                    }
                }
            })
            .await;
        }
        // A link that has gone quiet: the frame is handed to the part directly, so that no
        // datagram wakes the node and the playout alarm has to do it all.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let mut injected = relayed(HEARD_VOICE, 700, 0);
        injected[1..3].copy_from_slice(&rooms[1].id().0.to_be_bytes());
        clients[1]
            .handle()
            .with(move |p, now, out| {
                p.streams
                    .receive(now, PeerId(1), injected[0], &injected[1..], out)
            })
            .await
            .unwrap()
            .unwrap();
        loop {
            let event = timeout(Duration::from_millis(500), clients[1].next()).await;
            if let Event::Stream { .. } = event.expect("late").unwrap() {
                break;
            }
        }
        mic.close();
        loop {
            if let Event::StreamClosed { .. } = soon(clients[1].next()).await.unwrap() {
                break;
            }
        }
    }

    #[test]
    fn what_tells_of_streams_travels_in_order_with_the_join_answer() {
        let on_messages = |a: &mut Alone| {
            let sends = std::mem::take(&mut a.out.sends);
            assert!(!sends.is_empty());
            sends.iter().all(|s| s.1 == Channel::Messages)
        };
        let mut a = Alone::server();
        a.hear(&open(1, 0)).unwrap();
        assert!(on_messages(&mut a), "OPENED");
        a.enter(PeerId(3), 30, true);
        assert!(on_messages(&mut a), "OPENED for a newcomer");
        a.hear(&close(1)).unwrap();
        a.tick(LINGER);
        assert!(on_messages(&mut a), "CLOSED");
        // And the other way: a leave and rejoin must not be overtaken by an older open.
        let mut c = Alone::client();
        let opened = c.part.open(c.now, ROOM, StreamKind::Voice, &mut c.out);
        assert!(on_messages(&mut c), "OPEN");
        c.part.close(
            opened.unwrap().0.0.into(),
            &c.part.local[&1].over.clone(),
            &mut c.out,
        );
        assert!(on_messages(&mut c), "CLOSE");
    }
}
