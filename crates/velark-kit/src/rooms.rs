//! Joining, leaving and messages to everyone in a room.
//!
//! Everything travels on the `Messages` channel, which keeps its order. So a room message
//! never overtakes the join answer before it or the removal after it, and a leave never
//! overtakes the messages that were sent before it.
//!
//! Wire layout, integers big-endian. Client to server:
//! * `JOIN` request (4), name length (1), name, ticket length (2), ticket
//! * `LEAVE` room (2), member (4)
//! * `SAY` room (2), body
//!
//! Server to client:
//! * `ACCEPTED` request (4), room (2), own member (4), count (2), count members (4 each)
//! * `REFUSED` request (4), why (1), code of the application (1)
//! * `REMOVED` room (2), own member (4), code (1)
//! * `JOINED`, `LEFT` room (2), member (4)
//! * `SAID` room (2), sender (4), body
use crate::{
    event::Event,
    handle::{Back, Handle, Room, number},
    hello::{Agreed, Limits, wire},
    hub::Parts,
    part::{MemberId, Membership, Out, Part, PeerId, Role, RoomId, Violation},
    wire::{Channel, Reader},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};
use tokio::{runtime, sync::oneshot};
use velark_native::PublicKey;

const JOIN: u8 = 0x10;
const LEAVE: u8 = 0x11;
const SAY: u8 = 0x12;
const ACCEPTED: u8 = 0x14;
const REFUSED: u8 = 0x15;
const REMOVED: u8 = 0x16;
const JOINED: u8 = 0x17;
const LEFT: u8 = 0x18;
const SAID: u8 = 0x19;

/// Why a join was refused, on the wire.
const BY_APPLICATION: u8 = 0;
const NO_PLACE: u8 = 1;
const DROPPED: u8 = 2;
const TOO_SMALL: u8 = 3;

/// Largest name of a room, in bytes.
const MAX_NAME: usize = 64;
/// Largest ticket, in bytes.
const MAX_TICKET: usize = 1024;
/// No server may put more members in a room, so a client can bound what it keeps.
const MAX_MEMBERS: usize = 1024;

impl MemberId {
    /// The sender of what the server says itself. No member has this id.
    pub const SERVER: MemberId = MemberId(0);
}

/// Why a join failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum JoinError {
    /// The application of the server refused, with this code.
    Refused(u8),
    /// The room is full, or we are in or asking for too many rooms.
    Full,
    /// The application of the server dropped the request without an answer.
    Dropped,
    /// We are in this room, or asking to be.
    AlreadyJoined,
    /// The name is empty or longer than 64 bytes.
    BadName,
    /// The ticket is longer than 1024 bytes.
    TicketTooLarge,
    /// We accept smaller messages or less state than the server is set to use, see `Limits`.
    LimitsTooSmall,
    /// The session has ended.
    Disconnected,
    /// Only clients join.
    WrongRole,
    /// The node has stopped.
    Closed,
}

/// Why something could not be done with a room.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RoomError {
    /// The room, the membership or the join request is not there any more.
    Gone,
    /// The room has no such member.
    NoSuchMember,
    /// Longer than a receiver accepts.
    TooLarge,
    /// The room is full, or the peer is in too many rooms.
    Full,
    /// The name is empty or longer than 64 bytes.
    BadName,
    /// Only the server, or only a client, can do this.
    WrongRole,
    /// The node has stopped.
    Closed,
}

impl std::fmt::Display for JoinError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "could not join: {self:?}")
    }
}
impl std::error::Error for JoinError {}
impl std::fmt::Display for RoomError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "room: {self:?}")
    }
}
impl std::error::Error for RoomError {}

// ---- the request that the application of the server answers ----

/// Someone wants to join. Answer with `accept` or `refuse`. If all copies are dropped
/// without an answer, the request is refused, and the client sees `JoinError::Dropped`.
#[derive(Clone, Debug)]
pub struct JoinRequest(Arc<Ask>);

#[derive(Debug)]
struct Ask {
    peer: PeerId,
    key: PublicKey,
    /// Ours, not the id of the client, so that an old request cannot answer a new one.
    serial: u64,
    name: String,
    ticket: Vec<u8>,
    back: Back,
    runtime: Option<runtime::Handle>,
    answered: AtomicBool,
}
impl PartialEq for JoinRequest {
    fn eq(&self, other: &Self) -> bool {
        (self.0.peer, self.0.serial) == (other.0.peer, other.0.serial)
    }
}
impl Eq for JoinRequest {}
impl JoinRequest {
    /// The session of the client that asks.
    pub fn peer(&self) -> PeerId {
        self.0.peer
    }
    /// The public key of the client that asks. It has proved that it owns it.
    pub fn key(&self) -> PublicKey {
        self.0.key
    }
    /// The name of the room.
    pub fn room(&self) -> &str {
        &self.0.name
    }
    /// What the client gave to `join`, for the application to judge.
    pub fn ticket(&self) -> &[u8] {
        &self.0.ticket
    }

    pub(crate) fn attach(&mut self, handle: &Handle) {
        // An event that leaves the node has only one copy.
        if let Some(ask) = Arc::get_mut(&mut self.0) {
            ask.back = Back(Some(handle.clone()));
            ask.runtime = runtime::Handle::try_current().ok();
        }
    }

    /// Let the peer in. Creates the room if there is none of this name. Such a room ends when
    /// the last one leaves, together with its state, and the next has another
    /// [`Room::number`]. One from [`Node::open_room`](crate::Node::open_room) stays. `Gone` if the
    /// request was answered before, or the peer has left or has asked again and got in.
    pub async fn accept(&self) -> Result<Room, RoomError> {
        Ok(self.admit().await?.0)
    }

    /// The same, and which member the peer has become. For servers that keep something about
    /// each member: [`Event::MemberJoined`] says it too, but only later.
    pub async fn admit(&self) -> Result<(Room, MemberId), RoomError> {
        let handle = self.0.back.0.clone().ok_or(RoomError::Closed)?;
        let (peer, serial) = (self.0.peer, self.0.serial);
        let accepted = handle
            .with(move |parts, _, out| {
                let id = parts.rooms.accept(peer, serial, out)?;
                let member = parts.rooms.member(id, peer).ok_or(RoomError::Gone)?;
                Ok((id, parts.rooms.era(id), member))
            })
            .await;
        self.0.answered.store(true, Ordering::Relaxed);
        let (id, era, member) = accepted.map_err(|_| RoomError::Closed)??;
        let handle = handle.at(era);
        Ok((Room { id, handle }, member))
    }

    /// Keep the peer out and tell it `code`.
    pub async fn refuse(&self, code: u8) -> Result<(), RoomError> {
        let handle = self.0.back.0.clone().ok_or(RoomError::Closed)?;
        let (peer, serial) = (self.0.peer, self.0.serial);
        let done = handle
            .with(move |parts, _, out| parts.rooms.refuse(peer, serial, code, out))
            .await;
        self.0.answered.store(true, Ordering::Relaxed);
        done.map_err(|_| RoomError::Closed)?
    }
}
impl Drop for Ask {
    fn drop(&mut self) {
        if *self.answered.get_mut() {
            return;
        }
        let (Some(handle), Some(runtime)) = (self.back.0.take(), self.runtime.take()) else {
            return;
        };
        let (peer, serial) = (self.peer, self.serial);
        runtime.spawn(async move {
            let _ = handle
                .with(move |parts, _, out| parts.rooms.drop_request(peer, serial, out))
                .await;
        });
    }
}

// ---- joining ----

/// What a client gets for an accepted join.
pub(crate) struct Grant {
    room: RoomId,
    member: MemberId,
    /// Set if nobody will ever use this membership.
    abandoned: Arc<AtomicBool>,
    era: u32,
}
type Answer = oneshot::Receiver<Result<Grant, JoinError>>;

/// A join that is waited for. If it is dropped after the answer came but before anyone saw
/// it, the membership is given up again.
struct Waiting {
    answer: Option<Answer>,
    handle: Handle,
    runtime: runtime::Handle,
}
impl Drop for Waiting {
    fn drop(&mut self) {
        let Some(mut answer) = self.answer.take() else {
            return;
        };
        // From here on `rooms` sees that nobody waits.
        answer.close();
        let Ok(Ok(grant)) = answer.try_recv() else {
            return;
        };
        // At once, so that a new join does not find the old membership in its way.
        grant.abandoned.store(true, Ordering::Relaxed);
        let handle = self.handle.clone();
        self.runtime.spawn(async move {
            let _ = handle
                .with(move |parts, _, out| {
                    // The ids of a lost session may name something else by now.
                    if parts.rooms.stale(grant.room, grant.era) {
                        return Ok(());
                    }
                    parts.rooms.leave(grant.room, Some(grant.member), out)
                })
                .await;
        });
    }
}

/// Nothing is sent until the future is first polled.
pub(crate) fn join(
    handle: Handle,
    name: &str,
    ticket: &[u8],
) -> impl Future<Output = Result<Room, JoinError>> + Send + 'static + use<> {
    // Checked here too, so that nothing huge is copied.
    let wanted = check(name, ticket).map(|()| (name.to_owned(), ticket.to_vec()));
    async move {
        let (name, ticket) = wanted?;
        enter(handle, name, ticket).await
    }
}

async fn enter(handle: Handle, name: String, ticket: Vec<u8>) -> Result<Room, JoinError> {
    let (back, runtime) = (handle.clone(), runtime::Handle::current());
    let mut waiting = handle
        .with(move |parts, _, out| {
            let answer = parts.rooms.join(name, &ticket, out)?;
            Ok(Waiting {
                answer: Some(answer),
                handle: back,
                runtime,
            })
        })
        .await
        .map_err(|_| JoinError::Closed)??;
    let answer = waiting.answer.as_mut().ok_or(JoinError::Closed)?;
    let answer = answer.await;
    waiting.answer = None;
    let grant = answer.map_err(|_| JoinError::Closed)??;
    Ok(Room {
        id: grant.room,
        handle: handle.at(grant.era),
    })
}

fn check(name: &str, ticket: &[u8]) -> Result<(), JoinError> {
    if name.is_empty() || name.len() > MAX_NAME {
        return Err(JoinError::BadName);
    }
    if ticket.len() > MAX_TICKET {
        return Err(JoinError::TicketTooLarge);
    }
    Ok(())
}

/// See `Node::open_room`.
pub(crate) fn open(
    handle: Handle,
    name: &str,
) -> impl Future<Output = Result<Room, RoomError>> + Send + 'static + use<> {
    let good = check(name, b"").is_ok().then(|| name.to_owned());
    async move {
        let name = good.ok_or(RoomError::BadName)?;
        let opened = handle.with(move |parts, _, _| parts.open_room(&name));
        let (id, era) = opened.await.map_err(|_| RoomError::Closed)??;
        let handle = handle.at(era);
        Ok(Room { id, handle })
    }
}

// The other parts keep something for a room too, and must do so for just as long.
impl Parts {
    pub(crate) fn open_room(&mut self, name: &str) -> Result<(RoomId, u32), RoomError> {
        let id = self.rooms.keep(name)?;
        self.state.keep(id, true);
        self.streams.keep(id, true);
        Ok((id, self.rooms.era(id)))
    }
    pub(crate) fn close_room(
        &mut self,
        id: RoomId,
        code: u8,
        out: &mut Out,
    ) -> Result<(), RoomError> {
        self.rooms.close(id, code, out)?;
        // If there are members, it ends for these when they hear that the last one is out.
        self.state.keep(id, false);
        self.streams.keep(id, false);
        Ok(())
    }
}

// ---- what the application does with a room ----

/// The same room of a server, or on a client the same membership. A room that got the id of one
/// that has ended is another one, and so is a room that was joined again. Do not compare rooms
/// of two nodes.
impl PartialEq for Room {
    fn eq(&self, other: &Self) -> bool {
        self.number() == other.number()
    }
}
impl Eq for Room {}

impl Room {
    async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Rooms, RoomId, &mut Out) -> Result<T, RoomError> + Send + 'static,
    ) -> Result<T, RoomError> {
        let (id, era) = (self.id, self.handle.era());
        let done = self
            .handle
            .with(move |parts, _, out| {
                if parts.rooms.stale(id, era) {
                    return Err(RoomError::Gone);
                }
                f(&mut parts.rooms, id, out)
            })
            .await;
        done.map_err(|_| RoomError::Closed)?
    }

    /// From a client to the application of the server. From the server to every member.
    ///
    /// A client waits here while much of what it sent is still on the way. A server never
    /// waits for its members: one that falls 1 MiB or some 4000 messages behind is disconnected.
    pub async fn send(&self, body: &[u8]) -> Result<(), RoomError> {
        loop {
            let body = body.to_vec();
            let sent = self.run(move |rooms, id, out| match rooms.wait_turn() {
                Some(turn) => Ok(Some(turn)),
                None => rooms.send(id, &body, out).map(|()| None),
            });
            let Some(turn) = sent.await? else {
                return Ok(());
            };
            // It also ends if the node does, which the next round notices.
            let _ = turn.await;
        }
    }
    /// Server only: to one member, as the server.
    pub async fn send_to(&self, member: MemberId, body: &[u8]) -> Result<(), RoomError> {
        let body = body.to_vec();
        self.run(move |rooms, id, out| rooms.send_to(id, member, &body, out))
            .await
    }
    /// Server only: pass on what `from` said to everyone else, under its name.
    pub async fn send_to_others(&self, from: MemberId, body: &[u8]) -> Result<(), RoomError> {
        let body = body.to_vec();
        self.run(move |rooms, id, out| rooms.send_to_others(id, from, &body, out))
            .await
    }
    /// Client only. Events of the room that still wait are dropped. After a lost session and
    /// before `Rejoined`, this stops the room from being joined again.
    pub async fn leave(&self) -> Result<(), RoomError> {
        let (id, era) = (self.id, self.handle.era());
        let done = self
            .handle
            .with(move |parts, _, out| parts.rooms.leave_of(id, era, out));
        let left = done.await.map_err(|_| RoomError::Closed)?;
        // The task drops the waiting events after it has answered, and before it answers
        // anything else. If it has stopped meanwhile, there is nothing to wait for.
        let _ = self.handle.with(|_, _, _| ()).await;
        left
    }
    /// Server only: pass on what `from` said to one other member, under its name.
    pub async fn pass_on(
        &self,
        from: MemberId,
        to: MemberId,
        body: &[u8],
    ) -> Result<(), RoomError> {
        let body = body.to_vec();
        self.run(move |rooms, id, out| rooms.pass_on(id, from, to, &body, out))
            .await
    }
    /// Server only: put a member out and tell it `code`.
    pub async fn kick(&self, member: MemberId, code: u8) -> Result<(), RoomError> {
        self.run(move |rooms, id, out| rooms.kick(id, member, code, out))
            .await
    }
    /// Server only: put all members out, tell them `code`, and end the room with its state.
    pub async fn close(&self, code: u8) -> Result<(), RoomError> {
        let (id, era) = (self.id, self.handle.era());
        let done = self.handle.with(move |parts, _, out| {
            if parts.rooms.stale(id, era) {
                return Err(RoomError::Gone);
            }
            parts.close_room(id, code, out)
        });
        done.await.map_err(|_| RoomError::Closed)?
    }
    /// Who is in the room, in order, ourselves included. On a client this can be ahead of
    /// the `MemberJoined` and `MemberLeft` that still wait.
    pub async fn members(&self) -> Result<Vec<MemberId>, RoomError> {
        self.run(|rooms, id, _| rooms.members(id)).await
    }
    /// Client only: the id that the server gave us.
    pub async fn me(&self) -> Result<MemberId, RoomError> {
        self.run(|rooms, id, _| rooms.me(id)).await
    }
}

// ---- the part ----

struct Pending {
    /// The id that the client gave.
    request: u32,
    name: String,
}

struct Peer {
    /// The key that it proved to own.
    key: PublicKey,
    /// It accepts less than we may send, so it cannot be in a room.
    too_small: bool,
    /// Join requests that the application has not answered, by our serial.
    pending: BTreeMap<u64, Pending>,
    rooms: BTreeMap<RoomId, MemberId>,
}

struct ServerRoom {
    name: String,
    /// Which room of its id this is.
    generation: u32,
    /// Never goes down, so no member id is used twice.
    next_member: u32,
    members: BTreeMap<MemberId, PeerId>,
    /// Our application made it, so it stays without members. No client can cause this.
    kept: bool,
}

#[derive(Default)]
struct Server {
    peers: BTreeMap<PeerId, Peer>,
    rooms: BTreeMap<RoomId, ServerRoom>,
    names: BTreeMap<String, RoomId>,
    last_room: u16,
    serial: u64,
    /// Rooms made so far.
    generations: u32,
}

struct Asked {
    name: String,
    ticket: Vec<u8>,
    waiter: Waiter,
}

enum Waiter {
    App(oneshot::Sender<Result<Grant, JoinError>>),
    /// A room that we join again, by its key in `rejoin`.
    Rejoin(u32),
}

struct Joined {
    name: String,
    me: MemberId,
    others: BTreeSet<MemberId>,
    abandoned: Arc<AtomicBool>,
    /// Kept while we are in the room, to join it again.
    ticket: Vec<u8>,
    /// Which membership this is, of all that we had. A `Room` carries it.
    generation: u32,
}

/// A room that we were in when a session was lost, and are not yet in again.
struct Rejoin {
    name: String,
    ticket: Vec<u8>,
    /// The id and generation that the application knows it by.
    was: RoomId,
    era: u32,
    abandoned: Arc<AtomicBool>,
}

/// A room that was joined again, for as long as the application may not know it. Its old
/// `Room` is then the only one it has to leave with.
struct Unseen {
    was: RoomId,
    era: u32,
    /// The membership now.
    room: RoomId,
    now: u32,
    /// Set once the application has taken `Rejoined`.
    taken: Arc<AtomicBool>,
}

/// What `state` has to do with the values that it kept of a lost room.
pub(crate) enum Carry {
    /// They are the values of this room until its own have arrived.
    Adopt {
        room: RoomId,
        key: u32,
    },
    Forget {
        key: u32,
    },
}

#[derive(Default)]
struct Client {
    /// The server and the largest message that it accepts.
    server: Option<(PeerId, u32)>,
    pending: BTreeMap<u32, Asked>,
    rooms: BTreeMap<RoomId, Joined>,
    request: u32,
    /// Memberships so far, in all sessions.
    generations: u32,
    /// At most as many as `rooms`, by a key that is never used again.
    rejoin: BTreeMap<u32, Rejoin>,
    last_key: u32,
    carried: Vec<Carry>,
    /// Those not taken are of one session, since a client does not dial while the
    /// application is behind. So no more than `rooms`.
    unseen: Vec<Unseen>,
}

pub(crate) struct Rooms {
    role: Role,
    /// Rooms of one session.
    most_rooms: usize,
    /// Members of one room.
    most_members: usize,
    /// Largest message that we accept.
    message: usize,
    /// Keys and bytes of state that we hold, as the hello says them.
    state: (u32, u32),
    /// Fills events until `Event::attach` gives them the real one.
    unattached: Handle,
    /// Client only: too much is on the way, and these want to send more.
    congested: bool,
    waiting: Vec<oneshot::Sender<()>>,
    server: Server,
    client: Client,
    /// What the parts were told, to check it.
    #[cfg(test)]
    moves: Vec<Membership>,
}

fn join_message(request: u32, name: &str, ticket: &[u8]) -> Vec<u8> {
    let mut message = vec![JOIN];
    message.extend(request.to_be_bytes());
    message.push(name.len() as u8);
    message.extend(name.as_bytes());
    message.extend((ticket.len() as u16).to_be_bytes());
    message.extend(ticket);
    message
}
fn head(kind: u8, room: RoomId) -> Vec<u8> {
    let mut out = vec![kind];
    out.extend(room.0.to_be_bytes());
    out
}
fn about(kind: u8, room: RoomId, member: MemberId) -> Vec<u8> {
    let mut out = head(kind, room);
    out.extend(member.0.to_be_bytes());
    out
}
fn said(room: RoomId, from: MemberId, body: &[u8]) -> Vec<u8> {
    let mut out = about(SAID, room, from);
    out.extend(body);
    out
}
fn refused(request: u32, why: u8, code: u8) -> Vec<u8> {
    let mut out = vec![REFUSED];
    out.extend(request.to_be_bytes());
    out.extend([why, code]);
    out
}
/// The message has been read to its end.
fn end(r: &Reader) -> Result<(), Violation> {
    r.0.is_empty().then_some(()).ok_or(Violation)
}
fn room_id(r: &mut Reader) -> Result<RoomId, Violation> {
    r.u16().map(RoomId).ok_or(Violation)
}
fn member_id(r: &mut Reader) -> Result<MemberId, Violation> {
    r.u32().map(MemberId).ok_or(Violation)
}
fn send(out: &mut Out, to: PeerId, message: Vec<u8>) {
    out.send(to, Channel::Messages, message);
}

impl Rooms {
    pub fn new(role: Role, limits: &Limits) -> Self {
        Self {
            role,
            most_rooms: limits.rooms.into(),
            most_members: usize::from(limits.members).min(MAX_MEMBERS),
            message: limits.message.min(64_000) as usize,
            state: (wire(limits.state_keys), wire(limits.state_bytes)),
            unattached: Handle::new().0,
            congested: false,
            waiting: vec![],
            server: Server::default(),
            client: Client::default(),
            #[cfg(test)]
            moves: Vec::new(),
        }
    }

    /// The record that only tests keep would count as memory that grows.
    #[cfg(test)]
    pub fn forget_moves(&mut self) {
        self.moves = Vec::new();
    }

    pub fn congested(&mut self, yes: bool) {
        self.congested = yes;
        if !yes {
            for waiter in self.waiting.drain(..) {
                let _ = waiter.send(());
            }
        }
    }
    /// Something to wait for before sending more, if it is too early for that.
    fn wait_turn(&mut self) -> Option<oneshot::Receiver<()>> {
        if !self.congested {
            return None;
        }
        self.waiting.retain(|w| !w.is_closed());
        let (waiter, turn) = oneshot::channel();
        self.waiting.push(waiter);
        Some(turn)
    }

    fn room(&self, id: RoomId) -> Room {
        Room {
            id,
            handle: self.unattached.at(self.era(id)),
        }
    }
    /// What a `Room` of this id gets now.
    fn era(&self, id: RoomId) -> u32 {
        match self.role {
            Role::Server => self.server.rooms.get(&id).map_or(0, |r| r.generation),
            Role::Client => self.client.rooms.get(&id).map_or(0, |r| r.generation),
        }
    }
    fn only(&self, role: Role) -> Result<(), RoomError> {
        (self.role == role)
            .then_some(())
            .ok_or(RoomError::WrongRole)
    }

    /// A room of the server with nobody in it, for tests of other parts. Its generation
    /// is 0.
    #[cfg(test)]
    pub fn test_room(&mut self, id: RoomId) {
        let room = ServerRoom {
            name: String::new(),
            generation: 0,
            next_member: 1,
            members: BTreeMap::new(),
            kept: false,
        };
        self.server.rooms.insert(id, room);
    }

    // ---- either side ----

    /// Whether a `Room` no longer names what it did. On a server the room of that id has
    /// ended, on a client the membership that it was made for.
    pub fn stale(&self, room: RoomId, era: u32) -> bool {
        match self.role {
            Role::Server => {
                let room = self.server.rooms.get(&room);
                room.is_none_or(|r| r.generation != era)
            }
            Role::Client => {
                let joined = self.client.rooms.get(&room);
                joined.is_none_or(|j| j.generation != era)
            }
        }
    }

    // ---- client: after a lost session ----

    /// Remember the rooms we are in, before the session goes. Returns their keys.
    pub fn park(&mut self) -> Vec<(RoomId, u32)> {
        let client = &mut self.client;
        let mut parked = vec![];
        for (&was, joined) in &client.rooms {
            if joined.abandoned.load(Ordering::Relaxed) {
                continue;
            }
            client.last_key += 1;
            let rejoin = Rejoin {
                name: joined.name.clone(),
                ticket: joined.ticket.clone(),
                was,
                era: joined.generation,
                abandoned: joined.abandoned.clone(),
            };
            client.rejoin.insert(client.last_key, rejoin);
            parked.push((was, client.last_key));
        }
        parked
    }

    /// Nothing will be joined again.
    pub fn forget_rejoins(&mut self) {
        self.client.rejoin.clear();
        self.client.unseen.clear();
        self.client.carried.clear();
    }

    pub fn take_carried(&mut self) -> Vec<Carry> {
        std::mem::take(&mut self.client.carried)
    }

    /// Leave with a `Room` of any age. One of a lost session still works while the
    /// application cannot have a newer one.
    fn leave_of(&mut self, id: RoomId, era: u32, out: &mut Out) -> Result<(), RoomError> {
        if !self.stale(id, era) {
            return self.leave(id, None, out);
        }
        if self.give_up_rejoin(id, era).is_ok() {
            return Ok(());
        }
        let unseen = &self.client.unseen;
        let at = unseen
            .iter()
            .position(|u| (u.was, u.era) == (id, era) && !u.taken.load(Ordering::Relaxed));
        let u = self.client.unseen.remove(at.ok_or(RoomError::Gone)?);
        if !self.stale(u.room, u.now) {
            return self.leave(u.room, None, out);
        }
        // Lost once more in the meantime.
        self.leave_of(u.room, u.now, out)?;
        out.forget.push(u.room);
        Ok(())
    }

    fn give_up_rejoin(&mut self, was: RoomId, era: u32) -> Result<(), RoomError> {
        let found = self.client.rejoin.iter();
        let mut found = found.filter(|(_, r)| (r.was, r.era) == (was, era));
        let key = *found.next().ok_or(RoomError::Gone)?.0;
        self.client.rejoin.remove(&key);
        self.client.carried.push(Carry::Forget { key });
        Ok(())
    }

    /// Ask for the rooms of the lost session again.
    fn rejoin(&mut self, server: PeerId, out: &mut Out) {
        let client = &mut self.client;
        let gone = |r: &Rejoin| r.abandoned.load(Ordering::Relaxed);
        let dropped = client.rejoin.iter().filter(|(_, r)| gone(r));
        let dropped: Vec<u32> = dropped.map(|(&key, _)| key).collect();
        for key in dropped {
            client.rejoin.remove(&key);
            client.carried.push(Carry::Forget { key });
        }
        for (&key, r) in &client.rejoin {
            client.request = client.request.wrapping_add(1);
            send(
                out,
                server,
                join_message(client.request, &r.name, &r.ticket),
            );
            let asked = Asked {
                name: r.name.clone(),
                ticket: r.ticket.clone(),
                waiter: Waiter::Rejoin(key),
            };
            client.pending.insert(client.request, asked);
        }
    }

    // ---- server: answers ----

    fn take_request(&mut self, peer: PeerId, serial: u64) -> Option<Pending> {
        self.server.peers.get_mut(&peer)?.pending.remove(&serial)
    }

    fn refuse(
        &mut self,
        peer: PeerId,
        serial: u64,
        code: u8,
        out: &mut Out,
    ) -> Result<(), RoomError> {
        let asked = self.take_request(peer, serial).ok_or(RoomError::Gone)?;
        send(out, peer, refused(asked.request, BY_APPLICATION, code));
        Ok(())
    }

    fn drop_request(&mut self, peer: PeerId, serial: u64, out: &mut Out) {
        if let Some(asked) = self.take_request(peer, serial) {
            send(out, peer, refused(asked.request, DROPPED, 0));
        }
    }

    fn accept(&mut self, peer: PeerId, serial: u64, out: &mut Out) -> Result<RoomId, RoomError> {
        let asked = self.take_request(peer, serial).ok_or(RoomError::Gone)?;
        // A client asks again only after it gave up on what it asked before.
        self.drop_older(peer, serial, &asked.name, out);
        let existing = self.server.names.get(&asked.name).copied();
        let state = self.server.peers.get(&peer).ok_or(RoomError::Gone)?;
        let old = existing.and_then(|id| Some((id, *state.rooms.get(&id)?)));
        let room = existing.and_then(|id| self.server.rooms.get(&id));
        let full = old.is_none()
            && (state.rooms.len() >= self.most_rooms
                || room.map_or(0, |r| r.members.len()) >= self.most_members
                || room.is_some_and(|r| r.next_member == u32::MAX));
        if full {
            send(out, peer, refused(asked.request, NO_PLACE, 0));
            return Err(RoomError::Full);
        }
        // The client has let go of an earlier membership, though its leave may be on the way.
        if let Some((id, member)) = old {
            self.exit(id, member, None, out);
        }
        let Some(id) = self.open(&asked.name) else {
            send(out, peer, refused(asked.request, NO_PLACE, 0));
            return Err(RoomError::Full);
        };
        self.enter(id, peer, asked.request, out)?;
        Ok(id)
    }

    fn drop_older(&mut self, peer: PeerId, serial: u64, name: &str, out: &mut Out) {
        let Some(state) = self.server.peers.get_mut(&peer) else {
            return;
        };
        state.pending.retain(|&older, asked| {
            let stale = older < serial && asked.name == name;
            if stale {
                send(out, peer, refused(asked.request, DROPPED, 0));
            }
            !stale
        });
    }

    /// The room of this name, which is made if needed. `None` if all ids are taken.
    fn open(&mut self, name: &str) -> Option<RoomId> {
        let server = &mut self.server;
        if let Some(&id) = server.names.get(name) {
            return Some(id);
        }
        if server.rooms.len() > usize::from(u16::MAX) {
            return None;
        }
        // Go round all ids before using one again.
        let mut id = server.last_room;
        loop {
            id = id.wrapping_add(1);
            if !server.rooms.contains_key(&RoomId(id)) {
                break;
            }
        }
        server.last_room = id;
        server.generations = server.generations.wrapping_add(1);
        let room = ServerRoom {
            name: name.to_owned(),
            generation: server.generations,
            next_member: 1,
            members: BTreeMap::new(),
            kept: false,
        };
        server.rooms.insert(RoomId(id), room);
        server.names.insert(name.to_owned(), RoomId(id));
        Some(RoomId(id))
    }

    fn enter(
        &mut self,
        id: RoomId,
        peer: PeerId,
        request: u32,
        out: &mut Out,
    ) -> Result<(), RoomError> {
        let handle = self.room(id);
        let room = self.server.rooms.get_mut(&id).ok_or(RoomError::Gone)?;
        let state = self.server.peers.get_mut(&peer).ok_or(RoomError::Gone)?;
        let member = MemberId(room.next_member);
        room.next_member += 1;

        let mut answer = vec![ACCEPTED];
        answer.extend(request.to_be_bytes());
        answer.extend(id.0.to_be_bytes());
        answer.extend(member.0.to_be_bytes());
        answer.extend((room.members.len() as u16).to_be_bytes());
        for other in room.members.keys() {
            answer.extend(other.0.to_be_bytes());
        }
        send(out, peer, answer);
        for &other in room.members.values() {
            send(out, other, about(JOINED, id, member));
        }
        room.members.insert(member, peer);
        state.rooms.insert(id, member);
        out.moved(Membership {
            room: id,
            peer,
            member,
            era: room.generation,
            inside: true,
        });
        out.event(Event::MemberJoined {
            room: handle,
            member,
            peer: Some(peer),
        });
        Ok(())
    }

    /// Take a member out. `code` is told to it if the server put it out.
    fn exit(&mut self, id: RoomId, member: MemberId, code: Option<u8>, out: &mut Out) {
        let handle = self.room(id);
        let Some(room) = self.server.rooms.get_mut(&id) else {
            return;
        };
        let Some(peer) = room.members.remove(&member) else {
            return;
        };
        if let Some(state) = self.server.peers.get_mut(&peer) {
            state.rooms.remove(&id);
        }
        if let Some(code) = code {
            let mut message = about(REMOVED, id, member);
            message.push(code);
            send(out, peer, message);
        }
        for &other in room.members.values() {
            send(out, other, about(LEFT, id, member));
        }
        out.moved(Membership {
            room: id,
            peer,
            member,
            era: room.generation,
            inside: false,
        });
        out.event(Event::MemberLeft {
            room: handle,
            member,
            peer: Some(peer),
        });
        if room.members.is_empty() && !room.kept {
            self.server.names.remove(&room.name);
            self.server.rooms.remove(&id);
        }
    }

    /// The room of this name, which stays from now on until `close`.
    fn keep(&mut self, name: &str) -> Result<RoomId, RoomError> {
        self.only(Role::Server)?;
        let id = self.open(name).ok_or(RoomError::Full)?;
        if let Some(room) = self.server.rooms.get_mut(&id) {
            room.kept = true;
        }
        Ok(id)
    }

    fn close(&mut self, id: RoomId, code: u8, out: &mut Out) -> Result<(), RoomError> {
        self.only(Role::Server)?;
        let room = self.server.rooms.get_mut(&id).ok_or(RoomError::Gone)?;
        room.kept = false;
        if room.members.is_empty() {
            self.server.names.remove(&room.name);
            self.server.rooms.remove(&id);
            return Ok(());
        }
        for member in self.members(id)? {
            self.exit(id, member, Some(code), out);
        }
        Ok(())
    }

    fn kick(
        &mut self,
        id: RoomId,
        member: MemberId,
        code: u8,
        out: &mut Out,
    ) -> Result<(), RoomError> {
        self.only(Role::Server)?;
        let room = self.server.rooms.get(&id).ok_or(RoomError::Gone)?;
        if !room.members.contains_key(&member) {
            return Err(RoomError::NoSuchMember);
        }
        self.exit(id, member, Some(code), out);
        Ok(())
    }

    // ---- messages of our application ----

    /// Which member of a room a peer of the server is.
    fn member(&self, id: RoomId, peer: PeerId) -> Option<MemberId> {
        self.server.peers.get(&peer)?.rooms.get(&id).copied()
    }

    fn members(&self, id: RoomId) -> Result<Vec<MemberId>, RoomError> {
        if self.role == Role::Server {
            let room = self.server.rooms.get(&id).ok_or(RoomError::Gone)?;
            return Ok(room.members.keys().copied().collect());
        }
        let room = self.client.rooms.get(&id).ok_or(RoomError::Gone)?;
        let mut all = room.others.clone();
        all.insert(room.me);
        Ok(all.into_iter().collect())
    }

    /// Send to some members of a room, to all of them or to none.
    fn relay(
        &self,
        id: RoomId,
        from: MemberId,
        body: &[u8],
        wanted: impl Fn(MemberId) -> bool,
        out: &mut Out,
    ) -> Result<(), RoomError> {
        let room = self.server.rooms.get(&id).ok_or(RoomError::Gone)?;
        let to: Vec<PeerId> = (room.members.iter())
            .filter(|(m, _)| wanted(**m))
            .map(|(_, &p)| p)
            .collect();
        // Every member takes what we do, or it was not let in.
        if body.len() > self.message {
            return Err(RoomError::TooLarge);
        }
        for peer in to {
            send(out, peer, said(id, from, body));
        }
        Ok(())
    }

    /// To one member, however many there are.
    fn tell(
        &self,
        id: RoomId,
        from: MemberId,
        to: MemberId,
        body: &[u8],
        out: &mut Out,
    ) -> Result<(), RoomError> {
        let room = self.server.rooms.get(&id).ok_or(RoomError::Gone)?;
        let &peer = room.members.get(&to).ok_or(RoomError::NoSuchMember)?;
        if body.len() > self.message {
            return Err(RoomError::TooLarge);
        }
        send(out, peer, said(id, from, body));
        Ok(())
    }

    fn send(&mut self, id: RoomId, body: &[u8], out: &mut Out) -> Result<(), RoomError> {
        if self.role == Role::Server {
            return self.relay(id, MemberId::SERVER, body, |_| true, out);
        }
        let (server, limit) = self.client.server.ok_or(RoomError::Gone)?;
        if !self.client.rooms.contains_key(&id) {
            return Err(RoomError::Gone);
        }
        if body.len() > limit as usize {
            return Err(RoomError::TooLarge);
        }
        let mut message = head(SAY, id);
        message.extend(body);
        send(out, server, message);
        Ok(())
    }

    fn send_to(
        &mut self,
        id: RoomId,
        member: MemberId,
        body: &[u8],
        out: &mut Out,
    ) -> Result<(), RoomError> {
        self.only(Role::Server)?;
        self.tell(id, MemberId::SERVER, member, body, out)
    }

    fn pass_on(
        &mut self,
        id: RoomId,
        from: MemberId,
        to: MemberId,
        body: &[u8],
        out: &mut Out,
    ) -> Result<(), RoomError> {
        self.only(Role::Server)?;
        let room = self.server.rooms.get(&id).ok_or(RoomError::Gone)?;
        let never = from == MemberId::SERVER || from.0 >= room.next_member;
        if never || from == to {
            return Err(RoomError::NoSuchMember);
        }
        self.tell(id, from, to, body, out)
    }

    fn send_to_others(
        &mut self,
        id: RoomId,
        from: MemberId,
        body: &[u8],
        out: &mut Out,
    ) -> Result<(), RoomError> {
        self.only(Role::Server)?;
        let room = self.server.rooms.get(&id).ok_or(RoomError::Gone)?;
        // The sender may have left since it spoke, which is fine.
        if from == MemberId::SERVER || from.0 >= room.next_member {
            return Err(RoomError::NoSuchMember);
        }
        self.relay(id, from, body, |m| m != from, out)
    }

    /// Who a client is, for its join requests.
    pub fn identify(&mut self, peer: PeerId, key: PublicKey) {
        if let Some(state) = self.server.peers.get_mut(&peer) {
            state.key = key;
        }
    }

    // ---- client: what the application asks ----

    fn join(&mut self, name: String, ticket: &[u8], out: &mut Out) -> Result<Answer, JoinError> {
        if self.role != Role::Client {
            return Err(JoinError::WrongRole);
        }
        check(&name, ticket)?;
        let rejoining = |r: &Rejoin| r.name == name && !r.abandoned.load(Ordering::Relaxed);
        if self.client.rejoin.values().any(rejoining) {
            return Err(JoinError::AlreadyJoined);
        }
        let (server, _) = self.client.server.ok_or(JoinError::Disconnected)?;
        self.forget_abandoned(out);
        let client = &mut self.client;
        let waiting =
            |a: &Asked| a.name == name && matches!(&a.waiter, Waiter::App(w) if !w.is_closed());
        if client.rooms.values().any(|r| r.name == name) || client.pending.values().any(waiting) {
            return Err(JoinError::AlreadyJoined);
        }
        // Joins that nobody waits for count until the server answers them.
        if client.rooms.len() + client.pending.len() >= self.most_rooms {
            return Err(JoinError::Full);
        }
        client.request = client.request.wrapping_add(1);
        send(out, server, join_message(client.request, &name, ticket));
        let (waiter, answer) = oneshot::channel();
        let asked = Asked {
            name,
            ticket: ticket.to_vec(),
            waiter: Waiter::App(waiter),
        };
        client.pending.insert(client.request, asked);
        Ok(answer)
    }

    fn forget_abandoned(&mut self, out: &mut Out) {
        let gone: Vec<RoomId> = (self.client.rooms.iter())
            .filter(|(_, r)| r.abandoned.load(Ordering::Relaxed))
            .map(|(&id, _)| id)
            .collect();
        for id in gone {
            let _ = self.leave(id, None, out);
        }
    }

    /// Leave a room, or only the given membership of it.
    fn leave(
        &mut self,
        id: RoomId,
        only: Option<MemberId>,
        out: &mut Out,
    ) -> Result<(), RoomError> {
        self.only(Role::Client)?;
        let (server, _) = self.client.server.ok_or(RoomError::Gone)?;
        let joined = self.client.rooms.get(&id).ok_or(RoomError::Gone)?;
        let (member, era) = (joined.me, joined.generation);
        if only.is_some_and(|m| m != member) {
            return Err(RoomError::Gone);
        }
        self.client.rooms.remove(&id);
        out.forget.push(id);
        send(out, server, about(LEAVE, id, member));
        out.moved(Membership {
            room: id,
            peer: server,
            member,
            era,
            inside: false,
        });
        Ok(())
    }

    fn me(&self, id: RoomId) -> Result<MemberId, RoomError> {
        self.only(Role::Client)?;
        let room = self.client.rooms.get(&id).ok_or(RoomError::Gone)?;
        Ok(room.me)
    }

    // ---- what arrives at the server ----

    fn at_server(
        &mut self,
        from: PeerId,
        kind: u8,
        mut r: Reader,
        out: &mut Out,
    ) -> Result<(), Violation> {
        match kind {
            JOIN => self.asked(from, r, out),
            LEAVE => {
                let (id, member) = (room_id(&mut r)?, member_id(&mut r)?);
                end(&r)?;
                // Neither the room nor the member may still be there. Naming the member of
                // somebody else, or one that never was, is a forgery.
                let Some(room) = self.server.rooms.get(&id) else {
                    return Ok(());
                };
                match room.members.get(&member) {
                    Some(&peer) if peer == from => self.exit(id, member, None, out),
                    Some(_) => return Err(Violation),
                    None if member == MemberId::SERVER || member.0 >= room.next_member => {
                        return Err(Violation);
                    }
                    None => {}
                }
                Ok(())
            }
            SAY => {
                let id = room_id(&mut r)?;
                if r.0.len() > self.message {
                    return Err(Violation);
                }
                // It may have been put out while this was on its way.
                let member = self.server.peers.get(&from).and_then(|p| p.rooms.get(&id));
                if let Some(&member) = member {
                    out.event(Event::Message {
                        room: self.room(id),
                        from: member,
                        body: r.0.to_vec(),
                    });
                }
                Ok(())
            }
            _ => Err(Violation),
        }
    }

    fn asked(&mut self, from: PeerId, mut r: Reader, out: &mut Out) -> Result<(), Violation> {
        let request = r.u32().ok_or(Violation)?;
        let length = r.u8().ok_or(Violation)?;
        let name = r.bytes(length.into()).ok_or(Violation)?;
        let length = r.u16().ok_or(Violation)?;
        let ticket = r.bytes(length.into()).ok_or(Violation)?;
        end(&r)?;
        let name = std::str::from_utf8(name).map_err(|_| Violation)?;
        check(name, ticket).map_err(|_| Violation)?;
        let state = self.server.peers.get_mut(&from).ok_or(Violation)?;
        if state.pending.values().any(|p| p.request == request) {
            return Err(Violation);
        }
        // Limits are compared here and never again. The application does not hear of it.
        if state.too_small {
            send(out, from, refused(request, TOO_SMALL, 0));
            return Ok(());
        }
        // The limit of the peer may be larger than ours, so this is no violation.
        if state.pending.len() >= self.most_rooms {
            send(out, from, refused(request, NO_PLACE, 0));
            return Ok(());
        }
        self.server.serial += 1;
        let serial = self.server.serial;
        let pending = Pending {
            request,
            name: name.to_owned(),
        };
        state.pending.insert(serial, pending);
        out.event(Event::JoinRequest(JoinRequest(Arc::new(Ask {
            peer: from,
            key: state.key,
            serial,
            name: name.to_owned(),
            ticket: ticket.to_vec(),
            back: Back::default(),
            runtime: None,
            answered: AtomicBool::new(false),
        }))));
        Ok(())
    }

    // ---- what arrives at a client ----

    fn at_client(
        &mut self,
        from: PeerId,
        kind: u8,
        mut r: Reader,
        out: &mut Out,
    ) -> Result<(), Violation> {
        match kind {
            ACCEPTED => self.accepted(from, r, out),
            REFUSED => {
                let request = r.u32().ok_or(Violation)?;
                let why = r.u8().ok_or(Violation)?;
                let code = r.u8().ok_or(Violation)?;
                end(&r)?;
                let error = match why {
                    BY_APPLICATION => JoinError::Refused(code),
                    NO_PLACE => JoinError::Full,
                    DROPPED => JoinError::Dropped,
                    TOO_SMALL => JoinError::LimitsTooSmall,
                    _ => return Err(Violation),
                };
                let asked = self.client.pending.remove(&request).ok_or(Violation)?;
                match asked.waiter {
                    Waiter::App(waiter) => {
                        let _ = waiter.send(Err(error));
                    }
                    Waiter::Rejoin(key) => {
                        if let Some(r) = self.client.rejoin.remove(&key) {
                            self.client.carried.push(Carry::Forget { key });
                            let was = number(r.was, r.era);
                            out.event(Event::RejoinFailed { was, error });
                        }
                    }
                }
                Ok(())
            }
            REMOVED => {
                let (id, member) = (room_id(&mut r)?, member_id(&mut r)?);
                let code = r.u8().ok_or(Violation)?;
                end(&r)?;
                // We may have left while this was on its way.
                if self.client.rooms.get(&id).is_some_and(|j| j.me == member) {
                    // Made while the membership is still there to name.
                    let room = self.room(id);
                    let era = room.handle.era();
                    self.client.rooms.remove(&id);
                    out.moved(Membership {
                        room: id,
                        peer: from,
                        member,
                        era,
                        inside: false,
                    });
                    out.event(Event::Removed { room, code });
                }
                Ok(())
            }
            JOINED | LEFT => {
                let (id, member) = (room_id(&mut r)?, member_id(&mut r)?);
                end(&r)?;
                let room = self.room(id);
                let most = MAX_MEMBERS - 1;
                let Some(joined) = self.client.rooms.get_mut(&id) else {
                    return Ok(());
                };
                if member == MemberId::SERVER || member == joined.me {
                    return Err(Violation);
                }
                if kind == JOINED {
                    if joined.others.len() >= most || !joined.others.insert(member) {
                        return Err(Violation);
                    }
                    out.event(Event::MemberJoined {
                        room,
                        member,
                        peer: None,
                    });
                } else {
                    if !joined.others.remove(&member) {
                        return Err(Violation);
                    }
                    out.event(Event::MemberLeft {
                        room,
                        member,
                        peer: None,
                    });
                }
                Ok(())
            }
            SAID => {
                let (id, sender) = (room_id(&mut r)?, member_id(&mut r)?);
                if r.0.len() > self.message {
                    return Err(Violation);
                }
                if self.client.rooms.contains_key(&id) {
                    out.event(Event::Message {
                        room: self.room(id),
                        from: sender,
                        body: r.0.to_vec(),
                    });
                }
                Ok(())
            }
            _ => Err(Violation),
        }
    }

    fn accepted(&mut self, from: PeerId, mut r: Reader, out: &mut Out) -> Result<(), Violation> {
        let request = r.u32().ok_or(Violation)?;
        let (id, me) = (room_id(&mut r)?, member_id(&mut r)?);
        let count = usize::from(r.u16().ok_or(Violation)?);
        if me == MemberId::SERVER || count >= MAX_MEMBERS {
            return Err(Violation);
        }
        let mut others = BTreeSet::new();
        for _ in 0..count {
            let other = member_id(&mut r)?;
            if other == MemberId::SERVER || other == me || !others.insert(other) {
                return Err(Violation);
            }
        }
        end(&r)?;
        let asked = self.client.pending.remove(&request).ok_or(Violation)?;
        if self.client.rooms.contains_key(&id) {
            return Err(Violation);
        }
        let abandoned = Arc::new(AtomicBool::new(false));
        self.client.generations = self.client.generations.wrapping_add(1);
        let generation = self.client.generations;
        // The room as the application knew it, if this is one that we join again.
        let mut again = None;
        let abandoned = match asked.waiter {
            Waiter::App(waiter) => {
                let grant = Grant {
                    room: id,
                    member: me,
                    abandoned: abandoned.clone(),
                    era: generation,
                };
                // Nobody waits any more, so leave again. The parts never hear of it.
                if waiter.send(Ok(grant)).is_err() {
                    send(out, from, about(LEAVE, id, me));
                    return Ok(());
                }
                abandoned
            }
            Waiter::Rejoin(key) => {
                let wanted = self.client.rejoin.remove(&key);
                let wanted = wanted.filter(|r| !r.abandoned.load(Ordering::Relaxed));
                let Some(r) = wanted else {
                    self.client.carried.push(Carry::Forget { key });
                    send(out, from, about(LEAVE, id, me));
                    return Ok(());
                };
                again = Some((r.was, r.era, key));
                r.abandoned
            }
        };
        let joined = Joined {
            name: asked.name,
            me,
            others: others.clone(),
            abandoned,
            ticket: asked.ticket,
            generation,
        };
        self.client.rooms.insert(id, joined);
        out.moved(Membership {
            room: id,
            peer: from,
            member: me,
            era: generation,
            inside: true,
        });
        if let Some((was, era, key)) = again {
            self.client.carried.push(Carry::Adopt { room: id, key });
            let taken = Arc::new(AtomicBool::new(false));
            let mut room = self.room(id);
            room.handle = room.handle.watched(taken.clone());
            let unseen = &mut self.client.unseen;
            unseen.retain(|u| !u.taken.load(Ordering::Relaxed));
            unseen.push(Unseen {
                was,
                era,
                room: id,
                now: generation,
                taken,
            });
            let was = number(was, era);
            out.event(Event::Rejoined { room, was });
        }
        for &member in &others {
            out.event(Event::MemberJoined {
                room: self.room(id),
                member,
                peer: None,
            });
        }
        Ok(())
    }
}

impl Part for Rooms {
    fn came(&mut self, _now: Instant, peer: PeerId, agreed: &Agreed, out: &mut Out) {
        match self.role {
            Role::Server => {
                let state = Peer {
                    // `identify` follows at once, before anything of the peer is read.
                    key: [0; 32],
                    too_small: (agreed.message as usize) < self.message
                        || agreed.state_keys < self.state.0
                        || agreed.state_bytes < self.state.1,
                    pending: BTreeMap::new(),
                    rooms: BTreeMap::new(),
                };
                self.server.peers.insert(peer, state);
            }
            Role::Client => {
                self.client.server = Some((peer, agreed.message));
                self.rejoin(peer, out);
            }
        }
    }

    fn receive(
        &mut self,
        _now: Instant,
        from: PeerId,
        kind: u8,
        body: &[u8],
        out: &mut Out,
    ) -> Result<(), Violation> {
        match self.role {
            Role::Server => self.at_server(from, kind, Reader(body), out),
            Role::Client => self.at_client(from, kind, Reader(body), out),
        }
    }

    #[cfg(test)]
    fn moved(&mut self, _now: Instant, membership: Membership, _out: &mut Out) {
        self.moves.push(membership);
    }

    fn gone(&mut self, _now: Instant, peer: PeerId, out: &mut Out) {
        if self.role == Role::Server {
            let Some(state) = self.server.peers.remove(&peer) else {
                return;
            };
            for (id, member) in state.rooms {
                self.exit(id, member, None, out);
            }
            return;
        }
        self.client.server = None;
        for (_, asked) in std::mem::take(&mut self.client.pending) {
            // A rejoin stays in `rejoin` for the next session.
            if let Waiter::App(waiter) = asked.waiter {
                let _ = waiter.send(Err(JoinError::Disconnected));
            }
        }
        for (id, joined) in std::mem::take(&mut self.client.rooms) {
            out.moved(Membership {
                room: id,
                peer,
                member: joined.me,
                era: joined.generation,
                inside: false,
            });
        }
    }
}

#[cfg(test)]
#[path = "reconnect_sim.rs"]
mod reconnect_sim;

#[cfg(test)]
#[path = "video_sim.rs"]
mod video_sim;

#[cfg(test)]
mod fuzz;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{StateError, StreamError, StreamId, StreamKind, streams::Route};
    use crate::{
        hub::Hub,
        node::Node,
        sim::{Link, World},
    };
    use std::time::Duration;
    use velark_native::Identity;

    const LONG: Duration = Duration::from_secs(30);

    // ---- helpers for the simulated network ----

    /// A server and clients that have met, the server with limits of its own.
    fn world_with(seed: u64, link: Link, server: Limits, clients: &[Limits]) -> World {
        let mut w = World::new(seed, clients.len(), link);
        w.nodes[0].hub = Hub::new(Role::Server, &server);
        for (i, limits) in clients.iter().enumerate() {
            w.nodes[i + 1].hub = Hub::new(Role::Client, limits);
        }
        for i in 1..=clients.len() {
            w.dial(i);
        }
        let n = clients.len();
        let met = |w: &mut World| {
            w.nodes[0].events.len() >= n && w.nodes[1..].iter().all(|n| !n.events.is_empty())
        };
        assert!(w.run(LONG, met), "seed {seed}");
        for node in &mut w.nodes {
            node.events.clear();
        }
        w
    }
    fn world(seed: u64, clients: usize, link: Link) -> World {
        let limits = vec![Limits::default(); clients];
        world_with(seed, link, Limits::default(), &limits)
    }
    fn settle(w: &mut World) {
        w.run(Duration::from_secs(5), |_| false);
    }
    fn with<T>(w: &mut World, node: usize, f: impl FnOnce(&mut Rooms, &mut Out) -> T) -> T {
        let now = w.now;
        w.nodes[node]
            .hub
            .with(now, |parts, _, out| f(&mut parts.rooms, out))
    }
    fn events(w: &mut World, node: usize) -> Vec<Event> {
        std::mem::take(&mut w.nodes[node].events)
    }
    fn ask(w: &mut World, client: usize, name: &str) -> Answer {
        with(w, client, |r, out| r.join(name.into(), b"ticket", out)).unwrap()
    }
    /// The join requests that have arrived at the server.
    fn requests(w: &mut World) -> Vec<JoinRequest> {
        let mut all = vec![];
        w.nodes[0].events.retain(|e| match e {
            Event::JoinRequest(ask) => {
                all.push(ask.clone());
                false
            }
            _ => true,
        });
        all
    }
    fn next_requests(w: &mut World, count: usize) -> Vec<JoinRequest> {
        let mut all = vec![];
        for _ in 0..3000 {
            all.extend(requests(w));
            if all.len() >= count {
                break;
            }
            w.run(Duration::from_millis(10), |_| false);
        }
        assert_eq!(all.len(), count);
        all
    }
    fn accept(w: &mut World, ask: &JoinRequest) -> Result<RoomId, RoomError> {
        let (peer, serial) = (ask.0.peer, ask.0.serial);
        with(w, 0, |r, out| r.accept(peer, serial, out))
    }
    /// Join and be let in.
    fn enter(w: &mut World, client: usize, name: &str) -> (RoomId, MemberId) {
        let mut answer = ask(w, client, name);
        let request = next_requests(w, 1).remove(0);
        accept(w, &request).unwrap();
        settle(w);
        let grant = answer.try_recv().unwrap().unwrap();
        (grant.room, grant.member)
    }
    fn messages(events: &[Event]) -> Vec<(u16, u32, Vec<u8>)> {
        let message = |e: &Event| match e {
            Event::Message { room, from, body } => Some((room.id().0, from.0, body.clone())),
            _ => None,
        };
        events.iter().filter_map(message).collect()
    }
    /// A client says something 60 times a second, and the server answers each at once with
    /// 200 bytes: what a player presses, and what the world does with it. In messages, or in
    /// a data stream each way. Returns how long each took.
    fn play(
        seed: u64,
        link: Link,
        streams: bool,
        hz: u32,
        count: u32,
    ) -> (Vec<Duration>, (u64, u64)) {
        let mut w = world(seed, 1, link);
        let (room, me) = enter(&mut w, 1, "a");
        let now = w.now;
        let (data, all) = (StreamKind::Data, None);
        let input = w.nodes[1].hub.with(now, |p, now, out| {
            p.streams.start(now, room, all, data, out).unwrap()
        });
        let world = w.nodes[0].hub.with(now, |p, now, out| {
            p.streams.hear(room, data, crate::Hear::Alone).unwrap();
            p.streams.start(now, room, Some(me), data, out).unwrap()
        });
        settle(&mut w);
        let say = |w: &mut World, node: usize, number: u32| {
            let mut body = [0; 200];
            body[..4].copy_from_slice(&number.to_be_bytes());
            let body = &body[..if node == 0 { 200 } else { 30 }];
            let (slot, _, over, _) = if node == 0 { &world } else { &input };
            let now = w.now;
            w.nodes[node].hub.with(now, |p, now, out| match streams {
                true => p
                    .streams
                    .push(now, *slot, over, (number, 0, None), body, out),
                false => p.rooms.send(room, body, out).unwrap(),
            });
        };
        let said = |w: &mut World, node: usize| -> Vec<u32> {
            let body = |e: Event| match e {
                Event::Message { body, .. } => Some(body),
                Event::Stream { frame, .. } => Some(frame.data),
                _ => None,
            };
            (events(w, node).into_iter().filter_map(body))
                .map(|b| u32::from_be_bytes(b[..4].try_into().unwrap()))
                .collect()
        };
        let (start, mut took) = (w.now, vec![]);
        let every = Duration::from_secs(1) / hz;
        let before = w.sent;
        for number in 0..count + 2 * hz {
            if number < count {
                say(&mut w, 1, number);
            }
            let end = start + every * (number + 1);
            while w.now < end {
                let left = end - w.now;
                w.run(left, |w| w.nodes.iter().any(|n| !n.events.is_empty()));
                for number in said(&mut w, 0) {
                    say(&mut w, 0, number);
                }
                for number in said(&mut w, 1) {
                    took.push(w.now - (start + every * number));
                }
            }
        }
        (took, (w.sent.0 - before.0, w.sent.1 - before.1))
    }

    #[test]
    fn a_lost_input_does_not_hold_up_the_next_ones() {
        let late = |streams| {
            let mut took = vec![];
            for seed in 1..=4 {
                let link = Link {
                    loss: 5,
                    ..Link::good()
                };
                took.extend(play(seed, link, streams, 60, 3000).0);
            }
            assert!(took.len() > 11_980, "{}", took.len());
            took.sort();
            took[took.len() * 99 / 100]
        };
        // Until some are lost, nobody knows that the way loses any.
        let (messages, streams) = (late(false), late(true));
        assert!(streams * 5 < messages * 4, "{streams:?} {messages:?}");
        assert!(streams < Duration::from_millis(55), "{streams:?}");
    }

    /// `cargo test -p velark-kit --release --lib report_input -- --ignored --nocapture`
    #[test]
    #[ignore = "benchmark"]
    fn report_input() {
        println!(
            "| a second | RTT | loss | way | came back | p50 | p95 | p99 | p99.9 | packets | bytes |"
        );
        println!("|--:|--:|--:|---|--:|--:|--:|--:|--:|--:|--:|");
        let paths = [(20, 0), (20, 2), (40, 5), (60, 2), (60, 10), (120, 5)];
        for (hz, (rtt, loss)) in [60, 20].into_iter().flat_map(|hz| paths.map(|p| (hz, p))) {
            for streams in [false, true] {
                let (mut took, mut sent) = (vec![], (0, 0));
                let (seeds, count) = (10, 100 * hz);
                for seed in 1..=seeds {
                    let link = Link {
                        delay: Duration::from_millis(rtt / 2),
                        loss,
                        ..Link::good()
                    };
                    let (each, cost) = play(seed, link, streams, hz, count);
                    took.extend(each);
                    sent = (sent.0 + cost.0, sent.1 + cost.1);
                }
                took.sort();
                let at = |p: f64| took[(took.len() as f64 * p) as usize].as_secs_f64() * 1e3;
                let all = seeds as f64 * f64::from(count);
                println!(
                    "| {hz} | {rtt} ms | {loss} % | {} | {:.2} % | {:.0} | {:.0} | {:.0} | {:.0} | {:.1} | {:.0} |",
                    if streams { "streams" } else { "messages" },
                    100.0 * took.len() as f64 / all,
                    at(0.5),
                    at(0.95),
                    at(0.99),
                    at(0.999),
                    sent.0 as f64 / all,
                    sent.1 as f64 / all
                );
            }
        }
    }

    #[test]
    fn both_sides_name_the_same_members() {
        let mut w = world(3, 3, Link::good());
        let ids: Vec<_> = (1..4).map(|i| enter(&mut w, i, "a")).collect();
        let room = ids[0].0;
        let all: Vec<_> = ids.iter().map(|i| i.1).collect();
        for node in 0..4 {
            assert_eq!(
                with(&mut w, node, |r, _| r.members(room)).as_ref(),
                Ok(&all)
            );
        }
        with(&mut w, 1, |r, out| r.leave(room, None, out)).unwrap();
        settle(&mut w);
        assert_eq!(
            with(&mut w, 1, |r, _| r.members(room)),
            Err(RoomError::Gone)
        );
        for node in [0, 2, 3] {
            let left = with(&mut w, node, |r, _| r.members(room)).unwrap();
            assert_eq!(left, all[1..]);
        }
    }
    fn server_members(w: &mut World, id: RoomId) -> Vec<u32> {
        with(w, 0, |r, _| {
            let members = r.server.rooms.get(&id).map(|room| room.members.keys());
            members.into_iter().flatten().map(|m| m.0).collect()
        })
    }
    /// What a client believes: room, own id and all members.
    fn view(w: &mut World, client: usize) -> Vec<(RoomId, MemberId, Vec<MemberId>)> {
        with(w, client, |r, _| {
            (r.client.rooms.iter())
                .map(|(&id, j)| {
                    let mut all: Vec<_> = j.others.iter().copied().chain([j.me]).collect();
                    all.sort();
                    (id, j.me, all)
                })
                .collect()
        })
    }
    /// Every entry and exit was reported once, and the reports add up to the state.
    fn check_moves(w: &mut World, node: usize) {
        with(w, node, |r, _| {
            let mut inside = BTreeSet::new();
            for m in &r.moves {
                let key = (m.room, m.peer, m.member);
                if m.inside {
                    assert!(inside.insert(key), "entered twice: {m:?}");
                } else {
                    assert!(inside.remove(&key), "left twice: {m:?}");
                }
            }
            let now: BTreeSet<_> = match r.role {
                Role::Server => (r.server.rooms.iter())
                    .flat_map(|(&id, room)| room.members.iter().map(move |(&m, &p)| (id, p, m)))
                    .collect(),
                Role::Client => (r.client.rooms.iter())
                    .map(|(&id, j)| (id, r.client.server.unwrap().0, j.me))
                    .collect(),
            };
            assert_eq!(inside, now);
        });
    }
    fn alive(w: &World) -> bool {
        w.nodes.iter().all(|n| n.hub.sessions() >= 1)
    }

    // ---- joining and talking ----

    #[test]
    fn members_join_talk_and_leave_over_a_bad_link() {
        for seed in crate::sim::seeds(14) {
            let mut w = world(seed, 2, Link::bad(20));
            let (room, a) = enter(&mut w, 1, "lobby");
            events(&mut w, 1);
            let (same, b) = enter(&mut w, 2, "lobby");
            assert_eq!(room, same);
            assert_ne!(a, b);
            let joined = |e: &Event, id| matches!(e, Event::MemberJoined { member, peer: None, .. } if *member == id);
            assert!(events(&mut w, 1).iter().any(|e| joined(e, b)));
            assert!(events(&mut w, 2).iter().any(|e| joined(e, a)));
            let server = events(&mut w, 0);
            let with_peer = |e: &&Event| matches!(e, Event::MemberJoined { peer: Some(_), .. });
            assert_eq!(server.iter().filter(with_peer).count(), 2);

            with(&mut w, 1, |r, out| r.send(room, b"hi", out)).unwrap();
            settle(&mut w);
            assert_eq!(
                messages(&events(&mut w, 0)),
                [(room.0, a.0, b"hi".to_vec())]
            );
            with(&mut w, 0, |r, out| r.send_to_others(room, a, b"hi", out)).unwrap();
            with(&mut w, 0, |r, out| r.send(room, b"all", out)).unwrap();
            with(&mut w, 0, |r, out| r.send_to(room, a, b"you", out)).unwrap();
            with(&mut w, 0, |r, out| r.pass_on(room, a, b, b"psst", out)).unwrap();
            for (from, to) in [(a, a), (MemberId::SERVER, b), (a, MemberId(99))] {
                let sent = with(&mut w, 0, |r, out| r.pass_on(room, from, to, b"x", out));
                assert_eq!(sent, Err(RoomError::NoSuchMember));
            }
            settle(&mut w);
            let to_a = messages(&events(&mut w, 1));
            assert_eq!(
                to_a,
                [(room.0, 0, b"all".to_vec()), (room.0, 0, b"you".to_vec())]
            );
            let to_b = messages(&events(&mut w, 2));
            assert_eq!(
                to_b,
                [
                    (room.0, a.0, b"hi".to_vec()),
                    (room.0, 0, b"all".to_vec()),
                    (room.0, a.0, b"psst".to_vec())
                ]
            );

            with(&mut w, 1, |r, out| r.leave(room, None, out)).unwrap();
            settle(&mut w);
            let left = |e: &Event| matches!(e, Event::MemberLeft { member, .. } if *member == a);
            assert!(events(&mut w, 2).iter().any(left));
            assert!(events(&mut w, 0).iter().any(left));
            assert_eq!(server_members(&mut w, room), [b.0]);
            with(&mut w, 2, |r, out| r.leave(room, None, out)).unwrap();
            settle(&mut w);
            with(&mut w, 0, |r, _| {
                assert!(r.server.rooms.is_empty() && r.server.names.is_empty())
            });
            (0..3).for_each(|i| check_moves(&mut w, i));
        }
    }

    #[test]
    fn messages_of_a_sender_arrive_once_and_in_order_under_loss() {
        for seed in crate::sim::seeds(7) {
            let mut w = world(seed, 2, Link::bad(20));
            let (room, a) = enter(&mut w, 1, "r");
            let (_, b) = enter(&mut w, 2, "r");
            (0..3).for_each(|i| {
                events(&mut w, i);
            });
            for n in 0..100u8 {
                with(&mut w, 1, |r, out| r.send(room, &[1, n], out)).unwrap();
                with(&mut w, 2, |r, out| r.send(room, &[2, n], out)).unwrap();
                with(&mut w, 0, |r, out| r.send(room, &[0, n], out)).unwrap();
                w.run(Duration::from_millis(5), |_| false);
            }
            settle(&mut w);
            let expected: Vec<u8> = (0..100).collect();
            let order = |all: &[(u16, u32, Vec<u8>)], from: MemberId| -> Vec<u8> {
                all.iter()
                    .filter(|m| m.1 == from.0)
                    .map(|m| m.2[1])
                    .collect()
            };
            let server = messages(&events(&mut w, 0));
            assert_eq!(order(&server, a), expected);
            assert_eq!(order(&server, b), expected);
            for i in [1, 2] {
                assert_eq!(
                    order(&messages(&events(&mut w, i)), MemberId::SERVER),
                    expected
                );
            }
        }
    }

    #[test]
    fn two_clients_that_join_at_once_get_one_room() {
        for seed in crate::sim::seeds(14) {
            let mut w = world(seed, 2, Link::bad(20));
            let mut one = ask(&mut w, 1, "r");
            let mut two = ask(&mut w, 2, "r");
            for request in next_requests(&mut w, 2) {
                accept(&mut w, &request).unwrap();
            }
            settle(&mut w);
            let one = one.try_recv().unwrap().unwrap();
            let two = two.try_recv().unwrap().unwrap();
            assert_eq!(one.room, two.room);
            assert_ne!(one.member, two.member);
            let (a, b) = (view(&mut w, 1), view(&mut w, 2));
            assert_eq!(a[0].2, b[0].2);
            assert_eq!(a[0].2.len(), 2);
        }
    }

    #[test]
    fn a_refusal_carries_its_reason_and_answering_twice_does_nothing() {
        let mut w = world(1, 2, Link::good());
        let mut answer = ask(&mut w, 1, "r");
        let request = next_requests(&mut w, 1).remove(0);
        assert_eq!((request.room(), request.ticket()), ("r", &b"ticket"[..]));
        let (peer, serial) = (request.0.peer, request.0.serial);
        with(&mut w, 0, |r, out| r.refuse(peer, serial, 7, out)).unwrap();
        assert_eq!(accept(&mut w, &request), Err(RoomError::Gone));
        settle(&mut w);
        assert!(matches!(answer.try_recv(), Ok(Err(JoinError::Refused(7)))));

        // Dropped without an answer.
        let mut answer = ask(&mut w, 1, "r");
        let request = next_requests(&mut w, 1).remove(0);
        let (peer, serial) = (request.0.peer, request.0.serial);
        with(&mut w, 0, |r, out| r.drop_request(peer, serial, out));
        settle(&mut w);
        assert!(matches!(answer.try_recv(), Ok(Err(JoinError::Dropped))));

        // The peer left before the answer.
        let _answer = ask(&mut w, 2, "r");
        let request = next_requests(&mut w, 1).remove(0);
        w.nodes[0].hub.disconnect(request.peer(), 0);
        settle(&mut w);
        assert_eq!(accept(&mut w, &request), Err(RoomError::Gone));
        with(&mut w, 0, |r, _| assert!(r.server.rooms.is_empty()));
    }

    // ---- cancelling and races ----

    #[test]
    fn a_cancelled_join_leaves_nothing_behind() {
        for seed in crate::sim::seeds(14) {
            let mut w = world(seed, 2, Link::bad(20));
            let (room, b) = enter(&mut w, 2, "r");
            drop(ask(&mut w, 1, "r"));
            let request = next_requests(&mut w, 1).remove(0);
            accept(&mut w, &request).unwrap();
            settle(&mut w);
            assert_eq!(server_members(&mut w, room), [b.0]);
            assert!(view(&mut w, 1).is_empty());
            with(&mut w, 1, |r, _| {
                assert!(r.moves.is_empty() && r.client.pending.is_empty())
            });
            (0..3).for_each(|i| check_moves(&mut w, i));
        }
    }

    #[test]
    fn joining_again_right_after_a_cancelled_join_works_in_any_order_of_answers() {
        for seed in crate::sim::seeds(19) {
            for order in [[0, 1], [1, 0]] {
                let mut w = world(seed, 1, Link::bad(20));
                drop(ask(&mut w, 1, "r"));
                let mut second = ask(&mut w, 1, "r");
                let requests = next_requests(&mut w, 2);
                let first = accept(&mut w, &requests[order[0]]);
                assert!(first.is_ok());
                // The older one is dropped once the newer is accepted.
                let then = accept(&mut w, &requests[order[1]]);
                assert_eq!(then.is_ok(), order[0] == 0, "{then:?}");
                settle(&mut w);
                let grant = second.try_recv().unwrap().unwrap();
                assert_eq!(server_members(&mut w, grant.room), [grant.member.0]);
                assert_eq!(
                    view(&mut w, 1),
                    [(grant.room, grant.member, vec![grant.member])]
                );
                (0..2).for_each(|i| check_moves(&mut w, i));
            }
        }
    }

    #[test]
    fn a_join_that_was_answered_but_never_seen_is_given_up() {
        let (handle, mut commands) = Handle::new();
        let runtime = runtime::Builder::new_current_thread().build().unwrap();
        let (waiter, answer) = oneshot::channel();
        let abandoned = Arc::new(AtomicBool::new(false));
        let grant = Grant {
            room: RoomId(1),
            member: MemberId(1),
            abandoned: abandoned.clone(),
            era: 0,
        };
        assert!(waiter.send(Ok(grant)).is_ok());
        drop(Waiting {
            answer: Some(answer),
            handle,
            runtime: runtime.handle().clone(),
        });
        assert!(abandoned.load(Ordering::Relaxed));
        // The leave is on its way to the node.
        assert!(runtime.block_on(commands.recv()).is_some());
    }

    #[test]
    fn an_abandoned_membership_does_not_block_joining_again() {
        let mut w = world(2, 1, Link::good());
        let mut answer = ask(&mut w, 1, "r");
        let request = next_requests(&mut w, 1).remove(0);
        accept(&mut w, &request).unwrap();
        settle(&mut w);
        let grant = answer.try_recv().unwrap().unwrap();
        grant.abandoned.store(true, Ordering::Relaxed);
        let (room, member) = enter(&mut w, 1, "r");
        assert_eq!(server_members(&mut w, room), [member.0]);
        (0..2).for_each(|i| check_moves(&mut w, i));
    }

    #[test]
    fn a_kick_tells_the_member_and_crossing_messages_are_dropped() {
        for seed in crate::sim::seeds(14) {
            let mut w = world(seed, 2, Link::bad(20));
            let (room, a) = enter(&mut w, 1, "r");
            let (_, b) = enter(&mut w, 2, "r");
            (0..3).for_each(|i| {
                events(&mut w, i);
            });
            with(&mut w, 1, |r, out| r.send(room, b"too late", out)).unwrap();
            with(&mut w, 0, |r, out| r.kick(room, a, 9, out)).unwrap();
            let again = with(&mut w, 0, |r, out| r.kick(room, a, 9, out));
            assert_eq!(again, Err(RoomError::NoSuchMember));
            settle(&mut w);
            assert!(alive(&w));
            assert!(messages(&events(&mut w, 0)).is_empty());
            let removed = |e: &Event| matches!(e, Event::Removed { code: 9, .. });
            assert!(events(&mut w, 1).iter().any(removed));
            assert!(view(&mut w, 1).is_empty());
            assert_eq!(server_members(&mut w, room), [b.0]);
            (0..3).for_each(|i| check_moves(&mut w, i));
        }
    }

    #[test]
    fn a_leave_that_crosses_a_kick_and_a_rejoin_at_once_are_harmless() {
        for seed in crate::sim::seeds(19) {
            let mut w = world(seed, 2, Link::bad(20));
            let (room, a) = enter(&mut w, 1, "r");
            enter(&mut w, 2, "r");
            (0..3).for_each(|i| {
                events(&mut w, i);
            });
            with(&mut w, 0, |r, out| r.send(room, b"old", out)).unwrap();
            with(&mut w, 0, |r, out| r.kick(room, a, 1, out)).unwrap();
            with(&mut w, 1, |r, out| r.leave(room, None, out)).unwrap();
            let (again, new) = enter(&mut w, 1, "r");
            assert_eq!(again, room);
            assert_ne!(new, a, "a member id was used again");
            assert!(alive(&w));
            // Nothing of the old membership shows up.
            let got = events(&mut w, 1);
            assert!(messages(&got).is_empty());
            assert!(!got.iter().any(|e| matches!(e, Event::Removed { .. })));
            (0..3).for_each(|i| check_moves(&mut w, i));
        }
    }

    #[test]
    fn a_session_that_ends_takes_its_memberships_along() {
        let mut w = world(4, 2, Link::good());
        let (room, a) = enter(&mut w, 1, "r");
        let (_, b) = enter(&mut w, 2, "r");
        let mut waiting = ask(&mut w, 1, "other");
        let request = next_requests(&mut w, 1).remove(0);
        (0..3).for_each(|i| {
            events(&mut w, i);
        });
        w.nodes[0].hub.disconnect(request.peer(), 0);
        settle(&mut w);
        let left = |e: &Event| matches!(e, Event::MemberLeft { member, .. } if *member == a);
        assert_eq!(events(&mut w, 0).iter().filter(|e| left(e)).count(), 1);
        assert!(events(&mut w, 2).iter().any(left));
        assert!(matches!(
            waiting.try_recv(),
            Ok(Err(JoinError::Disconnected))
        ));
        assert_eq!(server_members(&mut w, room), [b.0]);
        with(&mut w, 1, |r, _| {
            assert_eq!(r.moves.len(), 2);
            assert!(!r.moves[1].inside);
            assert!(r.client.rooms.is_empty());
        });
        let after = with(&mut w, 1, |r, out| r.join("r".into(), b"", out));
        assert_eq!(after.err(), Some(JoinError::Disconnected));
        check_moves(&mut w, 0);
    }

    #[test]
    fn server_and_clients_agree_after_random_comings_and_goings() {
        const CLIENTS: usize = 3;
        const NAMES: [&str; 2] = ["a", "b"];
        let mut entered = 0;
        for seed in crate::sim::seeds(59) {
            let mut w = world(seed, CLIENTS, Link::bad(20));
            let mut dice = seed.wrapping_mul(0x2545_f491_4f6c_dd1d) | 1;
            let mut roll = move |below: usize| {
                dice ^= dice << 13;
                dice ^= dice >> 7;
                dice ^= dice << 17;
                (dice >> 8) as usize % below
            };
            let mut waiting: Vec<Answer> = vec![];
            let mut open: Vec<JoinRequest> = vec![];
            for _ in 0..150 {
                let client = 1 + roll(CLIENTS);
                let mine = view(&mut w, client);
                match roll(10) {
                    0..=2 => {
                        let name = NAMES[roll(2)];
                        let answer = with(&mut w, client, |r, out| r.join(name.into(), b"", out));
                        if let Ok(answer) = answer {
                            // Some are cancelled at once.
                            if roll(4) > 0 {
                                waiting.push(answer);
                            }
                        }
                    }
                    3 if !mine.is_empty() => {
                        let room = mine[roll(mine.len())].0;
                        with(&mut w, client, |r, out| r.leave(room, None, out)).unwrap();
                    }
                    4 => {
                        let victim = with(&mut w, 0, |r, _| {
                            let all: Vec<_> = (r.server.rooms.iter())
                                .flat_map(|(&id, room)| room.members.keys().map(move |&m| (id, m)))
                                .collect();
                            all
                        });
                        if !victim.is_empty() {
                            let (id, member) = victim[roll(victim.len())];
                            with(&mut w, 0, |r, out| r.kick(id, member, 0, out)).unwrap();
                        }
                    }
                    5 if !mine.is_empty() => {
                        let room = mine[roll(mine.len())].0;
                        with(&mut w, client, |r, out| r.send(room, b"x", out)).unwrap();
                    }
                    6..=7 if !open.is_empty() => {
                        let request = open.swap_remove(roll(open.len()));
                        // It may have been dropped for a newer one.
                        let _ = accept(&mut w, &request);
                    }
                    _ => {}
                }
                let pause = Duration::from_millis(roll(60) as u64);
                w.run(pause, |_| false);
                open.extend(requests(&mut w));
            }
            settle(&mut w);
            open.extend(requests(&mut w));
            for request in open {
                let _ = accept(&mut w, &request);
            }
            settle(&mut w);
            assert!(alive(&w), "seed {seed}");
            let mut seen = 0;
            for client in 1..=CLIENTS {
                let mine = view(&mut w, client);
                seen += mine.len();
                for (id, me, all) in mine {
                    let server: Vec<_> = all.iter().map(|m| m.0).collect();
                    assert_eq!(server_members(&mut w, id), server, "seed {seed}");
                    assert!(all.contains(&me));
                }
                with(&mut w, client, |r, _| assert!(r.client.pending.is_empty()));
                check_moves(&mut w, client);
            }
            let total = with(&mut w, 0, |r, _| {
                r.server
                    .rooms
                    .values()
                    .map(|r| r.members.len())
                    .sum::<usize>()
            });
            assert_eq!(
                total, seen,
                "seed {seed}: the server has members nobody knows of"
            );
            check_moves(&mut w, 0);
            entered += with(&mut w, 0, |r, _| {
                r.moves.iter().filter(|m| m.inside).count()
            });
        }
        assert!(
            entered > 300,
            "only {entered} entries, the test does too little"
        );
    }

    // ---- limits ----

    #[test]
    fn names_tickets_and_messages_have_limits() {
        let server = Limits {
            message: 100,
            ..Limits::default()
        };
        let mut w = world_with(1, Link::good(), server, &[Limits::default(); 2]);
        let join = |w: &mut World, name: &str, ticket: usize| {
            with(w, 1, |r, out| r.join(name.into(), &vec![0; ticket], out)).err()
        };
        assert_eq!(join(&mut w, "", 0), Some(JoinError::BadName));
        assert_eq!(join(&mut w, &"n".repeat(65), 0), Some(JoinError::BadName));
        assert_eq!(join(&mut w, "r", 1025), Some(JoinError::TicketTooLarge));
        assert_eq!(join(&mut w, &"n".repeat(64), 1024), None);
        let request = next_requests(&mut w, 1).remove(0);
        accept(&mut w, &request).unwrap();
        let (room, a) = enter(&mut w, 1, "r");
        enter(&mut w, 2, "r");
        (0..3).for_each(|i| {
            events(&mut w, i);
        });
        // The server's own limit counts for everyone, in both directions.
        for length in [101, 64_001] {
            let body = vec![0; length];
            let results = [
                with(&mut w, 0, |r, out| r.send(room, &body, out)),
                with(&mut w, 0, |r, out| r.send_to(room, a, &body, out)),
                with(&mut w, 0, |r, out| r.send_to_others(room, a, &body, out)),
                with(&mut w, 1, |r, out| r.send(room, &body, out)),
            ];
            assert_eq!(results, [Err(RoomError::TooLarge); 4]);
        }
        with(&mut w, 0, |r, out| {
            r.send_to_others(room, a, &[0; 100], out)
        })
        .unwrap();
        with(&mut w, 1, |r, out| r.send(room, &[0; 100], out)).unwrap();
        settle(&mut w);
        assert!(alive(&w));
        assert!(messages(&events(&mut w, 1)).is_empty());
        assert_eq!(messages(&events(&mut w, 2)).len(), 1);
        assert_eq!(messages(&events(&mut w, 0)).len(), 1);
    }

    #[test]
    fn a_client_that_takes_less_than_the_server_uses_is_kept_out_of_rooms() {
        let server = Limits {
            message: 100,
            state_keys: 10,
            state_bytes: 1000,
            ..Limits::default()
        };
        let mut less = [server; 4];
        less[0].message = 99;
        less[1].state_keys = 9;
        less[2].state_bytes = 999;
        let mut w = world_with(1, Link::good(), server, &less);
        for client in 1..=3 {
            let mut answer = ask(&mut w, client, "r");
            settle(&mut w);
            let answer = answer.try_recv().unwrap();
            assert_eq!(answer.err(), Some(JoinError::LimitsTooSmall), "{client}");
        }
        assert!(requests(&mut w).is_empty(), "the application was asked");
        // Just as much is enough.
        enter(&mut w, 4, "r");
        assert!(alive(&w));
    }

    #[test]
    fn a_client_is_in_at_most_so_many_rooms() {
        let mut w = world(1, 1, Link::good());
        for i in 0..8 {
            enter(&mut w, 1, &i.to_string());
        }
        let ninth = with(&mut w, 1, |r, out| r.join("9".into(), b"", out));
        assert_eq!(ninth.err(), Some(JoinError::Full));
        let twice = with(&mut w, 1, |r, out| r.join("1".into(), b"", out));
        assert_eq!(twice.err(), Some(JoinError::AlreadyJoined));
    }

    #[test]
    fn the_server_holds_its_own_limits_on_rooms_and_members() {
        let server = Limits {
            rooms: 2,
            members: 2,
            ..Limits::default()
        };
        let mut w = world_with(1, Link::good(), server, &[Limits::default(); 3]);
        enter(&mut w, 1, "a");
        enter(&mut w, 1, "b");
        enter(&mut w, 2, "a");
        for (client, name) in [(1, "c"), (3, "a")] {
            let mut answer = ask(&mut w, client, name);
            let request = next_requests(&mut w, 1).remove(0);
            assert_eq!(accept(&mut w, &request), Err(RoomError::Full));
            settle(&mut w);
            assert!(matches!(answer.try_recv(), Ok(Err(JoinError::Full))));
        }
        // Unanswered requests are bounded too, and the rest never reach the application.
        let answers: Vec<_> = (0..5).map(|i| ask(&mut w, 3, &i.to_string())).collect();
        settle(&mut w);
        assert_eq!(requests(&mut w).len(), 2);
        let full = |mut a: Answer| matches!(a.try_recv(), Ok(Err(JoinError::Full)));
        assert_eq!(answers.into_iter().map(full).filter(|&f| f).count(), 3);
        with(&mut w, 0, |r, _| {
            assert!(r.server.peers.values().all(|p| p.pending.len() <= 2))
        });
    }

    #[test]
    fn room_ids_are_not_used_again_soon() {
        let mut rooms = Rooms::new(Role::Server, &Limits::default());
        let first = rooms.open("a").unwrap();
        rooms.server.rooms.clear();
        rooms.server.names.clear();
        assert_ne!(rooms.open("a"), Some(first));
        // At the end of the ids it goes round, past the ones in use.
        rooms.server.last_room = u16::MAX;
        assert_eq!(rooms.open("b"), Some(RoomId(0)));
    }

    // ---- hostile input ----

    fn part(role: Role) -> Rooms {
        let mut rooms = Rooms::new(role, &Limits::default());
        let agreed = Agreed {
            version: 1,
            features: 0,
            message: 64_000,
            calls: 1,
            state_keys: u32::MAX,
            state_bytes: u32::MAX,
        };
        rooms.came(Instant::now(), PeerId(1), &agreed, &mut Out::default());
        rooms
    }
    fn hear(rooms: &mut Rooms, message: &[u8]) -> Result<(), Violation> {
        let now = Instant::now();
        rooms.receive(
            now,
            PeerId(1),
            message[0],
            &message[1..],
            &mut Out::default(),
        )
    }
    /// A client with one join in flight and one room, number 5, where it is member 2.
    fn joined() -> (Rooms, Answer) {
        let mut rooms = part(Role::Client);
        let _first = rooms.join("a".into(), b"", &mut Out::default()).unwrap();
        hear(
            &mut rooms,
            &[ACCEPTED, 0, 0, 0, 1, 0, 5, 0, 0, 0, 2, 0, 1, 0, 0, 0, 1],
        )
        .unwrap();
        let second = rooms.join("b".into(), b"", &mut Out::default()).unwrap();
        (rooms, second)
    }
    const TO_SERVER: [&[u8]; 3] = [
        &[JOIN, 0, 0, 0, 1, 1, b'a', 0, 1, 7],
        &[LEAVE, 0, 9, 0, 0, 0, 1],
        &[SAY, 0, 9],
    ];
    const TO_CLIENT: [&[u8]; 6] = [
        &[ACCEPTED, 0, 0, 0, 2, 0, 6, 0, 0, 0, 2, 0, 1, 0, 0, 0, 1],
        &[REFUSED, 0, 0, 0, 2, 0, 3],
        &[REMOVED, 0, 5, 0, 0, 0, 2, 4],
        &[JOINED, 0, 5, 0, 0, 0, 3],
        &[LEFT, 0, 5, 0, 0, 0, 1],
        &[SAID, 0, 5, 0, 0, 0, 1],
    ];

    #[test]
    fn every_message_is_refused_if_cut_short_or_sent_the_wrong_way() {
        for message in TO_SERVER {
            assert_eq!(
                hear(&mut part(Role::Server), message),
                Ok(()),
                "{message:?}"
            );
            assert_eq!(
                hear(&mut joined().0, message),
                Err(Violation),
                "{message:?}"
            );
            for n in 1..message.len() {
                let cut = hear(&mut part(Role::Server), &message[..n]);
                assert_eq!(cut, Err(Violation), "{message:?} at {n}");
            }
        }
        for message in TO_CLIENT {
            assert_eq!(hear(&mut joined().0, message), Ok(()), "{message:?}");
            assert_eq!(
                hear(&mut part(Role::Server), message),
                Err(Violation),
                "{message:?}"
            );
            for n in 1..message.len() {
                let cut = hear(&mut joined().0, &message[..n]);
                assert_eq!(cut, Err(Violation), "{message:?} at {n}");
            }
        }
        // Nothing may follow where the length is known.
        for message in &TO_SERVER[..2] {
            let long = [message, &[0u8][..]].concat();
            assert_eq!(hear(&mut part(Role::Server), &long), Err(Violation));
        }
        for message in &TO_CLIENT[..5] {
            let long = [message, &[0u8][..]].concat();
            assert_eq!(hear(&mut joined().0, &long), Err(Violation));
        }
        for unknown in [0x13, 0x1a, 0x1f] {
            assert_eq!(hear(&mut part(Role::Server), &[unknown]), Err(Violation));
            assert_eq!(hear(&mut joined().0, &[unknown]), Err(Violation));
        }
    }

    #[test]
    fn bad_names_ids_and_sizes_are_violations() {
        let bad: [Vec<u8>; 4] = [
            vec![JOIN, 0, 0, 0, 1, 0, 0, 0],
            [&[JOIN, 0, 0, 0, 1, 65][..], &[b'a'; 65], &[0, 0]].concat(),
            [&[JOIN, 0, 0, 0, 1, 1, b'a', 4, 1][..], &[0; 1025]].concat(),
            vec![JOIN, 0, 0, 0, 1, 1, 0xff, 0, 0],
        ];
        for message in bad {
            assert_eq!(hear(&mut part(Role::Server), &message), Err(Violation));
        }
        let mut server = part(Role::Server);
        hear(&mut server, TO_SERVER[0]).unwrap();
        assert_eq!(
            hear(&mut server, TO_SERVER[0]),
            Err(Violation),
            "the same request twice"
        );
        let huge = [&[SAY, 0, 1][..], &[0; 64_001]].concat();
        assert_eq!(hear(&mut server, &huge), Err(Violation));
        let bad: [&[u8]; 9] = [
            // Unknown request, then a room that we are in already.
            &[ACCEPTED, 0, 0, 0, 9, 0, 6, 0, 0, 0, 2, 0, 0],
            &[ACCEPTED, 0, 0, 0, 2, 0, 5, 0, 0, 0, 3, 0, 0],
            // The server as a member, ourselves among the others.
            &[ACCEPTED, 0, 0, 0, 2, 0, 6, 0, 0, 0, 0, 0, 0],
            &[ACCEPTED, 0, 0, 0, 2, 0, 6, 0, 0, 0, 2, 0, 1, 0, 0, 0, 2],
            &[ACCEPTED, 0, 0, 0, 2, 0, 6, 0, 0, 0, 2, 0xff, 0xff],
            &[REFUSED, 0, 0, 0, 2, 4, 0],
            &[REFUSED, 0, 0, 0, 9, 0, 0],
            &[JOINED, 0, 5, 0, 0, 0, 1],
            &[LEFT, 0, 5, 0, 0, 0, 9],
        ];
        for message in bad {
            assert_eq!(
                hear(&mut joined().0, message),
                Err(Violation),
                "{message:?}"
            );
        }
    }

    #[test]
    fn nobody_can_speak_or_leave_for_another() {
        let mut w = world(1, 3, Link::good());
        let (room, a) = enter(&mut w, 1, "r");
        let (_, b) = enter(&mut w, 2, "r");
        events(&mut w, 0);
        // Not a member: dropped, since it looks like a message that crossed a kick.
        let say = [&head(SAY, room)[..], b"psst"].concat();
        w.nodes[3].hub.inject(Channel::Messages, &say);
        settle(&mut w);
        assert!(messages(&events(&mut w, 0)).is_empty());
        assert!(alive(&w));
        // A leave with an id of its own past is stale.
        with(&mut w, 1, |r, out| r.leave(room, None, out)).unwrap();
        w.nodes[1]
            .hub
            .inject(Channel::Messages, &about(LEAVE, room, a));
        settle(&mut w);
        assert!(alive(&w));
        // With the id of somebody else it is forged.
        w.nodes[3]
            .hub
            .inject(Channel::Messages, &about(LEAVE, room, b));
        settle(&mut w);
        assert_eq!(w.nodes[3].hub.sessions(), 0);
        assert_eq!(server_members(&mut w, room), [b.0]);
        // As is one that was never given out.
        w.nodes[1]
            .hub
            .inject(Channel::Messages, &about(LEAVE, room, MemberId(99)));
        settle(&mut w);
        assert_eq!(w.nodes[1].hub.sessions(), 0);
    }

    // ---- over sockets ----

    async fn soon<T>(f: impl Future<Output = T>) -> T {
        let result = tokio::time::timeout(Duration::from_secs(20), f).await;
        result.expect("stuck")
    }
    async fn next_join(server: &mut Node) -> JoinRequest {
        loop {
            if let Event::JoinRequest(ask) = soon(server.next()).await.unwrap() {
                return ask;
            }
        }
    }

    #[tokio::test]
    async fn two_nodes_share_a_room() {
        let (s, c) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let (key, limits) = (s.public(), Limits::default());
        let local = "127.0.0.1:0".parse().unwrap();
        let mut server = Node::listen(local, s, [c.public()], limits).await.unwrap();
        let addr = server.local_addr();
        let mut client = soon(Node::connect(addr, key, c, limits)).await.unwrap();

        let (room, served) = soon(async {
            tokio::join!(client.join("lobby", b"t"), async {
                let ask = next_join(&mut server).await;
                let served = ask.accept().await.unwrap();
                assert_eq!(ask.accept().await, Err(RoomError::Gone));
                served
            })
        })
        .await;
        let room = room.unwrap();
        assert_eq!(room, served);
        room.send(b"hello").await.unwrap();
        let (from, body) = loop {
            if let Event::Message { room, from, body } = soon(server.next()).await.unwrap() {
                // The handle of an event works.
                room.send_to(from, b"back").await.unwrap();
                break (from, body);
            }
        };
        assert_eq!((from, &body[..]), (room.me().await.unwrap(), &b"hello"[..]));
        loop {
            if let Event::Message { from, body, .. } = soon(client.next()).await.unwrap() {
                assert_eq!((from, &body[..]), (MemberId::SERVER, &b"back"[..]));
                break;
            }
        }

        // Dropped without an answer, then refused.
        let (dropped, ()) = soon(async {
            tokio::join!(client.join("x", b""), async {
                drop(next_join(&mut server).await);
            })
        })
        .await;
        assert_eq!(dropped.err(), Some(JoinError::Dropped));
        let (refused, ()) = soon(async {
            tokio::join!(client.join("x", b""), async {
                next_join(&mut server).await.refuse(3).await.unwrap();
            })
        })
        .await;
        assert_eq!(refused.err(), Some(JoinError::Refused(3)));

        // Cancelled before the answer.
        let cancel = tokio::time::timeout(Duration::from_millis(50), client.join("y", b""));
        assert!(cancel.await.is_err());
        let late = next_join(&mut server).await.accept().await.unwrap();
        soon(async {
            while late.send(b"").await != Err(RoomError::Gone) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;

        room.leave().await.unwrap();
        loop {
            if let Event::MemberLeft { room: left, .. } = soon(server.next()).await.unwrap()
                && left == served
            {
                break;
            }
        }
        assert_eq!(served.send(b"").await, Err(RoomError::Gone));
        assert_eq!(client.join("", b"").await.err(), Some(JoinError::BadName));
        assert_eq!(
            server.join("r", b"").await.err(),
            Some(JoinError::WrongRole)
        );
        soon(client.close()).await;
        soon(server.close()).await;
    }

    #[test]
    fn a_newcomer_on_a_bad_link_hears_of_the_streams() {
        for seed in crate::sim::seeds(59) {
            let mut w = world(seed, 2, Link::good());
            let (room, _) = enter(&mut w, 1, "a");
            let now = w.now;
            w.nodes[1]
                .hub
                .with(now, |p, now, out| p.streams.test_open(now, room, out));
            settle(&mut w);
            w.link = Link::bad(30);
            let _answer = ask(&mut w, 2, "a");
            let request = next_requests(&mut w, 1).remove(0);
            accept(&mut w, &request).unwrap();
            w.run(LONG, |_| false);
            assert!(alive(&w));
            let told = events(&mut w, 2)
                .iter()
                .any(|e| matches!(e, Event::StreamOpened { .. }));
            assert_eq!(view(&mut w, 2).len(), 1, "seed {seed}: not let in");
            assert!(told, "seed {seed}: in the room, never told of the stream");
        }
    }

    #[tokio::test]
    async fn an_old_room_handle_of_a_client_does_not_reach_a_new_room() {
        let (s, c) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let (to, keys, limits) = (s.public(), [c.public()], Limits::default());
        let local = "127.0.0.1:0".parse().unwrap();
        let mut server = soon(Node::listen(local, s, keys, limits)).await.unwrap();
        let at = server.local_addr();
        let client = soon(Node::connect(at, to, c, limits)).await.unwrap();
        let (old, _) = tokio::join!(soon(client.join("a", b"")), async {
            next_join(&mut server).await.accept().await.unwrap()
        });
        let old = old.unwrap();
        old.leave().await.unwrap();
        soon(async { while !matches!(server.next().await.unwrap(), Event::MemberLeft { .. }) {} })
            .await;
        // As after 65535 more rooms.
        let last = old.id().0.wrapping_sub(1);
        let turned = server.handle();
        let turned = turned.with(move |p, _, _| p.rooms.server.last_room = last);
        turned.await.unwrap();
        let (new, _) = tokio::join!(soon(client.join("secret", b"")), async {
            next_join(&mut server).await.accept().await.unwrap()
        });
        let new = new.unwrap();
        assert_eq!(old.id(), new.id(), "the id was not used again");
        assert_ne!(old, new, "one room is not the other");

        let member = MemberId(1);
        assert_eq!(old.send(b"meant for a").await, Err(RoomError::Gone));
        assert_eq!(old.send_to(member, b"x").await, Err(RoomError::Gone));
        assert_eq!(old.send_to_others(member, b"x").await, Err(RoomError::Gone));
        assert_eq!(old.kick(member, 1).await, Err(RoomError::Gone));
        assert_eq!(old.me().await, Err(RoomError::Gone));
        assert_eq!(old.set(1, b"mine").await, Err(StateError::Gone));
        assert_eq!(old.remove(1).await, Err(StateError::Gone));
        assert_eq!(old.get(1).await, Err(StateError::Gone));
        let nobody = Route::Only(vec![]);
        let routed = old.route(member, nobody.clone()).await;
        assert_eq!(routed, Err(StreamError::Closed));
        let routed = old.route_stream(member, StreamId(1), nobody).await;
        assert_eq!(routed, Err(StreamError::Closed));
        let opened = old.open_stream(StreamKind::Voice).await;
        assert_eq!(opened.err(), Some(StreamError::Closed));
        assert_eq!(old.leave().await, Err(RoomError::Gone));
        // The new room is untouched and works.
        assert!(new.me().await.is_ok());
        new.send(b"meant for secret").await.unwrap();
    }

    // ---- rooms that stay ----

    fn parts<T>(w: &mut World, f: impl FnOnce(&mut Parts, &mut Out) -> T) -> T {
        let now = w.now;
        w.nodes[0].hub.with(now, |p, _, out| f(p, out))
    }

    /// One member comes and goes while the values change, also while nobody is there.
    #[test]
    fn a_kept_room_and_its_state_stay_without_members() {
        type Values = BTreeMap<u32, Vec<u8>>;
        const KEYS: u32 = 40;
        for seed in crate::sim::seeds(14) {
            let mut w = world(seed, 1, Link::bad(20));
            let (id, era) = parts(&mut w, |p, _| p.open_room("a")).unwrap();
            // What is for all, and what each member was given alone.
            let (mut all, mut alone) = (Values::new(), vec![]);
            let mut change = |w: &mut World, round: u32| {
                for n in 0..12 {
                    let key = (round * 7 + n * 5 + seed as u32) % KEYS;
                    if n % 3 == 2 {
                        parts(w, |p, _| p.state.remove(id, key)).unwrap();
                        all.remove(&key);
                    } else {
                        let value = vec![round as u8; 1 + 90 * n as usize];
                        parts(w, |p, _| p.state.set(id, key, &value)).unwrap();
                        all.insert(key, value);
                    }
                }
                all.clone()
            };
            let mut last = MemberId(0);
            for round in 0..6 {
                // Nobody is there.
                change(&mut w, 10 * round);
                w.run(Duration::from_millis(200), |_| false);
                assert_eq!(parts(&mut w, |p, _| p.rooms.members(id)), Ok(vec![]));
                w.nodes[1].events.clear();
                let (same, me) = enter(&mut w, 1, "a");
                assert_eq!((same, parts(&mut w, |p, _| p.rooms.era(id))), (id, era));
                assert!(me > last, "{me:?} was used before");
                last = me;
                // What was only for those before does not turn up for this one.
                let own = (KEYS + round, vec![round as u8; 9]);
                parts(&mut w, |p, _| p.state.set_for(id, own.0, &own.1, &[me])).unwrap();
                alone.push(own.clone());
                let mut right = change(&mut w, 10 * round + 5);
                right.insert(own.0, own.1);
                let mut seen = Values::new();
                w.run(LONG, |w| {
                    for event in std::mem::take(&mut w.nodes[1].events) {
                        if let Event::State { key, value, .. } = event {
                            assert!(key <= KEYS + round, "seed {seed}: {key}");
                            assert!(key < KEYS || key == KEYS + round, "seed {seed}: {key}");
                            match value {
                                Some(value) => seen.insert(key, value),
                                None => seen.remove(&key),
                            };
                        }
                    }
                    seen == right
                });
                assert_eq!(seen, right, "seed {seed}, round {round}");
                with(&mut w, 1, |r, out| r.leave(id, None, out)).unwrap();
                w.run(LONG, |w| {
                    w.nodes[0]
                        .events
                        .iter()
                        .any(|e| matches!(e, Event::MemberLeft { .. }))
                });
                w.nodes[0].events.clear();
            }
            // They still count against the limit of the room, until the server removes them.
            for (key, value) in alone {
                let kept = parts(&mut w, |p, _| p.state.get(id, key).map(<[u8]>::to_vec));
                assert_eq!(kept, Some(value));
            }
            parts(&mut w, |p, out| p.close_room(id, 0, out)).unwrap();
            assert!(parts(&mut w, |p, _| p.state.get(id, KEYS).is_none()));
            check_moves(&mut w, 0);
        }
    }

    #[test]
    fn a_kept_room_ends_only_when_the_server_says_so() {
        let mut w = world(5, 2, Link::good());
        // One that a join made is kept from now on, and asking twice changes nothing.
        let (id, _) = enter(&mut w, 1, "a");
        let (same, era) = parts(&mut w, |p, _| p.open_room("a")).unwrap();
        assert_eq!(same, id);
        assert_eq!(parts(&mut w, |p, _| p.open_room("a")), Ok((id, era)));
        let (b, _) = enter(&mut w, 2, "a");
        assert_eq!(b, id);
        parts(&mut w, |p, _| p.state.set(id, 1, b"x")).unwrap();
        (0..3).for_each(|i| {
            events(&mut w, i);
        });
        parts(&mut w, |p, out| p.close_room(id, 9, out)).unwrap();
        settle(&mut w);
        for client in 1..=2 {
            let told = events(&mut w, client);
            let removed = |e: &&Event| matches!(e, Event::Removed { code: 9, .. });
            assert_eq!(told.iter().filter(removed).count(), 1, "{told:?}");
        }
        assert!(parts(&mut w, |p, _| p.rooms.stale(id, era)));
        let again = parts(&mut w, |p, out| p.close_room(id, 9, out));
        assert_eq!(again, Err(RoomError::Gone));
        // The next one of this name is another, without values, and ends as any other.
        let (next, _) = enter(&mut w, 1, "a");
        let newer = parts(&mut w, |p, _| p.rooms.era(next));
        assert_ne!((next, newer), (id, era));
        assert!(parts(&mut w, |p, _| p.state.get(next, 1).is_none()));
        with(&mut w, 1, |r, out| r.leave(next, None, out)).unwrap();
        settle(&mut w);
        assert!(parts(&mut w, |p, _| p.rooms.stale(next, newer)));
        // Without members it is gone at once.
        let (empty, _) = parts(&mut w, |p, _| p.open_room("b")).unwrap();
        parts(&mut w, |p, out| p.close_room(empty, 0, out)).unwrap();
        let left = parts(&mut w, |p, _| {
            p.rooms.server.rooms.len() + p.rooms.server.names.len()
        });
        assert_eq!(left, 0);
        // A client has no say in this.
        let now = w.now;
        let asked = w.nodes[1].hub.with(now, |p, _, _| p.open_room("c"));
        assert_eq!(asked, Err(RoomError::WrongRole));
        check_moves(&mut w, 0);
    }

    #[test]
    fn a_server_goes_on_hearing_and_speaking_in_a_kept_room() {
        let mut w = world(6, 1, Link::good());
        let (id, _) = parts(&mut w, |p, _| p.open_room("a")).unwrap();
        let now = w.now;
        let data = StreamKind::Data;
        parts(&mut w, |p, out| {
            p.streams.hear(id, data, crate::Hear::Alone).unwrap();
            p.streams.start(now, id, None, data, out).unwrap()
        });
        for _ in 0..3 {
            let (_, me) = enter(&mut w, 1, "a");
            let theirs = events(&mut w, 1);
            let ours = |e: &&Event| matches!(e, Event::StreamOpened { from, .. } if *from == MemberId::SERVER);
            assert_eq!(theirs.iter().filter(ours).count(), 1);
            let now = w.now;
            let client = &mut w.nodes[1].hub;
            client.with(now, |p, now, out| {
                let (slot, _, over, _) = p.streams.start(now, id, None, data, out).unwrap();
                p.streams.push(now, slot, &over, (1, 0, None), b"x", out);
            });
            settle(&mut w);
            let heard = |e: &&Event| matches!(e, Event::Stream { from, .. } if *from == me);
            assert_eq!(events(&mut w, 0).iter().filter(heard).count(), 1);
            with(&mut w, 1, |r, out| r.leave(id, None, out)).unwrap();
            settle(&mut w);
        }
        parts(&mut w, |p, out| p.close_room(id, 0, out)).unwrap();
        let heard = parts(&mut w, |p, _| p.streams.hear(id, data, crate::Hear::Too));
        assert_eq!(heard, Err(StreamError::NotInRoom));
    }

    #[tokio::test]
    async fn an_application_keeps_a_room() {
        let [server_id, client_id] = [(); 2].map(|()| Identity::generate().unwrap());
        let (key, local) = (server_id.public(), "127.0.0.1:0".parse().unwrap());
        let listen = Node::listen(local, server_id, [], Limits::anyone(4));
        let mut server = soon(listen).await.unwrap();
        for bad in ["", &"x".repeat(65)] {
            assert_eq!(server.open_room(bad).await, Err(RoomError::BadName));
        }
        let room = server.open_room("a").await.unwrap();
        room.set(1, b"before").await.unwrap();
        let connect = Node::connect(server.local_addr(), key, client_id, Limits::default());
        let client = soon(connect).await.unwrap();
        assert_eq!(client.open_room("b").await, Err(RoomError::WrongRole));
        for _ in 0..2 {
            let (mine, theirs) = tokio::join!(soon(client.join("a", b"")), async {
                next_join(&mut server).await.accept().await.unwrap()
            });
            assert_eq!(theirs, room);
            let mine = mine.unwrap();
            soon(async { while mine.get(1).await != Ok(Some(b"before".to_vec())) {} }).await;
            assert_eq!(mine.close(0).await, Err(RoomError::WrongRole));
            mine.leave().await.unwrap();
        }
        soon(async { while !room.members().await.unwrap().is_empty() {} }).await;
        room.close(0).await.unwrap();
        assert_eq!(room.close(0).await, Err(RoomError::Gone));
        assert_eq!(room.get(1).await, Err(StateError::Gone));
        assert_ne!(server.open_room("a").await.unwrap(), room);
    }

    /// A `Room` of room "a" after it has ended and "secret" has been given its id, with a
    /// server that is real except for how fast its ids go round.
    async fn stale_room() -> (Node, [Node; 2], Room, Room) {
        let key = Identity::generate().unwrap();
        let ids = [(); 2].map(|()| Identity::generate().unwrap());
        let keys = ids.each_ref().map(Identity::public);
        let local = "127.0.0.1:0".parse().unwrap();
        let (to, limits) = (key.public(), Limits::default());
        let mut server = soon(Node::listen(local, key, keys, limits)).await.unwrap();
        let addr = server.local_addr();
        let [a, b] = ids.map(|id| soon(Node::connect(addr, to, id, limits)));
        let clients = [a.await.unwrap(), b.await.unwrap()];
        let (mine, old) = tokio::join!(soon(clients[0].join("a", b"")), async {
            next_join(&mut server).await.accept().await.unwrap()
        });
        mine.unwrap().leave().await.unwrap();
        soon(async { while !matches!(server.next().await.unwrap(), Event::MemberLeft { .. }) {} })
            .await;
        // As after 65535 more rooms.
        let last = old.id().0.wrapping_sub(1);
        let handle = server.handle();
        let turned = handle.with(move |p, _, _| p.rooms.server.last_room = last);
        turned.await.unwrap();
        let (theirs, new) = tokio::join!(soon(clients[1].join("secret", b"")), async {
            next_join(&mut server).await.accept().await.unwrap()
        });
        theirs.unwrap();
        assert_eq!(old.id(), new.id(), "the id was not used again");
        assert_ne!(old, new, "one room is not the other");
        (server, clients, old, new)
    }

    #[tokio::test]
    async fn an_old_room_handle_does_not_reach_a_new_room() {
        let (_server, _clients, old, new) = stale_room().await;
        assert_eq!(old.send(b"meant for a").await, Err(RoomError::Gone));
        let member = MemberId(1);
        assert_eq!(old.send_to(member, b"x").await, Err(RoomError::Gone));
        assert_eq!(old.send_to_others(member, b"x").await, Err(RoomError::Gone));
        assert_eq!(old.kick(member, 1).await, Err(RoomError::Gone));
        assert_eq!(old.me().await, Err(RoomError::Gone));
        assert_eq!(old.leave().await, Err(RoomError::Gone));
        // The new room is untouched and works.
        new.send_to(member, b"meant for secret").await.unwrap();
    }

    #[tokio::test]
    async fn an_old_room_handle_does_not_touch_the_state_of_a_new_room() {
        let (_server, _clients, old, new) = stale_room().await;
        new.set(1, b"theirs").await.unwrap();
        assert_eq!(old.set(1, b"mine").await, Err(StateError::Gone));
        assert_eq!(old.remove(1).await, Err(StateError::Gone));
        assert_eq!(old.get(1).await, Err(StateError::Gone));
        assert_eq!(new.get(1).await, Ok(Some(b"theirs".to_vec())));
    }

    #[tokio::test]
    async fn an_old_room_handle_does_not_route_the_voices_of_a_new_room() {
        let (_server, _clients, old, new) = stale_room().await;
        let (member, nobody) = (MemberId(1), Route::Only(vec![]));
        let routed = old.route(member, nobody.clone()).await;
        assert_eq!(routed, Err(StreamError::Closed));
        let routed = old.route_stream(member, StreamId(1), nobody.clone()).await;
        assert_eq!(routed, Err(StreamError::Closed));
        let opened = old.open_stream(StreamKind::Voice).await;
        assert_eq!(opened.err(), Some(StreamError::Closed));
        new.route(member, nobody).await.unwrap();
    }
}
