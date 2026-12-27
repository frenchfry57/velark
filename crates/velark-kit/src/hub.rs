//! Sessions, the hello, and handing messages to the parts. No I/O and no clock, so that
//! `node` can run it over a socket and `sim` over a simulated network.
use crate::{
    calls::Calls,
    direct::{Direct, IntroduceError, write},
    event::{Event, Reason, SHUTDOWN},
    hello::{
        Agreed, FAR_PIPES, HELLO, Hello, LONG_WAYS, LOOK, Limits, PATIENCE, REJOINS, SEEN, WELCOME,
    },
    part::{Out, Part, PeerId, Role, RoomId, Violation},
    pipes::Pipes,
    quality::{EVERY, Meters},
    reconnect::{Redial, Step},
    rooms::Rooms,
    state::State,
    streams::Streams,
    wire::{Area, Channel, FAR, MANY, Reader},
};
use std::{
    collections::{HashMap, VecDeque, hash_map::RandomState},
    hash::BuildHasher,
    net::SocketAddr,
    time::Instant,
};
use velark_native::{CloseReason, ConnId, PublicKey, SendError, Stats};

/// See `Hub::much_to_send`. Far below what the engine keeps for one session.
const MANY_ACTIONS: usize = 64;
const MUCH_TO_SEND: usize = 64 << 10;
/// See `Hub::little_to_send`.
const FEW_ACTIONS: usize = 4;
const LITTLE_TO_SEND: usize = 16 << 10;

/// Whether messages of these sizes are many, or large.
fn much(sizes: impl ExactSizeIterator<Item = usize>) -> bool {
    sizes.len() >= MANY_ACTIONS || sizes.sum::<usize>() >= MUCH_TO_SEND
}

/// What the driver has to do, in this order.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Action {
    /// Have more room messages on the way than usual.
    /// The peer takes this many segments on that channel.
    Widen(ConnId, Channel, usize),
    Send(ConnId, Channel, Vec<u8>),
    /// Admit the owner of this key from now on, or no longer.
    Admit(PublicKey, bool),
    Close(ConnId, u16),
    /// Find out where the peer of this session is, and report it with `looked`.
    Look(ConnId, u32),
    /// Start a new session with the server. Report it with `connected`, or `failed`.
    Dial,
    /// The session ended for good and nothing will be dialed any more.
    Stop(Reason),
}

struct Session {
    peer: PeerId,
    key: PublicKey,
    /// Set by the hello of the peer.
    agreed: Option<Agreed>,
    welcomed: bool,
    /// The application and the parts know of it.
    announced: bool,
    /// Why we are closing it.
    closing: Option<Reason>,
}

pub(crate) struct Hub {
    role: Role,
    /// A client that dials again after a lost session.
    redial: Option<Redial>,
    /// The application has not seen yet that the session ended.
    held: bool,
    /// The latest session that was usable.
    last_peer: Option<PeerId>,
    hello: Hello,
    sessions_per_key: usize,
    sessions: HashMap<ConnId, Session>,
    announced: HashMap<PeerId, ConnId>,
    next_peer: u64,
    /// Sessions in the order they began, to end those that take too long to agree.
    /// Entries of the others are dropped when they reach the front.
    young: VecDeque<(Instant, ConnId, PeerId)>,
    actions: VecDeque<Action>,
    out: Out,
    /// What the application will hear, and which peer made it happen, if one did.
    events: Vec<(Option<PeerId>, Event)>,
    /// Rooms whose earlier events the application shall not hear any more.
    forgotten: Vec<RoomId>,
    parts: Parts,
    /// When the counters of the sessions are due to be looked at.
    measure_at: Option<Instant>,
}

pub(crate) struct Parts {
    pub rooms: Rooms,
    pub state: State,
    pub calls: Calls,
    pub streams: Streams,
    pub pipes: Pipes,
    pub meters: Meters,
    pub direct: Direct,
}
impl Parts {
    fn all(&mut self) -> [&mut dyn Part; 7] {
        [
            &mut self.rooms,
            &mut self.state,
            &mut self.calls,
            &mut self.streams,
            &mut self.pipes,
            &mut self.meters,
            &mut self.direct,
        ]
    }
}

impl Hub {
    pub fn new(role: Role, limits: &Limits) -> Self {
        let dials = role == Role::Client && !limits.reconnect.is_zero();
        // Random without another dependency.
        let seed = || RandomState::new().hash_one(0);
        Self {
            role,
            redial: dials.then(|| Redial::new(limits.reconnect, seed())),
            held: false,
            last_peer: None,
            hello: Hello::new(limits),
            sessions_per_key: limits.sessions_per_key,
            sessions: HashMap::new(),
            announced: HashMap::new(),
            next_peer: 0,
            young: VecDeque::new(),
            actions: VecDeque::new(),
            out: Out::default(),
            events: vec![],
            forgotten: vec![],
            parts: Parts {
                rooms: Rooms::new(role, limits),
                state: State::new(role, limits),
                calls: Calls::new(role, limits),
                streams: Streams::new(role, limits),
                pipes: Pipes::new(role),
                meters: Meters::default(),
                direct: Direct::new(role),
            },
            measure_at: None,
        }
    }

    // ---- from the engine ----

    pub fn connected(&mut self, now: Instant, conn: ConnId, key: PublicKey) {
        self.next_peer += 1;
        let session = Session {
            peer: PeerId(self.next_peer),
            key,
            agreed: None,
            welcomed: false,
            announced: false,
            closing: None,
        };
        self.young.push_back((now + PATIENCE, conn, session.peer));
        self.sessions.insert(conn, session);
        let hello = self.hello.write();
        self.actions
            .push_back(Action::Send(conn, Channel::Control, hello));
        self.replace(key);
    }
    /// End the oldest session of a key that has one too many, and say so. The engine would
    /// only forget it, and the client would talk to nobody until it takes itself for lost.
    fn replace(&mut self, key: PublicKey) {
        if self.role != Role::Server {
            return;
        }
        let its = |s: &Session| s.key == key && s.closing.is_none();
        let its = || self.sessions.iter().filter(|(_, s)| its(s));
        if its().count() > self.sessions_per_key.max(1)
            && let Some((&oldest, _)) = its().min_by_key(|(_, s)| s.peer.0)
        {
            self.close(oldest, Reason::Replaced);
        }
    }

    pub fn message(&mut self, now: Instant, conn: ConnId, channel: u8, message: &[u8]) {
        let peer = match self.sessions.get(&conn) {
            Some(s) if s.closing.is_none() => s.peer,
            _ => return,
        };
        if self.handle(now, conn, channel, message).is_err() {
            self.close(conn, Reason::Violation);
        }
        self.settle(now, Some(peer));
    }
    fn handle(
        &mut self,
        now: Instant,
        conn: ConnId,
        channel: u8,
        message: &[u8],
    ) -> Result<(), Violation> {
        let (&kind, body) = message.split_first().ok_or(Violation)?;
        // A node of before these does not know the kinds.
        #[cfg(test)]
        if self.hello.features == 0 && matches!(kind, 0x44..=0x46 | 0x4c..) {
            return Err(Violation);
        }
        let area = Area::of(kind, channel).ok_or(Violation)?;
        let s = self.sessions.get_mut(&conn).ok_or(Violation)?;
        if area == Area::Session {
            return match kind {
                HELLO if s.agreed.is_none() => {
                    let hello = Hello::read(body).ok_or(Violation)?;
                    let Some(agreed) = self.hello.agree(&hello) else {
                        self.close(conn, Reason::Version);
                        return Ok(());
                    };
                    s.agreed = Some(agreed);
                    if agreed.features & LONG_WAYS != 0 {
                        let widen = Action::Widen(conn, Channel::Messages, MANY);
                        self.actions.push_back(widen);
                    }
                    if self.role == Role::Server && agreed.features & FAR_PIPES != 0 {
                        let widen = Action::Widen(conn, Channel::Pipes, FAR);
                        self.actions.push_back(widen);
                    }
                    let welcome = vec![WELCOME];
                    self.actions
                        .push_back(Action::Send(conn, Channel::Control, welcome));
                    Ok(())
                }
                WELCOME if s.agreed.is_some() && !s.welcomed => {
                    s.welcomed = true;
                    self.announce(now, conn);
                    Ok(())
                }
                LOOK if self.role == Role::Server && s.agreed.is_none() => {
                    let attempt = Reader(body).u32().ok_or(Violation)?;
                    self.actions.push_back(Action::Look(conn, attempt));
                    Ok(())
                }
                _ => Err(Violation),
            };
        }
        // The peer may send this once it has our welcome, so its hello was here before. Our
        // own hello has arrived there too, but the welcome that says so can still be on its
        // way, since channels do not wait for each other.
        if s.agreed.is_none() {
            return Err(Violation);
        }
        let peer = s.peer;
        self.announce(now, conn);
        let (parts, out) = (&mut self.parts, &mut self.out);
        match area {
            Area::Session => Err(Violation),
            Area::Rooms => parts.rooms.receive(now, peer, kind, body, out),
            Area::State => parts.state.receive(now, peer, kind, body, out),
            Area::Calls => parts.calls.receive(now, peer, kind, body, out),
            Area::Streams => parts.streams.receive(now, peer, kind, body, out),
            Area::Pipes => parts.pipes.receive(now, peer, kind, body, out),
            Area::Direct => parts.direct.receive(now, peer, kind, body, out),
        }
    }
    /// The answer to `Action::Look`.
    pub fn looked(&mut self, conn: ConnId, attempt: u32, from: Option<SocketAddr>) {
        let Some(key) = self.sessions.get(&conn).map(|s| s.key) else {
            return;
        };
        match from {
            Some(from) if self.parts.direct.looked(key, attempt, from) => {
                let mut seen = vec![SEEN];
                write(from, &mut seen);
                self.actions
                    .push_back(Action::Send(conn, Channel::Control, seen));
            }
            // It has ended by now.
            _ => self.close(conn, Reason::Local),
        }
    }
    /// Suggest a direct connection to two clients.
    pub fn introduce(
        &mut self,
        now: Instant,
        host: PeerId,
        guest: PeerId,
    ) -> Result<(), IntroduceError> {
        if self.role == Role::Client {
            return Err(IntroduceError::Closed);
        }
        let key = |peer| {
            let conn = self.announced.get(&peer);
            let session = conn.and_then(|c| self.sessions.get(c));
            session.map(|s| s.key).ok_or(IntroduceError::Gone)
        };
        let guests = [(host, key(host)?), (guest, key(guest)?)];
        // Each needs one more session for a moment. The engine would end an old one.
        let full = |key| {
            let its = self.sessions.values().filter(|s| s.key == key);
            its.count() >= self.sessions_per_key
        };
        if full(guests[0].1) || full(guests[1].1) {
            return Err(IntroduceError::Busy);
        }
        self.with(now, |parts, now, out| {
            parts.direct.introduce(now, guests, out)
        })
    }
    /// Both sides can use the session now.
    fn announce(&mut self, now: Instant, conn: ConnId) {
        let Some(s) = self.sessions.get_mut(&conn) else {
            return;
        };
        let (false, Some(agreed)) = (s.announced, s.agreed) else {
            return;
        };
        s.announced = true;
        let (peer, key) = (s.peer, s.key);
        self.announced.insert(peer, conn);
        self.last_peer = Some(peer);
        if let Some(redial) = &mut self.redial {
            redial.up(now);
        }
        self.out.event(Event::Connected { peer, key });
        for part in self.parts.all() {
            part.came(now, peer, &agreed, &mut self.out);
        }
        self.parts.rooms.identify(peer, key);
    }

    /// The engine has ended a session. Returns the reason, which the application only hears
    /// if it knew of the session.
    pub fn closed(&mut self, now: Instant, conn: ConnId, reason: CloseReason) -> Reason {
        let engine = Reason::from_engine(reason);
        let Some(s) = self.sessions.remove(&conn) else {
            // A dial that never got as far as a session.
            if self.sessions.is_empty() {
                self.failed(now, engine);
            }
            return engine;
        };
        let reason = s.closing.unwrap_or(engine);
        if self.announced.remove(&s.peer).is_some() {
            let reconnecting = self.redial.as_mut().is_some_and(|r| r.down(now, reason));
            if reconnecting {
                for (room, key) in self.parts.rooms.park() {
                    self.parts.state.park(room, key);
                }
            } else {
                self.stop(reason);
            }
            for part in self.parts.all() {
                part.gone(now, s.peer, &mut self.out);
            }
            let peer = s.peer;
            self.out.event(Event::Disconnected {
                peer,
                reason,
                reconnecting,
            });
        } else {
            self.failed(now, reason);
        }
        self.settle(now, Some(s.peer));
        reason
    }

    /// A dial led nowhere.
    pub fn failed(&mut self, now: Instant, reason: Reason) {
        let again = self.redial.as_mut().map(|r| r.failed(now, reason));
        if again == Some(false) {
            self.stop(reason);
        }
    }

    /// Dial no more, and drop what was kept for the next session.
    fn stop(&mut self, reason: Reason) {
        if self.redial.take().is_some() {
            self.parts.rooms.forget_rejoins();
            self.parts.state.forget_parked();
            self.actions.push_back(Action::Stop(reason));
        }
    }

    /// Whether dialing has to wait for the application.
    pub fn hold(&mut self, held: bool) {
        self.held = held;
    }

    /// A gap ends a reliable session. Media may drop and state will be
    /// offered again until acknowledged, so those channels tolerate a full queue.
    pub fn refused(&mut self, conn: ConnId, channel: Channel, error: SendError) {
        if error == SendError::Full
            && matches!(
                channel,
                Channel::Voice | Channel::Video | Channel::State | Channel::Data
            )
        {
            return;
        }
        debug_assert!(matches!(error, SendError::Full | SendError::NotConnected));
        self.close(conn, Reason::Slow);
    }

    /// To be left out of what `take_caused` returned before.
    pub fn take_forgotten(&mut self) -> Vec<RoomId> {
        std::mem::take(&mut self.forgotten)
    }
    /// Whether the application of a client sends more than the network takes.
    pub fn congested(&mut self, yes: bool) {
        self.parts.rooms.congested(yes);
    }
    pub fn in_pipes(&self) -> usize {
        self.parts.pipes.on_the_way()
    }
    pub fn conns(&self) -> impl Iterator<Item = ConnId> {
        self.announced.values().copied()
    }

    /// The peer makes more happen than the application keeps up with.
    pub fn overrun(&mut self, peer: PeerId) {
        self.parts.state.lose_track();
        if let Some(&conn) = self.announced.get(&peer) {
            self.close(conn, Reason::Slow);
        }
    }

    // ---- from the application ----

    /// Let the application do something with the parts.
    pub fn with<T>(
        &mut self,
        now: Instant,
        f: impl FnOnce(&mut Parts, Instant, &mut Out) -> T,
    ) -> T {
        let result = f(&mut self.parts, now, &mut self.out);
        self.settle(now, None);
        result
    }
    /// Only a server admits anybody.
    pub fn allow(&mut self, key: PublicKey) {
        if self.role == Role::Server {
            self.actions.push_back(Action::Admit(key, true));
        }
    }
    pub fn revoke(&mut self, key: PublicKey, code: u8) {
        if self.role != Role::Server {
            return;
        }
        let theirs = self.sessions.iter().filter(|(_, s)| s.key == key);
        // Also those that have not agreed on anything yet.
        for conn in theirs.map(|(&conn, _)| conn).collect::<Vec<_>>() {
            self.end(conn, Reason::Local, code.into());
        }
        // After the farewell, or the client would take it for an accident and dial again.
        self.actions.push_back(Action::Admit(key, false));
    }
    pub fn disconnect(&mut self, peer: PeerId, code: u8) {
        if let Some(&conn) = self.announced.get(&peer) {
            self.end(conn, Reason::Local, code.into());
        } else if self.last_peer == Some(peer) && self.redial.as_ref().is_some_and(Redial::lost) {
            // It was lost while we asked, and we do not want it back.
            self.stop(Reason::Local);
        }
    }
    pub fn disconnect_all(&mut self) {
        self.redial = None;
        let all: Vec<_> = self.sessions.iter().map(|(&c, s)| (c, s.agreed)).collect();
        for (conn, agreed) in all {
            // Tells a client that it may come back, unlike `disconnect`.
            let rejoins = agreed.is_some_and(|a| a.features & REJOINS != 0);
            let code = match self.role {
                Role::Server if rejoins => SHUTDOWN,
                _ => 0,
            };
            self.end(conn, Reason::Local, code);
        }
    }
    pub fn sessions(&self) -> usize {
        self.sessions.len()
    }

    // ---- time and results ----

    /// Look at the counters of every session, if it is time: `stats` gets them from the
    /// engine. To be called before `tick`, which says when to come back.
    pub fn measure(&mut self, now: Instant, mut stats: impl FnMut(ConnId) -> Option<Stats>) {
        if self.measure_at.is_some_and(|at| now < at) || self.announced.is_empty() {
            return;
        }
        self.measure_at = Some(now + EVERY);
        for (&peer, &conn) in &self.announced {
            if let Some(stats) = stats(conn) {
                self.parts.meters.sample(peer, &stats, &mut self.out);
                self.parts.streams.measured(now, peer, &stats);
                self.parts.pipes.measured(peer, &stats);
            }
        }
        self.parts.streams.advise(now, &mut self.out);
        self.settle(now, None);
    }

    /// Returns when to call this again.
    pub fn tick(&mut self, now: Instant) -> Option<Instant> {
        while let Some(&(deadline, conn, peer)) = self.young.front() {
            let undecided = |s: &Session| s.peer == peer && !s.announced && s.closing.is_none();
            let undecided = self.sessions.get(&conn).is_some_and(undecided);
            if undecided && deadline > now {
                break;
            }
            self.young.pop_front();
            if undecided {
                self.close(conn, Reason::Violation);
            }
        }
        let ready = !self.held;
        match self.redial.as_mut().and_then(|r| r.tick(now, ready)) {
            Some(Step::Dial) => self.actions.push_back(Action::Dial),
            Some(Step::GiveUp(reason)) => {
                let young: Vec<_> = self.sessions.keys().copied().collect();
                for conn in young {
                    self.close(conn, Reason::Local);
                }
                self.stop(reason);
            }
            None => {}
        }
        let wake = self.redial.as_ref().and_then(|r| r.wake(ready));
        let measure = self.measure_at.filter(|_| !self.announced.is_empty());
        let mut next = [self.young.front().map(|y| y.0), wake, measure]
            .into_iter()
            .flatten()
            .min();
        for part in self.parts.all() {
            next = [next, part.tick(now, &mut self.out)]
                .into_iter()
                .flatten()
                .min();
        }
        self.settle(now, None);
        next
    }
    pub fn has_actions(&self) -> bool {
        !self.actions.is_empty()
    }
    pub fn waiting_to_go(&self) -> usize {
        self.actions.len()
    }
    /// Enough was added since `waiting_to_go` said `before` that it should go now.
    pub fn much_to_send(&self, before: usize) -> bool {
        much(self.actions.range(before..).map(|a| match a {
            Action::Send(_, _, message) => message.len(),
            _ => 0,
        }))
    }
    /// Whether a caller sends this itself. More goes cheaper when the task does it at once,
    /// and the caller has other things to do.
    pub fn little_to_send(&self) -> bool {
        let sizes = self.actions.iter().map(|a| match a {
            Action::Send(_, _, message) => message.len(),
            _ => 0,
        });
        sizes.len() <= FEW_ACTIONS && sizes.sum::<usize>() <= LITTLE_TO_SEND
    }
    /// The next action, if it can be done without waiting and by anyone.
    pub fn quick_action(&mut self) -> Option<Action> {
        let slow = |a: &Action| matches!(a, Action::Close(..) | Action::Dial | Action::Stop(_));
        match self.actions.front() {
            Some(next) if !slow(next) => self.actions.pop_front(),
            _ => None,
        }
    }

    pub fn action(&mut self) -> Option<Action> {
        self.actions.pop_front()
    }
    #[cfg(test)]
    pub fn take_events(&mut self) -> Vec<Event> {
        self.take_caused().into_iter().map(|(_, e)| e).collect()
    }
    /// What the application will hear, with the peer that made it happen, if one did.
    pub fn take_caused(&mut self) -> Vec<(Option<PeerId>, Event)> {
        std::mem::take(&mut self.events)
    }

    fn close(&mut self, conn: ConnId, reason: Reason) {
        self.end(conn, reason, reason.code());
    }
    fn end(&mut self, conn: ConnId, reason: Reason, code: u16) {
        if let Some(s) = self.sessions.get_mut(&conn)
            && s.closing.is_none()
        {
            s.closing = Some(reason);
            self.actions.push_back(Action::Close(conn, code));
        }
    }
    /// Tell the parts about each other, and turn what they want to send into actions.
    fn settle(&mut self, now: Instant, cause: Option<PeerId>) {
        // Nobody but `rooms` reports a move, and never because of one, so this ends.
        while !self.out.moves.is_empty() {
            for membership in std::mem::take(&mut self.out.moves) {
                for part in self.parts.all() {
                    part.moved(now, membership, &mut self.out);
                }
            }
        }
        // After the moves, which make the memberships that these are about.
        for carry in self.parts.rooms.take_carried() {
            self.parts.state.carry(carry);
        }
        for room in self.out.forget.drain(..) {
            self.events.retain(|(_, e)| e.room() != Some(room));
            self.out.events.retain(|e| e.room() != Some(room));
            self.forgotten.push(room);
        }
        self.events
            .extend(self.out.events.drain(..).map(|e| (cause, e)));
        for (peer, channel, message) in self.out.sends.drain(..) {
            // A part may not know yet that the peer is gone.
            if let Some(&conn) = self.announced.get(&peer) {
                self.actions.push_back(Action::Send(conn, channel, message));
            }
        }
    }
}

#[cfg(test)]
impl Hub {
    pub fn seed(&mut self, seed: u64) {
        if let Some(redial) = &mut self.redial {
            redial.seed(seed);
        }
    }
    /// Whether this names a room that we are no longer in.
    pub fn stale(&self, room: &crate::Room) -> bool {
        self.parts.rooms.stale(room.id, room.handle.era())
    }
    /// Heed nothing more from any peer, as a hostile one would not, and go on talking.
    pub fn stop_listening(&mut self) {
        for s in self.sessions.values_mut() {
            s.closing = Some(Reason::Local);
        }
    }
    pub fn peers(&self) -> Vec<PeerId> {
        self.announced.keys().copied().collect()
    }
    pub fn all_conns(&self) -> Vec<ConnId> {
        self.sessions.keys().copied().collect()
    }
    /// Claim to take larger messages than any node does.
    pub fn boast(&mut self, message: u32) {
        self.hello.message = message;
    }
    /// Pretend to know no optional abilities, as a node of before them does.
    pub fn without_features(&mut self) {
        self.hello.features = 0;
    }
    /// Pretend not to know one of them.
    pub fn without(&mut self, feature: u32) {
        self.hello.features &= !feature;
    }
    /// Pretend to be another version.
    pub fn speak(&mut self, version: u16) {
        self.hello.version = version;
    }
    /// Say something that a correct node would not.
    pub fn inject(&mut self, channel: Channel, message: &[u8]) {
        for conn in self.sessions.keys() {
            self.actions
                .push_back(Action::Send(*conn, channel, message.to_vec()));
        }
    }
    pub fn agreed(&self) -> Vec<Agreed> {
        self.sessions.values().filter_map(|s| s.agreed).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn many_messages_or_large_ones_are_much_to_send() {
        let of = |bytes, count| much(std::iter::repeat_n(bytes, count));
        assert!(!of(1, MANY_ACTIONS - 1));
        assert!(of(1, MANY_ACTIONS));
        assert!(!of(MUCH_TO_SEND - 1, 1));
        assert!(of(MUCH_TO_SEND, 1), "one large message");
    }
}
