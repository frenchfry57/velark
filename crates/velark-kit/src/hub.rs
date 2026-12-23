//! Sessions, the hello, and handing messages to the parts. No I/O and no clock, so that
//! `node` can run it over a socket and `sim` over a simulated network.
use crate::{
    calls::Calls,
    event::{Event, Reason},
    hello::{Agreed, HELLO, Hello, Limits, PATIENCE, WELCOME},
    part::{Out, Part, PeerId, Violation},
    rooms::Rooms,
    state::State,
    streams::Streams,
    wire::{Area, Channel},
};
use std::{
    collections::{HashMap, VecDeque},
    time::Instant,
};
use velark_native::{CloseReason, ConnId, PublicKey, SendError};

/// What the driver has to do, in this order.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Action {
    Send(ConnId, Channel, Vec<u8>),
    Close(ConnId, u16),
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
    hello: Hello,
    sessions: HashMap<ConnId, Session>,
    announced: HashMap<PeerId, ConnId>,
    next_peer: u64,
    /// Sessions in the order they began, to end those that take too long to agree.
    /// Entries of the others are dropped when they reach the front.
    young: VecDeque<(Instant, ConnId, PeerId)>,
    actions: VecDeque<Action>,
    out: Out,
    parts: Parts,
}

#[derive(Default)]
struct Parts {
    rooms: Rooms,
    state: State,
    calls: Calls,
    streams: Streams,
}
impl Parts {
    fn all(&mut self) -> [&mut dyn Part; 4] {
        [
            &mut self.rooms,
            &mut self.state,
            &mut self.calls,
            &mut self.streams,
        ]
    }
}

impl Hub {
    pub fn new(limits: &Limits) -> Self {
        Self {
            hello: Hello::new(limits),
            sessions: HashMap::new(),
            announced: HashMap::new(),
            next_peer: 0,
            young: VecDeque::new(),
            actions: VecDeque::new(),
            out: Out::default(),
            parts: Parts::default(),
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
    }

    pub fn message(&mut self, now: Instant, conn: ConnId, channel: u8, message: &[u8]) {
        match self.sessions.get(&conn) {
            Some(s) if s.closing.is_none() => {}
            _ => return,
        }
        if self.handle(now, conn, channel, message).is_err() {
            self.close(conn, Reason::Violation);
        }
        self.settle();
    }
    fn handle(
        &mut self,
        now: Instant,
        conn: ConnId,
        channel: u8,
        message: &[u8],
    ) -> Result<(), Violation> {
        let (&kind, body) = message.split_first().ok_or(Violation)?;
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
        }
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
        self.out.event(Event::Connected { peer, key });
        for part in self.parts.all() {
            part.came(now, peer, &agreed, &mut self.out);
        }
    }

    /// The engine has ended a session. Returns the reason, which the application only hears
    /// if it knew of the session.
    pub fn closed(&mut self, now: Instant, conn: ConnId, reason: CloseReason) -> Reason {
        let engine = Reason::from_engine(reason);
        let Some(s) = self.sessions.remove(&conn) else {
            return engine;
        };
        let reason = s.closing.unwrap_or(engine);
        if self.announced.remove(&s.peer).is_some() {
            for part in self.parts.all() {
                part.gone(now, s.peer, &mut self.out);
            }
            let peer = s.peer;
            self.out.event(Event::Disconnected { peer, reason });
        }
        self.settle();
        reason
    }

    /// The engine did not take a message. A gap would break the promise of its channel, so
    /// the session ends instead.
    pub fn refused(&mut self, conn: ConnId, error: SendError) {
        debug_assert!(matches!(error, SendError::Full | SendError::NotConnected));
        self.close(conn, Reason::Slow);
    }

    // ---- from the application ----

    pub fn disconnect(&mut self, peer: PeerId, code: u8) {
        if let Some(&conn) = self.announced.get(&peer) {
            self.end(conn, Reason::Local, code.into());
        }
    }
    pub fn disconnect_all(&mut self) {
        let all: Vec<_> = self.sessions.keys().copied().collect();
        for conn in all {
            self.close(conn, Reason::Local);
        }
    }
    pub fn sessions(&self) -> usize {
        self.sessions.len()
    }

    // ---- time and results ----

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
        let mut next = self.young.front().map(|y| y.0);
        for part in self.parts.all() {
            next = [next, part.tick(now, &mut self.out)]
                .into_iter()
                .flatten()
                .min();
        }
        self.settle();
        next
    }
    pub fn action(&mut self) -> Option<Action> {
        self.actions.pop_front()
    }
    pub fn take_events(&mut self) -> Vec<Event> {
        std::mem::take(&mut self.out.events)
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
    /// Turn what the parts want to send into actions.
    fn settle(&mut self) {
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
