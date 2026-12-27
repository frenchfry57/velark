//! Requests with an answer, which run at most once.
//!
//! Every request gets exactly one response while the session lasts. Until then it counts
//! against the limit of the callee on both sides, even if the caller has stopped waiting,
//! so a correct caller can never exceed the limit and no cancel message is needed.
//!
//! What one peer can make us hold is bounded. A request goes to the application only once
//! there is room to hold its answer. Until then it waits here, unseen, so that it can
//! still be told "not run" with certainty.
//!
//! The engine queues only so much on one channel and ends the session beyond that, so each
//! side keeps its own count of the bytes that the other has not yet said it has seen.
use crate::{
    event::Event,
    handle::{Back, Handle},
    hello::{Agreed, LOOSE_CALLS, Limits},
    part::{Out, Part, PeerId, Role, Violation},
    wire::{Channel, Reader},
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::oneshot;

/// Largest request body and largest answer body.
pub const MAX_CALL_BODY: usize = 60_000;

const REQUEST: u8 = 0x30;
const RESPONSE: u8 = 0x31;
/// How many bytes of requests and responses have arrived since the last one of these.
const SEEN: u8 = 0x32;

const ANSWERED: u8 = 0;
const REFUSED: u8 = 1;
const NOT_RUN: u8 = 2;
/// The application let go of the call, after it may have acted on it.
const DROPPED: u8 = 3;

/// Bytes that may be on their way.
pub(crate) const WINDOW: usize = 150_000;
/// How much arrives before we say so. `WINDOW` less this must hold the largest message.
const SEEN_EVERY: usize = 16 * 1024;
/// Tiny messages count as this much, because the engine limits their number too.
const LEAST: usize = 64;
/// How often to look for calls that the application dropped. Looking does not depend on
/// room in any queue, so a drop is never missed.
const POLL: Duration = Duration::from_millis(50);
/// The most time that the callee is told less than the caller has, for the way back.
const MARGIN: Duration = Duration::from_millis(250);
/// Longer than any sensible wait, and short enough to add to any `Instant`.
const FOREVER: Duration = Duration::from_secs(24 * 60 * 60);

/// Answers to one peer that may wait for the window, counting a full one for every call
/// that the application has and has not answered. So this many calls of a peer run at once,
/// however high `Limits::calls` is.
const RUNNING: usize = 64;
const HOLD_ANSWERS: usize = RUNNING * LARGEST_ANSWER;
/// Bodies of requests of one peer that may wait for that room. Beyond it they are not run.
const HOLD_REQUESTS: usize = 256 * 1024;
/// The largest answer as it is sent.
const LARGEST_ANSWER: usize = MAX_CALL_BODY + 6;

const _: () = assert!(WINDOW - SEEN_EVERY > MAX_CALL_BODY + 11);

/// Why a call has no answer. Only `Unknown` leaves open whether it ran.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CallError {
    /// The application on the other side refused it with this code.
    Refused(u16),
    /// The time ran out before the other side started it. It did not run.
    NotRun,
    /// Too many calls, or too many bytes of them, are in flight. Nothing was sent.
    TooMany,
    /// The body is larger than `MAX_CALL_BODY`. Nothing was sent.
    TooLarge,
    /// There is no session to send it on. Nothing was sent.
    NotConnected,
    /// It may or may not have run: the session ended, the time ran out without a word, or
    /// the other side let go of the call. Do not simply try again.
    Unknown,
}
impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(code) => write!(f, "refused with code {code}"),
            Self::NotRun => f.write_str("not run, the time ran out first"),
            Self::TooMany => f.write_str("not sent, too many calls in flight"),
            Self::TooLarge => f.write_str("not sent, the body is too large"),
            Self::NotConnected => f.write_str("not sent, there is no session"),
            Self::Unknown => f.write_str("unknown whether it ran"),
        }
    }
}
impl std::error::Error for CallError {}

/// Why an answer did not go out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum AnswerError {
    /// Larger than `MAX_CALL_BODY`. The caller is told `Unknown`.
    TooLarge,
    /// The session or the node has ended, or the call was answered through a clone.
    Gone,
}
impl std::fmt::Display for AnswerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TooLarge => f.write_str("the answer is too large"),
            Self::Gone => f.write_str("nobody waits for this answer"),
        }
    }
}
impl std::error::Error for AnswerError {}

// The life of a call on the side that runs it.
/// The application has not taken it yet.
const WAITING: u8 = 0;
const TAKEN: u8 = 1;
/// The application will never see it.
const EXPIRED: u8 = 2;
const DROPPED_UNTAKEN: u8 = 3;
const DROPPED_TAKEN: u8 = 4;

/// Shared by the part and the application, so that exactly one of "taken" and "expired"
/// can happen.
struct Fate(AtomicU8);
impl Fate {
    fn turn(&self, from: u8, to: u8) -> bool {
        let done = self
            .0
            .compare_exchange(from, to, Ordering::AcqRel, Ordering::Acquire);
        done.is_ok()
    }
    fn get(&self) -> u8 {
        self.0.load(Ordering::Acquire)
    }
}

struct Request {
    peer: PeerId,
    id: u32,
    method: u16,
    body: Vec<u8>,
    deadline: Instant,
    fate: Arc<Fate>,
}
impl Drop for Request {
    /// Runs when the last clone of the call goes. Has no effect once it was answered.
    fn drop(&mut self) {
        if !self.fate.turn(TAKEN, DROPPED_TAKEN) {
            self.fate.turn(WAITING, DROPPED_UNTAKEN);
        }
    }
}

/// A request of a peer. Answer it now or later, from any task. Dropping it, and all its
/// clones, tells the caller `Unknown`.
#[derive(Clone)]
pub struct Call {
    request: Arc<Request>,
    back: Back,
}
impl PartialEq for Call {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.request, &other.request)
    }
}
impl Eq for Call {}
impl std::fmt::Debug for Call {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Call")
            .field("peer", &self.request.peer)
            .field("id", &self.request.id)
            .field("method", &self.request.method)
            .field("bytes", &self.request.body.len())
            .finish()
    }
}
impl Call {
    /// Who asks.
    pub fn peer(&self) -> PeerId {
        self.request.peer
    }
    /// The number that the caller gave. What it means is up to the application.
    pub fn method(&self) -> u16 {
        self.request.method
    }
    /// What the caller sent along, at most [`MAX_CALL_BODY`] bytes.
    pub fn body(&self) -> &[u8] {
        &self.request.body
    }
    /// How long the caller is still expected to wait. An answer after that is ignored.
    pub fn time_left(&self) -> Duration {
        let now = Instant::now();
        self.request.deadline.saturating_duration_since(now)
    }
    /// Send the answer, at most [`MAX_CALL_BODY`] bytes.
    pub async fn answer(self, body: &[u8]) -> Result<(), AnswerError> {
        if body.len() > MAX_CALL_BODY {
            return Err(AnswerError::TooLarge);
        }
        let message = response(self.request.id, ANSWERED, body);
        self.finish(message).await
    }
    /// Say no. The caller gets [`CallError::Refused`] with this code.
    pub async fn refuse(self, code: u16) -> Result<(), AnswerError> {
        let message = response(self.request.id, REFUSED, &code.to_be_bytes());
        self.finish(message).await
    }
    async fn finish(self, message: Vec<u8>) -> Result<(), AnswerError> {
        let handle = self.back.0.clone().ok_or(AnswerError::Gone)?;
        // The call goes along, so that cancelling this future cannot drop it first.
        let sent = handle.with(move |parts, now, out| parts.calls.finish(&self, now, message, out));
        sent.await.unwrap_or(Err(AnswerError::Gone))
    }
    pub(crate) fn attach(&mut self, handle: &Handle) {
        self.back = Back(Some(handle.clone()));
    }
    /// The application gets it now. False if it is too late, so it must not see it.
    pub(crate) fn take(&self, now: Instant) -> bool {
        now < self.request.deadline && self.request.fate.turn(WAITING, TAKEN)
    }
    /// The application will never get it, so it can be thrown away.
    pub(crate) fn expired(&self) -> bool {
        self.request.fate.get() == EXPIRED
    }
}

/// What the callee is told of the time that the caller has left.
fn told(left: Duration) -> u32 {
    let told = left - (left / 4).min(MARGIN);
    u32::try_from(told.as_millis()).unwrap_or(u32::MAX)
}

/// Send a call and wait for its end. `peer` is `None` for the server of a client.
pub(crate) fn call(
    handle: Handle,
    peer: Option<PeerId>,
    method: u16,
    body: &[u8],
    within: Duration,
) -> impl Future<Output = Result<Vec<u8>, CallError>> + Send + 'static + use<> {
    // Time spent in the queue to the task counts too.
    let deadline = Instant::now() + within.min(FOREVER);
    let body = (body.len() <= MAX_CALL_BODY).then(|| body.to_vec());
    async move {
        let body = body.ok_or(CallError::TooLarge)?;
        let started = handle
            .with(move |parts, now, out| parts.calls.start(now, peer, method, &body, deadline, out))
            .await;
        // If the task is gone it never ran our request, so nothing was sent.
        let answer = started.map_err(|_| CallError::NotConnected)??;
        answer.await.unwrap_or(Err(CallError::Unknown))
    }
}

pub(crate) type Answer = oneshot::Receiver<Result<Vec<u8>, CallError>>;

/// A call of ours that still waits.
struct Pending {
    deadline: Instant,
    reply: oneshot::Sender<Result<Vec<u8>, CallError>>,
}

/// A request that the application has not been shown.
struct Queued {
    id: u32,
    method: u16,
    body: Vec<u8>,
    deadline: Instant,
}

#[derive(Default)]
struct Peer {
    /// Calls that the peer accepts at once.
    most: u16,
    /// Whether calls go in any order.
    loose: bool,
    next_out: u32,
    /// Calls without a response. `None` once nobody waits, though they still count.
    pending: BTreeMap<u32, Option<Pending>>,
    /// The id after the highest one that the peer used, and those before that did not come yet.
    next_in: u64,
    missing: BTreeSet<u32>,
    /// Requests that wait for room to hold their answers, oldest first.
    queued: VecDeque<Queued>,
    queued_bytes: usize,
    /// Calls of the peer that wait for our application.
    open: BTreeMap<u32, (Instant, Arc<Fate>)>,
    /// Responses that wait for room. They count against the limit until they leave.
    held: VecDeque<Vec<u8>>,
    held_bytes: usize,
    /// Bytes that we sent and the peer has not yet seen.
    unseen: usize,
    /// Bytes that we saw and have not yet told the peer.
    owed: usize,
}
impl Peer {
    fn fits(&self, message: &[u8]) -> bool {
        self.unseen + message.len().max(LEAST) <= WINDOW
    }
    fn send(&mut self, to: PeerId, message: Vec<u8>, out: &mut Out) {
        self.unseen += message.len().max(LEAST);
        out.send(to, self.channel(), message);
    }
    fn channel(&self) -> Channel {
        match self.loose {
            true => Channel::LooseCalls,
            false => Channel::Calls,
        }
    }
    /// Whether the peer may use this id for one more call. A repeat is caught without
    /// remembering all ids: those that are on the way count against the limit as well, so
    /// few are missing.
    fn fresh(&mut self, id: u32, limit: usize) -> bool {
        let known = self.queued.len() + self.open.len() + self.held.len() + self.missing.len();
        let Some(ahead) = u64::from(id).checked_sub(self.next_in) else {
            return self.missing.remove(&id) && known <= limit;
        };
        if known as u64 + ahead >= limit as u64 {
            return false;
        }
        self.missing.extend((id - ahead as u32)..id);
        self.next_in = u64::from(id) + 1;
        true
    }
    fn flush(&mut self, to: PeerId, out: &mut Out) {
        while self.held.front().is_some_and(|m| self.fits(m)) {
            if let Some(message) = self.held.pop_front() {
                self.held_bytes -= message.len();
                self.send(to, message, out);
            }
        }
    }
    fn respond(&mut self, to: PeerId, message: Vec<u8>, out: &mut Out) {
        self.held_bytes += message.len();
        self.held.push_back(message);
        self.flush(to, out);
    }
    /// Show the application as many requests as there is room to answer.
    fn admit(&mut self, from: PeerId, now: Instant, out: &mut Out, wake: &mut Option<Instant>) {
        while let Some(next) = self.queued.front() {
            let late = next.deadline <= now;
            let taken = (self.open.len() + 1) * LARGEST_ANSWER + self.held_bytes;
            if !late && taken > HOLD_ANSWERS {
                break;
            }
            let Some(q) = self.queued.pop_front() else {
                break;
            };
            self.queued_bytes -= q.body.len();
            if late {
                self.respond(from, response(q.id, NOT_RUN, &[]), out);
                continue;
            }
            let fate = Arc::new(Fate(AtomicU8::new(WAITING)));
            self.open.insert(q.id, (q.deadline, fate.clone()));
            let request = Arc::new(Request {
                peer: from,
                id: q.id,
                method: q.method,
                body: q.body,
                deadline: q.deadline,
                fate,
            });
            let back = Back::default();
            out.event(Event::Call(Call { request, back }));
            earlier(wake, q.deadline.min(now + POLL));
        }
    }
    fn saw(&mut self, to: PeerId, bytes: usize, out: &mut Out) {
        self.owed += bytes.max(LEAST);
        if self.owed >= SEEN_EVERY {
            let mut message = vec![SEEN];
            message.extend((self.owed as u32).to_be_bytes());
            out.send(to, self.channel(), message);
            self.owed = 0;
        }
    }
}

fn response(id: u32, status: u8, body: &[u8]) -> Vec<u8> {
    let mut message = Vec::with_capacity(6 + body.len());
    message.push(RESPONSE);
    message.extend(id.to_be_bytes());
    message.push(status);
    message.extend(body);
    message
}

/// What a response says to the caller.
fn read_outcome(status: u8, body: &[u8]) -> Option<Result<Vec<u8>, CallError>> {
    match status {
        ANSWERED if body.len() <= MAX_CALL_BODY => Some(Ok(body.to_vec())),
        REFUSED => {
            let code = u16::from_be_bytes(body.try_into().ok()?);
            Some(Err(CallError::Refused(code)))
        }
        NOT_RUN if body.is_empty() => Some(Err(CallError::NotRun)),
        DROPPED if body.is_empty() => Some(Err(CallError::Unknown)),
        _ => None,
    }
}

fn earlier(wake: &mut Option<Instant>, at: Instant) {
    *wake = Some(wake.map_or(at, |w| w.min(at)));
}

pub(crate) struct Calls {
    role: Role,
    /// Calls that we accept from one peer at once.
    limit: u16,
    peers: BTreeMap<PeerId, Peer>,
    /// When to look at all calls again, so that not every packet costs a walk over them.
    wake: Option<Instant>,
}
impl Calls {
    pub fn new(role: Role, limits: &Limits) -> Self {
        Self {
            role,
            limit: limits.calls,
            peers: BTreeMap::new(),
            wake: None,
        }
    }

    /// Send a request. An error means that nothing was sent.
    pub fn start(
        &mut self,
        now: Instant,
        peer: Option<PeerId>,
        method: u16,
        body: &[u8],
        deadline: Instant,
        out: &mut Out,
    ) -> Result<Answer, CallError> {
        if body.len() > MAX_CALL_BODY {
            return Err(CallError::TooLarge);
        }
        let only = (self.role == Role::Client)
            .then(|| self.peers.keys().next().copied())
            .flatten();
        let to = peer.or(only).ok_or(CallError::NotConnected)?;
        let p = self.peers.get_mut(&to).ok_or(CallError::NotConnected)?;
        let ms = told(deadline.saturating_duration_since(now));
        if ms == 0 {
            return Err(CallError::NotRun);
        }
        let mut message = vec![REQUEST];
        message.extend(p.next_out.to_be_bytes());
        message.extend(method.to_be_bytes());
        message.extend(ms.to_be_bytes());
        message.extend(body);
        // The last id is never used, so that no id comes twice.
        if p.pending.len() >= p.most.into() || !p.fits(&message) || p.next_out == u32::MAX {
            return Err(CallError::TooMany);
        }
        let (reply, answer) = oneshot::channel();
        let pending = Pending { deadline, reply };
        p.pending.insert(p.next_out, Some(pending));
        p.next_out += 1;
        p.send(to, message, out);
        earlier(&mut self.wake, deadline);
        Ok(answer)
    }

    /// The application has answered. The response is ignored if the call is over.
    pub fn finish(
        &mut self,
        call: &Call,
        now: Instant,
        message: Vec<u8>,
        out: &mut Out,
    ) -> Result<(), AnswerError> {
        let (to, id) = (call.request.peer, call.request.id);
        let p = self.peers.get_mut(&to).ok_or(AnswerError::Gone)?;
        p.open.remove(&id).ok_or(AnswerError::Gone)?;
        p.respond(to, message, out);
        p.admit(to, now, out, &mut self.wake);
        Ok(())
    }

    fn request(
        &mut self,
        now: Instant,
        from: PeerId,
        body: &[u8],
        out: &mut Out,
    ) -> Result<(), Violation> {
        let limit = usize::from(self.limit);
        let p = self.peers.get_mut(&from).ok_or(Violation)?;
        let mut r = Reader(body);
        let id = r.u32().ok_or(Violation)?;
        let method = r.u16().ok_or(Violation)?;
        let ms = r.u32().ok_or(Violation)?;
        if r.0.len() > MAX_CALL_BODY || !p.fresh(id, limit) {
            return Err(Violation);
        }
        p.saw(from, body.len() + 1, out);
        if p.queued_bytes + r.0.len() > HOLD_REQUESTS {
            p.respond(from, response(id, NOT_RUN, &[]), out);
            return Ok(());
        }
        let deadline = now + Duration::from_millis(ms.into()).min(FOREVER);
        p.queued_bytes += r.0.len();
        p.queued.push_back(Queued {
            id,
            method,
            body: r.0.to_vec(),
            deadline,
        });
        p.admit(from, now, out, &mut self.wake);
        // If it has to wait, it is still told in time that it was not run.
        earlier(&mut self.wake, deadline);
        Ok(())
    }

    fn response(&mut self, from: PeerId, body: &[u8], out: &mut Out) -> Result<(), Violation> {
        let p = self.peers.get_mut(&from).ok_or(Violation)?;
        let mut r = Reader(body);
        let id = r.u32().ok_or(Violation)?;
        let status = r.u8().ok_or(Violation)?;
        let outcome = read_outcome(status, r.0).ok_or(Violation)?;
        if id >= p.next_out {
            return Err(Violation);
        }
        p.saw(from, body.len() + 1, out);
        if let Some(Some(pending)) = p.pending.remove(&id) {
            // Nobody listens if the caller was cancelled.
            let _ = pending.reply.send(outcome);
        }
        Ok(())
    }

    fn seen(
        &mut self,
        now: Instant,
        from: PeerId,
        body: &[u8],
        out: &mut Out,
    ) -> Result<(), Violation> {
        let p = self.peers.get_mut(&from).ok_or(Violation)?;
        let bytes = u32::from_be_bytes(body.try_into().map_err(|_| Violation)?) as usize;
        p.unseen = p.unseen.checked_sub(bytes).ok_or(Violation)?;
        p.flush(from, out);
        p.admit(from, now, out, &mut self.wake);
        Ok(())
    }

    /// End what is due and return when to look again.
    fn sweep(&mut self, now: Instant, out: &mut Out) -> Option<Instant> {
        let mut wake = None;
        for (&id_of_peer, p) in &mut self.peers {
            for waiting in p.pending.values_mut() {
                match waiting {
                    Some(w) if w.deadline <= now => {
                        if let Some(w) = waiting.take() {
                            let _ = w.reply.send(Err(CallError::Unknown));
                        }
                    }
                    Some(w) => earlier(&mut wake, w.deadline),
                    None => {}
                }
            }
            let mut over = vec![];
            p.open.retain(|&id, (deadline, fate)| {
                if *deadline <= now && fate.turn(WAITING, EXPIRED) {
                    over.push(response(id, NOT_RUN, &[]));
                    return false;
                }
                match fate.get() {
                    DROPPED_UNTAKEN => over.push(response(id, NOT_RUN, &[])),
                    DROPPED_TAKEN => over.push(response(id, DROPPED, &[])),
                    state => {
                        let mut next = now + POLL;
                        if state == WAITING {
                            next = next.min(*deadline);
                        }
                        earlier(&mut wake, next);
                        return true;
                    }
                }
                false
            });
            p.queued.retain(|q| {
                let late = q.deadline <= now;
                if late {
                    p.queued_bytes -= q.body.len();
                    over.push(response(q.id, NOT_RUN, &[]));
                } else {
                    earlier(&mut wake, q.deadline);
                }
                !late
            });
            for message in over {
                p.respond(id_of_peer, message, out);
            }
            p.admit(id_of_peer, now, out, &mut wake);
        }
        wake
    }
}
impl Part for Calls {
    fn came(&mut self, _now: Instant, peer: PeerId, agreed: &Agreed, _out: &mut Out) {
        let p = Peer {
            most: agreed.calls,
            loose: agreed.features & LOOSE_CALLS != 0,
            ..Peer::default()
        };
        self.peers.insert(peer, p);
    }
    fn receive(
        &mut self,
        now: Instant,
        from: PeerId,
        kind: u8,
        body: &[u8],
        out: &mut Out,
    ) -> Result<(), Violation> {
        match kind {
            REQUEST => self.request(now, from, body, out),
            RESPONSE => self.response(from, body, out),
            SEEN => self.seen(now, from, body, out),
            _ => Err(Violation),
        }
    }
    fn tick(&mut self, now: Instant, out: &mut Out) -> Option<Instant> {
        if self.wake.is_some_and(|at| at <= now) {
            self.wake = self.sweep(now, out);
        }
        self.wake
    }
    fn gone(&mut self, _now: Instant, peer: PeerId, _out: &mut Out) {
        let Some(p) = self.peers.remove(&peer) else {
            return;
        };
        for pending in p.pending.into_values().flatten() {
            let _ = pending.reply.send(Err(CallError::Unknown));
        }
        // Nobody could be told the answer, so do not let the application start them.
        for (_, fate) in p.open.into_values() {
            fate.turn(WAITING, EXPIRED);
        }
    }
}

#[cfg(test)]
mod tests;
