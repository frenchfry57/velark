//! Bytes of any number, in order and complete or not at all: files, pictures, saved games,
//! whatever comes out of another program. See "Pipes" in `docs/framework.md`.
//!
//! Two things keep the memory bounded. A pipe may be `PIPE_WINDOW` ahead of the application
//! that reads it, so a slow reader stops only its own pipe. And all pipes to one peer
//! together may have `Pace::window` on the way, so that the queue of the engine stays short
//! enough for a new pipe to get its turn.
//!
//! The application and the part share the buffers. What it does there it then says with
//! `Pipes::touch`. If the node has too much to do for that, the next look at all finds it.
use crate::{
    event::Event,
    handle::{Back, Handle},
    hello::{Agreed, FAR_PIPES, PIPES},
    part::{Out, Part, PeerId, Role, Violation},
    wire::{Channel, Reader},
};
use std::{
    collections::{BTreeMap, VecDeque},
    ops::Bound,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};
use tokio::sync::Notify;
use velark_native::Stats;

/// Longest label of a pipe.
pub const MAX_PIPE_LABEL: usize = 1024;

// From the side that writes.
const OPEN: u8 = 0x50;
const DATA: u8 = 0x51;
const END: u8 = 0x52;
const CUT: u8 = 0x53;
// From the side that reads. On another channel, or they would wait behind data that goes
// the same way.
const GRANT: u8 = 0x54;
const DONE: u8 = 0x55;
const STOP: u8 = 0x56;
/// How many bytes of the four kinds above have arrived since the last one of these.
const SEEN: u8 = 0x57;

/// Bytes in one message.
pub(crate) const CHUNK: usize = 16 * 1024;
/// How far a pipe may be ahead of its reader.
const PIPE_WINDOW: u64 = 640 * 1024;
/// How much is read before the writer is told.
const GRANT_EVERY: u64 = PIPE_WINDOW / 8;
/// Pipes of one peer that are known to the other side at once. The others wait.
const ACTIVE: usize = 4;
/// All pipes to one peer, with those that wait.
const MOST: usize = 64;
/// Bytes that a pipe takes from the application before it makes it wait.
const STAGED: usize = 128 * 1024;
const SEEN_EVERY: usize = 16 * 1024;
/// Small messages count as this much, because the engine limits their number too.
const LEAST: usize = 1024;
/// How often to look at pipes of which nobody said anything.
const POLL: Duration = Duration::from_millis(50);

const FIRST_WINDOW: usize = 64 * 1024;
const LEAST_WINDOW: usize = 48 * 1024;
/// `wire::channels` lets the engine hold more than this.
pub(crate) const MOST_WINDOW: usize = 640 * 1024;
/// The same from a server to a client that has `hello::FAR_PIPES`. A client holds this much for
/// each pipe that it does not read, as `PIPE_WINDOW`.
pub(crate) const FAR_WINDOW: usize = 1920 * 1024;
/// Waiting that is no reason to send less, and waiting that is.
const PROMPT: Duration = Duration::from_millis(60);
const LATE: Duration = Duration::from_millis(150);
/// Neither counts what repairs of lost packets take, which is some round trips of the path.
/// They hold up all that comes after, and sending less would not make them faster.
const REPAIRS: u32 = 3;
/// The way may get longer, so the shortest time is forgotten after one to two of these.
const REMEMBER: Duration = Duration::from_secs(20);

const _: () = assert!(LEAST_WINDOW >= SEEN_EVERY + CHUNK + 5);

/// Why a pipe could not be opened or ended early.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum PipeError {
    /// There is no session with this peer. Nothing was sent.
    NotConnected,
    /// The peer has a version that does not know pipes. Nothing was sent.
    Unsupported,
    /// As many pipes to this peer as there may be.
    /// Nothing was sent.
    TooMany,
    /// The label is longer than [`MAX_PIPE_LABEL`]. Nothing was sent.
    TooLong,
    /// The reader refused it with this code, or let go of it, which is code 0.
    Stopped(u16),
    /// The writer let go of it before the end.
    Cut,
    /// More came than `read_to_end` was to take.
    TooLarge,
    /// The session or the node ended. A writer does not know how much was read.
    Lost,
}
impl std::fmt::Display for PipeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotConnected => f.write_str("there is no session"),
            Self::Unsupported => f.write_str("the peer does not know pipes"),
            Self::TooMany => f.write_str("too many pipes"),
            Self::TooLong => f.write_str("the label is too long"),
            Self::Stopped(code) => write!(f, "the reader stopped it with code {code}"),
            Self::Cut => f.write_str("the writer let go of it before the end"),
            Self::TooLarge => f.write_str("more came than was wanted"),
            Self::Lost => f.write_str("the session ended"),
        }
    }
}
impl std::error::Error for PipeError {}

/// A buffer that the application and the part share. `changed` wakes the application.
#[derive(Default)]
struct Shared<T> {
    state: Mutex<T>,
    changed: Notify,
    /// The part let go of it. Wakes all who wait, as an offer may have clones.
    over: Notify,
}
impl<T> Shared<T> {
    fn lock(&self) -> MutexGuard<'_, T> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[derive(Default)]
struct Writing {
    staged: VecDeque<u8>,
    /// Nothing more will be staged, and all of it counts.
    finished: bool,
    /// The application let go of it before that.
    dropped: bool,
    outcome: Option<Result<(), PipeError>>,
}
#[derive(Default)]
struct Reading {
    chunks: VecDeque<Vec<u8>>,
    /// Bytes that the application has taken.
    read: u64,
    /// The application has accepted the pipe.
    taken: bool,
    /// All that there will be is here.
    ended: bool,
    failed: Option<PipeError>,
    /// The application wants no more of it, and why.
    stopped: Option<u16>,
}
impl Reading {
    fn complete(&self) -> bool {
        self.taken && self.ended && self.chunks.is_empty()
    }
}

/// The end of a pipe that takes bytes. Dropping it without `finish` tells the reader that
/// the rest will not come.
pub struct PipeWriter {
    shared: Arc<Shared<Writing>>,
    peer: PeerId,
    handle: Handle,
}
impl std::fmt::Debug for PipeWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PipeWriter")
            .field("peer", &self.peer)
            .finish_non_exhaustive()
    }
}
impl PipeWriter {
    /// Returns once all of `bytes` is on its way or close to it, so it waits while the
    /// network or the reader is slower. If it is cancelled, a part may have been sent.
    pub async fn write(&mut self, mut bytes: &[u8]) -> Result<(), PipeError> {
        loop {
            {
                let mut s = self.shared.lock();
                if let Some(outcome) = s.outcome {
                    return Err(outcome.err().unwrap_or(PipeError::Lost));
                }
                let (now, later) = bytes.split_at(bytes.len().min(STAGED - s.staged.len()));
                s.staged.extend(now);
                bytes = later;
            }
            self.touch().await?;
            if bytes.is_empty() {
                return Ok(());
            }
            self.shared.changed.notified().await;
        }
    }
    /// As much of the beginning of `bytes` as there is room for right now, and how much that
    /// was. Never waits, for programs with a loop of their own. After less than all of it, wait
    /// for `writable`.
    pub fn try_write(&mut self, bytes: &[u8]) -> Result<usize, PipeError> {
        let mut s = self.shared.lock();
        if let Some(outcome) = s.outcome {
            return Err(outcome.err().unwrap_or(PipeError::Lost));
        }
        let taken = bytes.len().min(STAGED - s.staged.len());
        s.staged.extend(&bytes[..taken]);
        drop(s);
        nudge(&self.handle, self.peer);
        Ok(taken)
    }
    /// Waits until there is room for 64 KiB. Cancelling it loses nothing.
    pub async fn writable(&mut self) -> Result<(), PipeError> {
        loop {
            {
                let s = self.shared.lock();
                if let Some(outcome) = s.outcome {
                    return Err(outcome.err().unwrap_or(PipeError::Lost));
                }
                if s.staged.len() <= STAGED / 2 {
                    return Ok(());
                }
            }
            self.shared.changed.notified().await;
        }
    }
    /// Waits until the pipe takes no more, and says why. So a program that has nothing to write
    /// at the moment also hears of it. Cancelling it loses nothing.
    pub async fn stopped(&mut self) -> PipeError {
        loop {
            if let Some(outcome) = self.shared.lock().outcome {
                return outcome.err().unwrap_or(PipeError::Lost);
            }
            self.shared.changed.notified().await;
        }
    }
    /// No more will come. Returns once the application at the other end has read all of it,
    /// so `Ok` means that nothing is missing there. Cancelling this does not stop the pipe.
    pub async fn finish(self) -> Result<(), PipeError> {
        self.shared.lock().finished = true;
        self.touch().await?;
        loop {
            if let Some(outcome) = self.shared.lock().outcome {
                return outcome;
            }
            self.shared.changed.notified().await;
        }
    }
    async fn touch(&self) -> Result<(), PipeError> {
        let peer = self.peer;
        let told = self.handle.with(move |p, _, _| p.pipes.touch(peer));
        told.await.map_err(|_| PipeError::Lost)
    }
}
impl Drop for PipeWriter {
    fn drop(&mut self) {
        let mut s = self.shared.lock();
        if !s.finished {
            s.dropped = true;
            s.staged = VecDeque::new();
        }
        drop(s);
        nudge(&self.handle, self.peer);
    }
}

/// Never waits. The next look at all pipes finds what this could not say.
/// Not to be called with a pipe locked.
fn nudge(handle: &Handle, peer: PeerId) {
    let _ = handle.try_with(move |p, _, _| p.pipes.touch(peer));
}

/// A peer has opened a pipe to us. Its first bytes may be here already. Dropping this, and
/// all its clones, refuses it with code 0.
#[derive(Clone)]
pub struct PipeOffer {
    inner: Arc<Offered>,
    back: Back,
}
struct Offered {
    peer: PeerId,
    label: Vec<u8>,
    shared: Arc<Shared<Reading>>,
}
impl Drop for Offered {
    fn drop(&mut self) {
        let mut s = self.shared.lock();
        if !s.taken && s.stopped.is_none() {
            s.stopped = Some(0);
        }
    }
}
impl PartialEq for PipeOffer {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }
}
impl Eq for PipeOffer {}
impl std::fmt::Debug for PipeOffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PipeOffer")
            .field("peer", &self.inner.peer)
            .field("label", &self.inner.label)
            .finish()
    }
}
impl PipeOffer {
    /// Who wants to send.
    pub fn peer(&self) -> PeerId {
        self.inner.peer
    }
    /// What the peer said that this is. The kit gives it no meaning.
    pub fn label(&self) -> &[u8] {
        &self.inner.label
    }
    /// `None` if this was answered before, through a clone.
    pub fn accept(self) -> Option<PipeReader> {
        let handle = self.back.0.clone()?;
        let mut s = self.inner.shared.lock();
        if s.taken || s.stopped.is_some() {
            return None;
        }
        s.taken = true;
        drop(s);
        // An empty pipe is complete with this.
        nudge(&handle, self.inner.peer);
        Some(PipeReader {
            shared: self.inner.shared.clone(),
            peer: self.inner.peer,
            told: 0,
            handle,
        })
    }
    /// The writer gets `PipeError::Stopped` with this code.
    pub fn refuse(self, code: u16) {
        let mut s = self.inner.shared.lock();
        if !s.taken && s.stopped.is_none() {
            s.stopped = Some(code);
        }
        drop(s);
        if let Some(handle) = &self.back.0 {
            nudge(handle, self.inner.peer);
        }
    }
    /// Waits until the writer took this back or the session ended, and says which. Accepting it
    /// then gives no bytes any more. For a program that keeps offers while it decides: the peer may make
    /// and take back any number of them. Cancelling it loses nothing.
    pub async fn withdrawn(&self) -> PipeError {
        loop {
            // Made before the look, so that it hears of what happens after that.
            let over = self.inner.shared.over.notified();
            if let Some(error) = self.inner.shared.lock().failed {
                return error;
            }
            over.await;
        }
    }
    pub(crate) fn attach(&mut self, handle: &Handle) {
        self.back = Back(Some(handle.clone()));
    }
}

/// The end of a pipe that gives bytes. Dropping it before the end tells the writer to stop.
pub struct PipeReader {
    shared: Arc<Shared<Reading>>,
    peer: PeerId,
    /// Bytes read when the part was last told.
    told: u64,
    handle: Handle,
}
impl std::fmt::Debug for PipeReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PipeReader")
            .field("peer", &self.peer)
            .finish_non_exhaustive()
    }
}
impl PipeReader {
    /// The next bytes, never none of them, or `None` after the last. How they are divided
    /// has nothing to do with how they were written. The writer is held up while this is
    /// not called. Cancelling it loses nothing.
    pub async fn read(&mut self) -> Result<Option<Vec<u8>>, PipeError> {
        loop {
            {
                let mut s = self.shared.lock();
                if let Some(chunk) = s.chunks.pop_front() {
                    s.read += chunk.len() as u64;
                    let tell = s.complete() || s.read - self.told >= GRANT_EVERY;
                    if tell {
                        self.told = s.read;
                    }
                    // The part looks at this pipe at once, on this thread if it can.
                    drop(s);
                    if tell {
                        nudge(&self.handle, self.peer);
                    }
                    return Ok(Some(chunk));
                }
                if s.ended {
                    return Ok(None);
                }
                if let Some(error) = s.failed {
                    return Err(error);
                }
            }
            self.shared.changed.notified().await;
        }
    }
    /// All of it, if that is no more than `most` bytes. Else the writer is stopped.
    pub async fn read_to_end(mut self, most: usize) -> Result<Vec<u8>, PipeError> {
        let mut all = vec![];
        while let Some(chunk) = self.read().await? {
            if all.len() + chunk.len() > most {
                return Err(PipeError::TooLarge);
            }
            all.extend(chunk);
        }
        Ok(all)
    }
    /// The writer gets `PipeError::Stopped` with this code.
    pub fn stop(self, code: u16) {
        self.shared.lock().stopped = Some(code);
    }
}
impl Drop for PipeReader {
    fn drop(&mut self) {
        let mut s = self.shared.lock();
        s.stopped.get_or_insert(0);
        if !s.complete() {
            s.chunks = VecDeque::new();
        }
        drop(s);
        nudge(&self.handle, self.peer);
    }
}

/// Open a pipe. `peer` is `None` for the server of a client.
pub(crate) fn open(
    handle: Handle,
    peer: Option<PeerId>,
    label: &[u8],
) -> impl Future<Output = Result<PipeWriter, PipeError>> + Send + 'static + use<> {
    let label = (label.len() <= MAX_PIPE_LABEL).then(|| label.to_vec());
    async move {
        let label = label.ok_or(PipeError::TooLong)?;
        let back = handle.clone();
        // Made in there, so that it is dropped, and the pipe with it, if nobody waits.
        let opened = handle.with(move |p, _, _| p.pipes.open(peer, label, back));
        opened.await.map_err(|_| PipeError::NotConnected)?
    }
}

/// How much may be on the way to one peer: as long as it arrives promptly, more.
struct Pace {
    window: usize,
    most: usize,
    shortest: Duration,
    /// The shortest since `since`, to replace the other one with.
    recent: Duration,
    since: Option<Instant>,
    /// Judged again once this much has arrived, so that each change shows.
    next: u64,
    /// Whether to double, until the line is full for the first time.
    starting: bool,
    /// Time that repairs may take.
    repairs: Duration,
}
impl Default for Pace {
    fn default() -> Self {
        Self {
            window: FIRST_WINDOW,
            most: MOST_WINDOW,
            shortest: Duration::MAX,
            recent: Duration::MAX,
            since: None,
            next: 0,
            starting: true,
            repairs: Duration::ZERO,
        }
    }
}
impl Pace {
    /// Something took this long. `seen` of the `sent` bytes have arrived.
    fn arrived(&mut self, now: Instant, took: Duration, seen: u64, sent: u64) {
        let since = *self.since.get_or_insert(now);
        self.recent = self.recent.min(took);
        self.shortest = self.shortest.min(took);
        if now.saturating_duration_since(since) >= REMEMBER {
            self.shortest = std::mem::replace(&mut self.recent, took);
            self.since = Some(now);
        }
        if seen < self.next {
            return;
        }
        let extra = took.saturating_sub(self.shortest + self.repairs);
        self.starting &= extra < PROMPT;
        if extra > LATE {
            self.window = (self.window / 2).max(LEAST_WINDOW);
        } else if extra < PROMPT {
            let step = match self.starting {
                true => self.window,
                false => (CHUNK / 2).max(self.window / 16),
            };
            self.window = (self.window + step).min(self.most);
        }
        self.next = sent + 1;
    }
}

/// A pipe that we write.
struct Outgoing {
    shared: Arc<Shared<Writing>>,
    /// Until the peer knows of it.
    label: Option<Vec<u8>>,
    sent: u64,
    /// How far we may send.
    granted: u64,
    ended: bool,
}
impl Outgoing {
    /// The next message, and whether it is the last word about this pipe.
    fn step(&mut self, id: u32, may_open: bool) -> Option<(Vec<u8>, bool)> {
        let head = |kind: u8, more: usize| {
            let mut message = Vec::with_capacity(5 + more);
            message.push(kind);
            message.extend(id.to_be_bytes());
            message
        };
        if self.label.is_some() {
            let label = self.label.take_if(|_| may_open)?;
            let mut message = head(OPEN, label.len());
            message.extend(label);
            return Some((message, false));
        }
        let mut s = self.shared.lock();
        if s.dropped {
            return Some((head(CUT, 0), true));
        }
        let room = usize::try_from(self.granted - self.sent).unwrap_or(CHUNK);
        let take = s.staged.len().min(CHUNK).min(room);
        if take > 0 {
            let mut message = head(DATA, take);
            let (a, b) = s.staged.as_slices();
            let first = take.min(a.len());
            message.extend_from_slice(&a[..first]);
            message.extend_from_slice(&b[..take - first]);
            s.staged.drain(..take);
            self.sent += take as u64;
            drop(s);
            self.shared.changed.notify_one();
            return Some((message, false));
        }
        if s.finished && s.staged.is_empty() && !self.ended {
            self.ended = true;
            return Some((head(END, 0), false));
        }
        None
    }
    fn end(self, outcome: Result<(), PipeError>) {
        self.shared.lock().outcome = Some(outcome);
    }
}
impl Drop for Outgoing {
    /// Whatever ends it, also the end of the node, the application hears of it.
    fn drop(&mut self) {
        let mut s = self.shared.lock();
        s.outcome.get_or_insert(Err(PipeError::Lost));
        s.staged = VecDeque::new();
        drop(s);
        self.shared.changed.notify_one();
    }
}

/// A pipe that we read.
struct Incoming {
    shared: Arc<Shared<Reading>>,
    arrived: u64,
    granted: u64,
}
impl Incoming {
    fn fail(self, error: PipeError) {
        let mut s = self.shared.lock();
        s.failed = Some(error);
        s.chunks = VecDeque::new();
    }
}
impl Drop for Incoming {
    fn drop(&mut self) {
        let mut s = self.shared.lock();
        if !s.taken {
            // Nothing stays of what the application has not even seen.
            s.chunks = VecDeque::new();
            s.ended = false;
        }
        s.failed.get_or_insert(PipeError::Lost);
        drop(s);
        self.shared.changed.notify_one();
        self.shared.over.notify_waiters();
    }
}

/// How far a pipe may be ahead of its reader.
fn ahead(far: bool) -> u64 {
    match far {
        true => FAR_WINDOW as u64,
        false => PIPE_WINDOW,
    }
}

/// Something on the way.
struct Flying {
    /// Where it ends among all that was sent, as the peer counts it.
    upto: u64,
    at: Instant,
    bytes: usize,
}

#[derive(Default)]
struct Peer {
    able: bool,
    /// Whether `FAR_WINDOW` holds for our pipes, and for those of the peer.
    far_out: bool,
    far_in: bool,
    out: BTreeMap<u32, Outgoing>,
    /// Pipes of `out` that the peer knows of.
    known: usize,
    next_out: u32,
    /// Whose turn it was last.
    turn: u32,
    flying: VecDeque<Flying>,
    flying_bytes: usize,
    sent: u64,
    seen: u64,
    pace: Pace,
    r#in: BTreeMap<u32, Incoming>,
    next_in: u64,
    /// Bytes that we saw and have not yet told the peer.
    owed: usize,
    touched: bool,
}
impl Peer {
    /// Send what may be sent, one message of each pipe in turn.
    fn pump(&mut self, to: PeerId, now: Instant, out: &mut Out) {
        // Of a pipe that the peer never heard of there is nothing to say.
        self.out
            .retain(|_, p| p.label.is_none() || !p.shared.lock().dropped);
        while (self.sent - self.seen) as usize + CHUNK + 5 <= self.pace.window {
            let after = (Bound::Excluded(self.turn), Bound::Unbounded);
            let ids = (self.out.range(after)).chain(self.out.range(..=self.turn));
            let ids: Vec<u32> = ids.map(|(&id, _)| id).collect();
            // Ids only rise on the wire, so the oldest is told first.
            let first = (self.out.iter()).find_map(|(&id, p)| p.label.is_some().then_some(id));
            let next = ids.into_iter().find_map(|id| {
                let may_open = self.known < ACTIVE && first == Some(id);
                let p = self.out.get_mut(&id)?;
                let opens = p.label.is_some();
                let (message, last) = p.step(id, may_open)?;
                self.known += usize::from(opens);
                Some((id, message, last))
            });
            let Some((id, message, last)) = next else {
                break;
            };
            self.turn = id;
            if last {
                self.forget(id);
            }
            self.sent += message.len().max(LEAST) as u64;
            self.flying_bytes += message.len();
            self.flying.push_back(Flying {
                upto: self.sent,
                at: now,
                bytes: message.len(),
            });
            out.send(to, Channel::Pipes, message);
        }
    }
    fn forget(&mut self, id: u32) -> Option<Outgoing> {
        let gone = self.out.remove(&id)?;
        self.known -= usize::from(gone.label.is_none());
        Some(gone)
    }
    /// Say what the application has done with the pipes that it reads.
    fn answer(&mut self, to: PeerId, out: &mut Out) {
        let ahead = ahead(self.far_in);
        self.r#in.retain(|id, p| {
            let s = p.shared.lock();
            let mut message = vec![GRANT];
            message.extend(id.to_be_bytes());
            if s.complete() {
                message[0] = DONE;
            } else if let Some(code) = s.stopped {
                message[0] = STOP;
                message.extend(code.to_be_bytes());
            } else {
                let upto = s.read + ahead;
                if upto - p.granted < GRANT_EVERY {
                    return true;
                }
                p.granted = upto;
                message.extend(upto.to_be_bytes());
            }
            let stays = message[0] == GRANT;
            drop(s);
            out.send(to, Channel::Calls, message);
            stays
        });
    }
    fn saw(&mut self, to: PeerId, bytes: usize, out: &mut Out) {
        self.owed += bytes.max(LEAST);
        if self.owed >= SEEN_EVERY {
            let mut message = vec![SEEN];
            message.extend((self.owed as u32).to_be_bytes());
            out.send(to, Channel::Calls, message);
            self.owed = 0;
        }
    }
    fn seen(&mut self, now: Instant, bytes: u32) -> Result<(), Violation> {
        // Taken over only if it can be true: the session is looked at once more before it ends.
        let seen = self.seen + u64::from(bytes);
        if seen > self.sent {
            return Err(Violation);
        }
        self.seen = seen;
        let mut at = None;
        while let Some(f) = self.flying.front()
            && f.upto <= self.seen
        {
            at = Some(f.at);
            self.flying_bytes -= f.bytes;
            self.flying.pop_front();
        }
        if let Some(at) = at {
            let took = now.saturating_duration_since(at);
            self.pace.arrived(now, took, self.seen, self.sent);
        }
        Ok(())
    }
    /// What the writer of a pipe to us says.
    fn hear(
        &mut self,
        from: PeerId,
        kind: u8,
        id: u32,
        body: &[u8],
        out: &mut Out,
    ) -> Result<(), Violation> {
        if kind == OPEN {
            let fresh = u64::from(id) >= self.next_in;
            if !fresh || self.r#in.len() >= ACTIVE || body.len() > MAX_PIPE_LABEL {
                return Err(Violation);
            }
            self.next_in = u64::from(id) + 1;
            let shared = Arc::<Shared<Reading>>::default();
            let pipe = Incoming {
                shared: shared.clone(),
                arrived: 0,
                granted: ahead(self.far_in),
            };
            self.r#in.insert(id, pipe);
            let inner = Arc::new(Offered {
                peer: from,
                label: body.to_vec(),
                shared,
            });
            let back = Back::default();
            out.event(Event::Pipe(PipeOffer { inner, back }));
            return Ok(());
        }
        if u64::from(id) >= self.next_in {
            return Err(Violation);
        }
        // One that we stopped, while this was on its way.
        let Some(p) = self.r#in.get_mut(&id) else {
            return Ok(());
        };
        let mut s = p.shared.lock();
        if s.ended {
            // Nothing follows the end.
            return Err(Violation);
        }
        match kind {
            DATA => {
                p.arrived += body.len() as u64;
                if body.is_empty() || body.len() > CHUNK || p.arrived > p.granted {
                    return Err(Violation);
                }
                if s.stopped.is_none() {
                    // Joined, or a writer of single bytes would make us keep a block for each,
                    // forty times the window in all.
                    match s.chunks.back_mut() {
                        Some(last) if last.len() + body.len() <= CHUNK => {
                            last.extend_from_slice(body);
                        }
                        _ => s.chunks.push_back(body.to_vec()),
                    }
                }
            }
            END if body.is_empty() => s.ended = true,
            CUT if body.is_empty() => {
                drop(s);
                if let Some(p) = self.r#in.remove(&id) {
                    p.fail(PipeError::Cut);
                }
                return Ok(());
            }
            _ => return Err(Violation),
        }
        drop(s);
        p.shared.changed.notify_one();
        Ok(())
    }
    /// What the reader of a pipe of ours says.
    fn told(&mut self, kind: u8, id: u32, body: &[u8]) -> Result<(), Violation> {
        if id >= self.next_out {
            return Err(Violation);
        }
        // One that we have cut, while this was on its way.
        let Some(p) = self.out.get_mut(&id) else {
            return Ok(());
        };
        let outcome = match kind {
            // Also one that never went out.
            _ if p.label.is_some() => return Err(Violation),
            GRANT => {
                let upto = u64::from_be_bytes(body.try_into().map_err(|_| Violation)?);
                if upto > p.sent + ahead(self.far_out) {
                    return Err(Violation);
                }
                p.granted = p.granted.max(upto);
                return Ok(());
            }
            DONE if p.ended && body.is_empty() => Ok(()),
            STOP => {
                let code = u16::from_be_bytes(body.try_into().map_err(|_| Violation)?);
                Err(PipeError::Stopped(code))
            }
            _ => return Err(Violation),
        };
        if let Some(p) = self.forget(id) {
            p.end(outcome);
        }
        Ok(())
    }
}

pub(crate) struct Pipes {
    role: Role,
    peers: BTreeMap<PeerId, Peer>,
    /// Whether one of them is touched.
    touched: bool,
    /// When to look at all of them.
    poll: Option<Instant>,
}
impl Pipes {
    pub fn new(role: Role) -> Self {
        Self {
            role,
            peers: BTreeMap::new(),
            touched: false,
            poll: None,
        }
    }
    /// The application did something with a pipe of this peer. The next tick, which comes
    /// at once, sees to it.
    pub fn touch(&mut self, peer: PeerId) {
        if let Some(p) = self.peers.get_mut(&peer) {
            p.touched = true;
            self.touched = true;
        }
    }
    fn open(
        &mut self,
        peer: Option<PeerId>,
        label: Vec<u8>,
        handle: Handle,
    ) -> Result<PipeWriter, PipeError> {
        let only = (self.role == Role::Client)
            .then(|| self.peers.keys().next().copied())
            .flatten();
        let peer = peer.or(only).ok_or(PipeError::NotConnected)?;
        let p = self.peers.get_mut(&peer).ok_or(PipeError::NotConnected)?;
        if !p.able {
            return Err(PipeError::Unsupported);
        }
        if p.out.len() >= MOST || p.next_out == u32::MAX {
            return Err(PipeError::TooMany);
        }
        let shared = Arc::<Shared<Writing>>::default();
        let pipe = Outgoing {
            shared: shared.clone(),
            label: Some(label),
            sent: 0,
            granted: ahead(p.far_out),
            ended: false,
        };
        p.out.insert(p.next_out, pipe);
        p.next_out += 1;
        self.touch(peer);
        Ok(PipeWriter {
            shared,
            peer,
            handle,
        })
    }
    /// What the engine knows of the path to a peer.
    pub fn measured(&mut self, peer: PeerId, stats: &Stats) {
        if let Some(p) = self.peers.get_mut(&peer) {
            p.pace.repairs = stats.min_rtt.unwrap_or_default() * REPAIRS;
        }
    }
    /// Bytes that the engine may still hold for the one peer of a client.
    pub fn on_the_way(&self) -> usize {
        self.peers.values().map(|p| p.flying_bytes).sum()
    }
}
impl Part for Pipes {
    fn came(&mut self, _now: Instant, peer: PeerId, agreed: &Agreed, _out: &mut Out) {
        let able = agreed.features & PIPES != 0;
        let far = agreed.features & FAR_PIPES != 0;
        let mut p = Peer {
            able,
            far_out: far && self.role == Role::Server,
            far_in: far && self.role == Role::Client,
            ..Peer::default()
        };
        if p.far_out {
            p.pace.most = FAR_WINDOW;
        }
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
        let p = self.peers.get_mut(&from).ok_or(Violation)?;
        let mut r = Reader(body);
        let first = r.u32().ok_or(Violation)?;
        match kind {
            OPEN | DATA | END | CUT => {
                p.hear(from, kind, first, r.0, out)?;
                p.saw(from, body.len() + 1, out);
                // Somebody has to look whether the application lets go of it.
                self.poll.get_or_insert(now + POLL);
            }
            SEEN if r.0.is_empty() => {
                p.seen(now, first)?;
                p.pump(from, now, out);
            }
            GRANT | DONE | STOP => {
                p.told(kind, first, r.0)?;
                p.pump(from, now, out);
            }
            _ => return Err(Violation),
        }
        Ok(())
    }
    fn tick(&mut self, now: Instant, out: &mut Out) -> Option<Instant> {
        let all = self.poll.is_some_and(|at| at <= now);
        if all || std::mem::take(&mut self.touched) {
            for (&peer, p) in &mut self.peers {
                if std::mem::take(&mut p.touched) || all {
                    p.answer(peer, out);
                    p.pump(peer, now, out);
                }
            }
            let busy = |p: &Peer| !p.out.is_empty() || !p.r#in.is_empty();
            let next = self.poll.filter(|_| !all).unwrap_or(now + POLL);
            self.poll = self.peers.values().any(busy).then_some(next);
        }
        self.poll
    }
    fn gone(&mut self, _now: Instant, peer: PeerId, _out: &mut Out) {
        self.peers.remove(&peer);
    }
}

#[cfg(test)]
mod tests;
