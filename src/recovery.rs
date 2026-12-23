//! Bounded reconnection with explicit application resynchronization.
//!
//! A replacement session is a new authenticated connection. It inherits no
//! sequence numbers, queued packets, readers or commands. The client sends a
//! snapshot, the host answers with its own, and only then does either side get a
//! [Session](crate::recovery::Session). See `docs/recovery.md` for the exchange and its limits.
use crate::{
    control::{ControlPolicy, MAX_RECORD, StreamLimits, Writer},
    queue::{Admission, Pacer, Pending, Policy, Queue},
    session::{Receiver, Sender, Tick},
    tls::Error,
    transport::{self, Client, SessionRejected},
};
use quinn::{Connection, ConnectionError, VarInt, rustls::pki_types::CertificateDer};
use std::{
    collections::HashMap,
    hash::{BuildHasher, Hasher},
    net::SocketAddr,
    num::{NonZeroU32, NonZeroUsize},
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};
use tokio::time::Instant;

const ENDED: VarInt = VarInt::from_u32(0);
const RESYNC_FAILED: VarInt = VarInt::from_u32(2);
const SUPERSEDED: VarInt = VarInt::from_u32(3);
const BUSY: VarInt = VarInt::from_u32(4);

/// Whether a lost connection is worth replacing.
///
/// Identity, protocol and authorization failures are final, as is losing the
/// session to a newer one from the same identity. Local closes are deliberate.
pub fn is_transient(reason: &ConnectionError) -> bool {
    let crypto = |code: quinn::TransportErrorCode| (0x100..0x200).contains(&u64::from(code));
    match reason {
        ConnectionError::TimedOut | ConnectionError::Reset | ConnectionError::CidsExhausted => true,
        ConnectionError::ConnectionClosed(close) => !crypto(close.error_code),
        ConnectionError::TransportError(error) => !crypto(error.code),
        ConnectionError::ApplicationClosed(close) => ![
            transport::CLOSE_REJECTED,
            transport::CLOSE_REVOKED,
            RESYNC_FAILED,
            SUPERSEDED,
        ]
        .contains(&close.error_code),
        ConnectionError::VersionMismatch | ConnectionError::LocallyClosed => false,
    }
}

/// Limits for replacing one connection. Every field must be nonzero.
#[derive(Clone, Copy, Debug)]
pub struct Backoff {
    /// Attempts allowed until a session survives for `stable_after`.
    pub attempts: NonZeroU32,
    /// Upper bound of the delay before the second attempt. It doubles from there.
    pub first_delay: Duration,
    /// Ceiling on any single delay.
    pub max_delay: Duration,
    /// Budget for one handshake and snapshot exchange.
    pub attempt_timeout: Duration,
    /// Budget for one call to [Supervisor::establish], including delays.
    pub total_timeout: Duration,
    /// A session replaced sooner than this keeps consuming the same attempts.
    pub stable_after: Duration,
}
impl Default for Backoff {
    fn default() -> Self {
        Self {
            attempts: NonZeroU32::new(8).expect("positive default"),
            first_delay: Duration::from_millis(100),
            max_delay: Duration::from_secs(5),
            attempt_timeout: Duration::from_secs(5),
            total_timeout: Duration::from_secs(30),
            stable_after: Duration::from_secs(10),
        }
    }
}
impl Backoff {
    fn valid(&self) -> bool {
        !self.first_delay.is_zero()
            && self.max_delay >= self.first_delay
            && !self.attempt_timeout.is_zero()
            && !self.total_timeout.is_zero()
            && !self.stable_after.is_zero()
    }

    /// Between half and all of the exponential delay, so peers that lost the
    /// same host do not return in step. `random` need not be secret.
    fn delay(&self, failures: u32, random: u64) -> Duration {
        let doublings = failures.saturating_sub(1).min(31);
        let ceiling = self
            .first_delay
            .saturating_mul(1 << doublings)
            .min(self.max_delay);
        let half = ceiling / 2;
        half + (ceiling - half).mul_f64((random >> 11) as f64 / (1u64 << 53) as f64)
    }
}

fn jitter() -> u64 {
    std::hash::RandomState::new().build_hasher().finish()
}

/// Why no replacement session was established.
#[derive(Debug)]
pub enum Failure {
    /// Trust, authorization or protocol failure. Retrying cannot fix it.
    Rejected(Error),
    /// The attempt budget is spent. Call [Supervisor::reset] to authorize more.
    Exhausted { last: Option<Error> },
    /// The total time budget elapsed.
    Deadline { last: Option<Error> },
}
impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (text, cause) = match self {
            Self::Rejected(e) => ("session refused", Some(e)),
            Self::Exhausted { last } => ("reconnect attempts exhausted", last.as_ref()),
            Self::Deadline { last } => ("reconnect deadline elapsed", last.as_ref()),
        };
        match cause {
            Some(cause) => write!(f, "{text}: {cause}"),
            None => f.write_str(text),
        }
    }
}
impl std::error::Error for Failure {}

enum Attempt {
    Transient(Error),
    Final(Error),
}

/// One resynchronized connection. Dropping it closes the connection and
/// abandons unacknowledged data.
pub struct Session {
    conn: Connection,
    generation: u64,
    split: bool,
}
impl Session {
    fn new(conn: Connection, generation: u64) -> Self {
        Self {
            conn,
            generation,
            split: false,
        }
    }

    /// Increases with every connection attempt seen by this supervisor or host.
    /// It is local and never sent to the peer.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// For control streams and statistics. Create datagram halves with
    /// [Session::split] so this connection has a single sequence history.
    pub fn connection(&self) -> &Connection {
        &self.conn
    }

    /// Take the datagram halves with fresh sequence state and an empty queue.
    /// Returns None after the first call.
    pub fn split(&mut self, slots: usize, bytes: usize) -> Option<(Outbox, Receiver)> {
        if std::mem::replace(&mut self.split, true) {
            return None;
        }
        let (sender, receiver) = crate::session::split(self.conn.clone());
        let queue = Queue::new(slots, bytes);
        Some((Outbox { sender, queue }, receiver))
    }

    /// A handle for tasks that change state on behalf of this session.
    pub fn fence(&self) -> Fence {
        Fence(self.conn.clone())
    }

    /// Wait for the connection to end. Pass the reason to [is_transient].
    pub async fn closed(&self) -> ConnectionError {
        self.conn.closed().await
    }
}
impl Drop for Session {
    fn drop(&mut self) {
        self.conn.close(ENDED, b"session ended");
    }
}

/// Reports whether a session may still act.
///
/// A record can be read just before its session is replaced. Take the lock that
/// guards application state, check the fence, then apply. Build the snapshot
/// passed to [Returning::resume] under the same lock.
#[derive(Clone)]
pub struct Fence(Connection);
impl Fence {
    pub fn is_live(&self) -> bool {
        self.0.close_reason().is_none()
    }
}

/// A send queue that cannot outlive or change its connection.
pub struct Outbox {
    sender: Sender,
    queue: Queue,
}
impl Outbox {
    pub fn push(&mut self, item: Pending, now: std::time::Instant) -> Admission {
        self.queue.push(item, now)
    }

    /// Inspect, configure or cancel queued work.
    /// Sending from this queue elsewhere bypasses the session binding.
    pub fn queue(&mut self) -> &mut Queue {
        &mut self.queue
    }

    /// Unqueued sends share the same sequence history.
    pub fn sender(&mut self) -> &mut Sender {
        &mut self.sender
    }

    /// See [Sender::flush].
    pub async fn flush(
        &mut self,
        policy: Policy,
        pacer: &mut Pacer,
        limit: usize,
    ) -> Result<Tick, quinn::SendDatagramError> {
        self.sender
            .flush(&mut self.queue, policy, pacer, limit)
            .await
    }
}

/// Send exactly one record on a fresh stream.
async fn offer(conn: &Connection, channel: u8, snapshot: &[u8]) -> Result<(), Error> {
    let mut writer = Writer::open(conn, channel).await?;
    writer.send(snapshot).await?;
    writer.finish()
}

/// Accept exactly one record on the first stream.
async fn collect(
    conn: &Connection,
    channel: u8,
    limit: usize,
    deadline: Instant,
) -> Result<Vec<u8>, Error> {
    let mut policy = ControlPolicy::default();
    policy.allow(
        channel,
        StreamLimits::new(limit, limit, 1).ok_or("invalid snapshot limit")?,
    );
    let mut reader = policy.accept_until(conn, deadline).await?;
    let state = reader
        .recv_until(deadline)
        .await?
        .ok_or("missing snapshot")?;
    if reader.recv_until(deadline).await?.is_some() {
        return Err("unexpected record after snapshot".into());
    }
    Ok(state)
}

/// Connects a pinned client and replaces its session after a loss.
pub struct Supervisor {
    client: Client,
    addr: SocketAddr,
    name: String,
    channel: u8,
    snapshot_limit: usize,
    backoff: Backoff,
    spent: u32,
    generation: u64,
    current: Option<(Connection, Instant)>,
}
impl Supervisor {
    /// `channel` labels the snapshot streams and must match the host.
    /// `snapshot_limit` caps the host's reply. Unpinned clients are refused.
    pub fn new(
        client: Client,
        addr: SocketAddr,
        name: impl Into<String>,
        channel: u8,
        snapshot_limit: usize,
        backoff: Backoff,
    ) -> Result<Self, Error> {
        if !client.is_pinned() {
            return Err("recovery requires a pinned client".into());
        }
        if !backoff.valid() || snapshot_limit > MAX_RECORD {
            return Err("invalid recovery limits".into());
        }
        Ok(Self {
            client,
            addr,
            name: name.into(),
            channel,
            snapshot_limit,
            backoff,
            spent: 0,
            generation: 0,
            current: None,
        })
    }

    /// Authorize a full set of attempts, for example after a user asks to retry.
    pub fn reset(&mut self) {
        self.spent = 0;
    }

    /// Close any current session, then connect and exchange snapshots.
    ///
    /// `snapshot` runs once per completed handshake so a retry never sends old
    /// state. The host's reply is returned with the session. Apply it before
    /// resuming input. Dropping the future cancels the attempt, which stays spent.
    pub async fn establish(
        &mut self,
        mut snapshot: impl FnMut() -> Vec<u8>,
    ) -> Result<(Session, Vec<u8>), Failure> {
        if let Some((old, since)) = self.current.take() {
            old.close(ENDED, b"session replaced");
            if since.elapsed() >= self.backoff.stable_after {
                self.spent = 0;
            }
        }
        let start = Instant::now();
        let deadline = start.checked_add(self.backoff.total_timeout);
        let deadline = deadline.unwrap_or(start + Duration::from_secs(86400));
        let mut last = None;
        while self.spent < self.backoff.attempts.get() {
            if self.spent > 0 {
                let wake = Instant::now() + self.backoff.delay(self.spent, jitter());
                if wake >= deadline {
                    return Err(Failure::Deadline { last });
                }
                tokio::time::sleep_until(wake).await;
            }
            // Charge before awaiting so cancellation cannot refund an attempt.
            self.spent += 1;
            self.generation += 1;
            let now = Instant::now();
            let end = now
                .checked_add(self.backoff.attempt_timeout)
                .map_or(deadline, |end| end.min(deadline));
            match tokio::time::timeout_at(end, self.attempt(&mut snapshot, end)).await {
                Ok(Ok((session, state))) => {
                    self.current = Some((session.conn.clone(), Instant::now()));
                    return Ok((session, state));
                }
                Ok(Err(Attempt::Final(error))) => return Err(Failure::Rejected(error)),
                Ok(Err(Attempt::Transient(error))) => last = Some(error),
                Err(elapsed) => last = Some(elapsed.into()),
            }
            if Instant::now() >= deadline {
                return Err(Failure::Deadline { last });
            }
        }
        Err(Failure::Exhausted { last })
    }

    async fn attempt(
        &self,
        snapshot: &mut impl FnMut() -> Vec<u8>,
        deadline: Instant,
    ) -> Result<(Session, Vec<u8>), Attempt> {
        let conn = match self.client.connect(self.addr, &self.name).await {
            Ok(conn) => conn,
            Err(error) => {
                let transient = error.is::<tokio::time::error::Elapsed>()
                    || error
                        .downcast_ref::<ConnectionError>()
                        .is_some_and(is_transient);
                debug_assert!(!(transient && error.is::<SessionRejected>()));
                return Err(if transient {
                    Attempt::Transient(error)
                } else {
                    Attempt::Final(error)
                });
            }
        };
        // The session closes the connection on every early exit, including cancellation.
        let session = Session::new(conn, self.generation);
        let conn = &session.conn;
        let ours = snapshot();
        let exchange = async {
            offer(conn, self.channel, &ours).await?;
            collect(conn, self.channel, self.snapshot_limit, deadline).await
        };
        match exchange.await {
            Ok(state) => Ok((session, state)),
            // The close reason outranks the stream error it caused.
            Err(error) => Err(match conn.close_reason() {
                Some(reason) if is_transient(&reason) => Attempt::Transient(reason.into()),
                Some(reason) => Attempt::Final(reason.into()),
                None if Instant::now() >= deadline => Attempt::Transient(error),
                None => {
                    conn.close(RESYNC_FAILED, b"resync failed");
                    Attempt::Final(error)
                }
            }),
        }
    }
}

struct Peers {
    generation: u64,
    live: HashMap<CertificateDer<'static>, (u64, Connection)>,
}

/// Accepts resynchronized sessions and keeps one per peer certificate.
/// Clones share the same peers.
#[derive(Clone)]
pub struct Host {
    peers: Arc<Mutex<Peers>>,
    capacity: usize,
    channel: u8,
    snapshot_limit: usize,
}
impl Host {
    /// `capacity` bounds distinct live peers. `snapshot_limit` caps client snapshots.
    pub fn new(capacity: NonZeroUsize, channel: u8, snapshot_limit: usize) -> Option<Self> {
        (snapshot_limit <= MAX_RECORD).then(|| Self {
            peers: Arc::new(Mutex::new(Peers {
                generation: 0,
                live: HashMap::new(),
            })),
            capacity: capacity.get(),
            channel,
            snapshot_limit,
        })
    }

    /// Read the client snapshot, then close any older session with this identity.
    ///
    /// Pass connections from [transport::Listener]. Run this outside the accept
    /// loop because a peer can take until `deadline`. A peer that sends no valid
    /// snapshot leaves its existing session untouched.
    pub async fn accept(&self, conn: Connection, deadline: Instant) -> Result<Returning, Error> {
        // Order by arrival so a delayed attempt cannot displace a newer session.
        let generation = {
            let mut peers = self.peers.lock().unwrap_or_else(PoisonError::into_inner);
            peers.generation += 1;
            peers.generation
        };
        let session = Session::new(conn, generation);
        let conn = &session.conn;
        let peer = transport::peer_leaf(conn).ok_or("unauthenticated peer")?;
        let state = match collect(conn, self.channel, self.snapshot_limit, deadline).await {
            Ok(state) => state,
            Err(error) => {
                if Instant::now() < deadline {
                    conn.close(RESYNC_FAILED, b"resync failed");
                }
                return Err(error);
            }
        };
        self.register(&peer, &session)?;
        Ok(Returning {
            session,
            peer,
            state,
            channel: self.channel,
            deadline,
        })
    }

    fn register(&self, peer: &CertificateDer<'static>, session: &Session) -> Result<(), Error> {
        let mut peers = self.peers.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(reason) = session.conn.close_reason() {
            return Err(reason.into());
        }
        peers
            .live
            .retain(|_, (_, conn)| conn.close_reason().is_none());
        match peers.live.get(peer) {
            Some((newer, _)) if *newer > session.generation => {
                session.conn.close(SUPERSEDED, b"superseded");
                return Err("superseded by a newer session".into());
            }
            Some((_, old)) => old.close(SUPERSEDED, b"superseded"),
            None if peers.live.len() >= self.capacity => {
                session.conn.close(BUSY, b"host full");
                return Err("host at capacity".into());
            }
            None => {}
        }
        let entry = (session.generation, session.conn.clone());
        peers.live.insert(peer.clone(), entry);
        Ok(())
    }
}

/// A client waiting for the host's state. Any previous session for the same
/// identity is already closed. Dropping this lets the client try again.
pub struct Returning {
    session: Session,
    peer: CertificateDer<'static>,
    state: Vec<u8>,
    channel: u8,
    deadline: Instant,
}
impl Returning {
    /// The authenticated leaf certificate.
    pub fn peer(&self) -> &CertificateDer<'static> {
        &self.peer
    }

    /// The client's snapshot. It is authenticated but still untrusted input.
    pub fn state(&self) -> &[u8] {
        &self.state
    }

    /// Send authoritative state and allow traffic to resume.
    pub async fn resume(self, snapshot: &[u8]) -> Result<Session, Error> {
        tokio::time::timeout_at(
            self.deadline,
            offer(&self.session.conn, self.channel, snapshot),
        )
        .await??;
        Ok(self.session)
    }

    /// Refuse this client. It will not retry.
    pub fn reject(self) {
        self.session
            .conn
            .close(transport::CLOSE_REJECTED, b"session rejected");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delays_grow_within_bounds_and_saturate() {
        let policy = Backoff::default();
        for failures in 1..=100 {
            let ceiling = Duration::from_millis(100)
                .saturating_mul(1 << (failures - 1).min(31))
                .min(policy.max_delay);
            for random in [0, 1 << 63, u64::MAX] {
                let delay = policy.delay(failures, random);
                assert!(delay >= ceiling / 2 && delay <= ceiling, "{failures}");
            }
        }
        assert!(policy.delay(1, 0) < policy.delay(1, u64::MAX));
        assert_eq!(policy.delay(u32::MAX, 0), policy.max_delay / 2);
        let huge = Backoff {
            first_delay: Duration::MAX,
            max_delay: Duration::MAX,
            ..policy
        };
        assert!(huge.delay(u32::MAX, 0) >= Duration::MAX / 2 - Duration::from_secs(1));
    }
}
