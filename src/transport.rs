//! QUIC endpoints with mandatory mutual TLS and optional peer leaf allowlists.
use crate::tls::{self, Error, Identity};
use quinn::{ConnectionError, Endpoint, TransportConfig, rustls::pki_types::CertificateDer};
use std::{
    collections::HashMap,
    net::SocketAddr,
    num::NonZeroUsize,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

const HANDSHAKE: Duration = Duration::from_secs(5);

// Codes 2 through 4 belong to `recovery`.
/// Close code sent when a handshake completes but the session is not admitted.
pub const CLOSE_REJECTED: quinn::VarInt = quinn::VarInt::from_u32(1);
/// Close code sent to an established session whose leaf was removed at runtime.
pub const CLOSE_REVOKED: quinn::VarInt = quinn::VarInt::from_u32(5);
/// Close code sent by [Client::shutdown] and [Listener::shutdown].
pub const CLOSE_SHUTDOWN: quinn::VarInt = quinn::VarInt::from_u32(6);

/// Why the peer closed a session, as far as its application close code says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CloseKind {
    Rejected,
    Revoked,
    ShutDown,
    /// Anything else, including a local close and transport failures.
    Other,
}

/// Classify a connection error by the Velark close code the peer sent.
/// The code is the peer's claim. Never grant anything because of it.
pub fn close_kind(error: &ConnectionError) -> CloseKind {
    match error {
        ConnectionError::ApplicationClosed(close) => match close.error_code {
            CLOSE_REJECTED => CloseKind::Rejected,
            CLOSE_REVOKED => CloseKind::Revoked,
            CLOSE_SHUTDOWN => CloseKind::ShutDown,
            _ => CloseKind::Other,
        },
        _ => CloseKind::Other,
    }
}

/// The local endpoint has been shut down.
#[derive(Debug)]
pub struct ShutDown;
impl std::fmt::Display for ShutDown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("endpoint shut down")
    }
}
impl std::error::Error for ShutDown {}

/// Transport defaults for short-lived interactive data.
pub fn config() -> Arc<TransportConfig> {
    let mut c = TransportConfig::default();
    c.max_idle_timeout(Some(quinn::VarInt::from_u32(15000).into()));
    c.datagram_receive_buffer_size(Some(128 * 1024))
        .datagram_send_buffer_size(32 * 1024)
        .max_concurrent_bidi_streams(0u32.into())
        .max_concurrent_uni_streams(8u32.into())
        .stream_receive_window(65536u32.into())
        .receive_window(262144u32.into())
        .send_window(262144);
    Arc::new(c)
}

/// Exact DER leaf certificates authorized in addition to normal TLS validation.
/// An empty list denies every peer. Provision these independently of the handshake.
///
/// A list is an immutable value. Clones never share later updates: a revocable
/// endpoint owns its copy, and changes go through that endpoint.
#[derive(Default, Clone)]
pub struct PeerAllowlist(Arc<[CertificateDer<'static>]>);

impl PeerAllowlist {
    pub fn new(leaves: Vec<CertificateDer<'static>>) -> Self {
        Self(leaves.into())
    }

    fn permits(&self, leaf: &CertificateDer<'_>) -> bool {
        self.0
            .iter()
            .any(|expected| expected.as_ref() == leaf.as_ref())
    }
}

/// Allowlist and live sessions of a revocable endpoint. One lock covers both, so
/// a handshake is either registered before a revocation and closed by it, or
/// checked against the new list. The lock is never held across an await.
struct Live(Mutex<Registry>);
struct Registry {
    peers: PeerAllowlist,
    sessions: HashMap<u64, Tracked>,
    next: u64,
}
/// A handle is needed to close a session, so it is held until the session closes.
struct Tracked {
    conn: quinn::Connection,
    leaf: CertificateDer<'static>,
    watch: tokio::task::AbortHandle,
}
impl Drop for Tracked {
    fn drop(&mut self) {
        // Dropping the endpoint must release the watcher's handle too.
        self.watch.abort();
    }
}
impl Registry {
    fn sweep(&mut self) {
        self.sessions.retain(|_, s| s.conn.close_reason().is_none());
    }

    fn close_where(&mut self, code: quinn::VarInt, reason: &[u8]) -> usize {
        self.sweep();
        let before = self.sessions.len();
        let peers = &self.peers;
        self.sessions.retain(|_, s| {
            let keep = code == CLOSE_REVOKED && peers.permits(&s.leaf);
            if !keep {
                s.conn.close(code, reason);
            }
            keep
        });
        before - self.sessions.len()
    }
}
impl Live {
    /// For operations that only remove access. These proceed on a poisoned lock.
    fn restrict(&self) -> MutexGuard<'_, Registry> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn admit(
        self: &Arc<Self>,
        conn: &quinn::Connection,
        leaf: CertificateDer<'static>,
        limit: usize,
    ) -> Result<(), Error> {
        let mut registry = self.0.lock().map_err(|_| "peer registry unavailable")?;
        registry.sweep();
        if !registry.peers.permits(&leaf) {
            return Err(SessionRejected.into());
        }
        if registry.sessions.len() >= limit {
            return Err("session tracking limit reached".into());
        }
        let id = registry.next;
        registry.next += 1;
        let (live, watched) = (Arc::downgrade(self), conn.clone());
        let watch = tokio::spawn(async move {
            watched.closed().await;
            if let Some(live) = live.upgrade() {
                live.restrict().sessions.remove(&id);
            }
        })
        .abort_handle();
        let conn = conn.clone();
        registry.sessions.insert(id, Tracked { conn, leaf, watch });
        Ok(())
    }
}

enum Peers {
    Any,
    Fixed(PeerAllowlist),
    Live(Arc<Live>),
}

struct Bound {
    endpoint: Endpoint,
    peers: Peers,
    shut: AtomicBool,
}
impl Bound {
    fn new(endpoint: Endpoint) -> Self {
        Self {
            endpoint,
            peers: Peers::Any,
            shut: AtomicBool::new(false),
        }
    }

    fn revocable(mut self, peers: PeerAllowlist) -> Self {
        self.peers = Peers::Live(Arc::new(Live(Mutex::new(Registry {
            peers,
            sessions: HashMap::new(),
            next: 0,
        }))));
        self
    }

    fn is_shut(&self) -> bool {
        self.shut.load(Ordering::SeqCst)
    }

    async fn handshake(
        &self,
        connecting: quinn::Connecting,
        limit: usize,
    ) -> Result<quinn::Connection, Error> {
        let result = self.negotiate(connecting, limit).await;
        if self.is_shut() {
            if let Ok(conn) = &result {
                conn.close(CLOSE_SHUTDOWN, b"endpoint shutdown");
            }
            return Err(ShutDown.into());
        }
        result
    }

    async fn negotiate(
        &self,
        connecting: quinn::Connecting,
        limit: usize,
    ) -> Result<quinn::Connection, Error> {
        let conn = tokio::time::timeout(HANDSHAKE, connecting).await??;
        let protocol_ok = conn
            .handshake_data()
            .and_then(|d| d.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
            .is_some_and(|d| d.protocol.as_deref() == Some(tls::ALPN));
        let admitted = match peer_leaf(&conn) {
            Some(leaf) if protocol_ok && conn.max_datagram_size().is_some() => {
                match &self.peers {
                    Peers::Any => Ok(()),
                    Peers::Fixed(peers) if peers.permits(&leaf) => Ok(()),
                    Peers::Fixed(_) => Err(SessionRejected.into()),
                    // Registration comes last so only admitted sessions are tracked.
                    Peers::Live(live) => live.admit(&conn, leaf, limit),
                }
            }
            _ => Err(SessionRejected.into()),
        };
        if let Err(error) = admitted {
            conn.close(CLOSE_REJECTED, b"session rejected");
            return Err(error);
        }
        Ok(conn)
    }

    fn live(&self) -> Result<&Live, Error> {
        match &self.peers {
            Peers::Live(live) => Ok(live),
            _ => Err("endpoint is not revocable".into()),
        }
    }

    fn set_peers(&self, peers: PeerAllowlist) -> Result<usize, Error> {
        let mut registry = self.live()?.restrict();
        registry.peers = peers;
        Ok(registry.close_where(CLOSE_REVOKED, b"peer revoked"))
    }

    fn allow(&self, leaf: CertificateDer<'static>) -> Result<(), Error> {
        let live = self.live()?;
        let mut registry = live.0.lock().map_err(|_| "peer registry unavailable")?;
        if !registry.peers.permits(&leaf) {
            let mut leaves = registry.peers.0.to_vec();
            leaves.push(leaf);
            registry.peers = PeerAllowlist::new(leaves);
        }
        Ok(())
    }

    fn revoke(&self, leaf: &CertificateDer<'_>) -> Result<usize, Error> {
        let mut registry = self.live()?.restrict();
        let leaves = registry.peers.0.iter();
        let kept = leaves
            .filter(|l| l.as_ref() != leaf.as_ref())
            .cloned()
            .collect();
        registry.peers = PeerAllowlist::new(kept);
        Ok(registry.close_where(CLOSE_REVOKED, b"peer revoked"))
    }

    fn tracked_sessions(&self) -> usize {
        self.live().map_or(0, |live| {
            let mut registry = live.restrict();
            registry.sweep();
            registry.sessions.len()
        })
    }

    async fn shutdown(&self, deadline: tokio::time::Instant) -> bool {
        // The flag comes first so every waiter woken by the close observes it.
        self.shut.store(true, Ordering::SeqCst);
        // Close tracked sessions synchronously, so a handle dropped right after
        // this cannot replace the code with an implicit zero.
        if let Ok(live) = self.live() {
            live.restrict()
                .close_where(CLOSE_SHUTDOWN, b"endpoint shutdown");
        }
        self.endpoint.close(CLOSE_SHUTDOWN, b"endpoint shutdown");
        tokio::time::timeout_at(deadline, async {
            // A closed endpoint yields only what was already queued, then None.
            while let Some(incoming) = self.endpoint.accept().await {
                incoming.refuse();
            }
            self.endpoint.wait_idle().await;
        })
        .await
        .is_ok()
    }
}

pub struct Client {
    bound: Bound,
    tracked_limit: NonZeroUsize,
}
impl Client {
    /// Trust any TLS-valid server under the supplied roots matching the DNS name.
    pub fn bind(
        addr: SocketAddr,
        id: Identity,
        roots: Vec<CertificateDer<'static>>,
    ) -> Result<Self, Error> {
        let config = tls::client(id, roots)?;
        let mut endpoint = Endpoint::client(addr)?;
        endpoint.set_default_client_config(config);
        Ok(Self {
            bound: Bound::new(endpoint),
            tracked_limit: DEFAULT_LIMIT,
        })
    }

    /// Require an exact allowed leaf in addition to the server chain and DNS checks.
    pub fn bind_pinned(
        addr: SocketAddr,
        id: Identity,
        roots: Vec<CertificateDer<'static>>,
        peers: PeerAllowlist,
    ) -> Result<Self, Error> {
        let mut client = Self::bind(addr, id, roots)?;
        client.bound.peers = Peers::Fixed(peers);
        Ok(client)
    }

    /// Like [Self::bind_pinned], with a list that can change while running and
    /// sessions that [Self::revoke] can close. Call `close` on a session when done
    /// with it: the endpoint holds a handle, so dropping yours does not close it.
    pub fn bind_revocable(
        addr: SocketAddr,
        id: Identity,
        roots: Vec<CertificateDer<'static>>,
        peers: PeerAllowlist,
    ) -> Result<Self, Error> {
        let mut client = Self::bind(addr, id, roots)?;
        client.bound = client.bound.revocable(peers);
        Ok(client)
    }

    /// Ceiling on open sessions tracked by a revocable client, by default
    /// [DEFAULT_CONNECTION_LIMIT]. It has no effect on other clients.
    pub fn with_tracked_limit(mut self, limit: NonZeroUsize) -> Self {
        self.tracked_limit = limit;
        self
    }

    /// Whether an exact peer allowlist, fixed or revocable, applies to every connection.
    pub fn is_pinned(&self) -> bool {
        !matches!(self.bound.peers, Peers::Any)
    }

    pub async fn connect(&self, addr: SocketAddr, name: &str) -> Result<quinn::Connection, Error> {
        if self.bound.is_shut() {
            return Err(ShutDown.into());
        }
        let connecting = self.bound.endpoint.connect(addr, name).map_err(|error| {
            if self.bound.is_shut() {
                ShutDown.into()
            } else {
                Error::from(error)
            }
        })?;
        self.bound
            .handshake(connecting, self.tracked_limit.get())
            .await
    }
}

/// TLS completed, but the peer or its negotiated parameters are not acceptable.
#[derive(Debug)]
pub struct SessionRejected;
impl std::fmt::Display for SessionRejected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("session rejected")
    }
}
impl std::error::Error for SessionRejected {}

/// The default ceiling includes handshakes and draining sessions.
pub const DEFAULT_CONNECTION_LIMIT: usize = 256;
const DEFAULT_LIMIT: NonZeroUsize =
    NonZeroUsize::new(DEFAULT_CONNECTION_LIMIT).expect("positive default");

pub struct Listener {
    bound: Bound,
    limit: NonZeroUsize,
    admission: std::sync::Mutex<()>,
}
impl Listener {
    /// Trust any TLS-valid client under the supplied roots.
    pub fn bind(
        addr: SocketAddr,
        id: Identity,
        roots: Vec<CertificateDer<'static>>,
    ) -> Result<Self, Error> {
        let endpoint = Endpoint::server(tls::server(id, roots)?, addr)?;
        Ok(Self {
            bound: Bound::new(endpoint),
            limit: DEFAULT_LIMIT,
            admission: std::sync::Mutex::new(()),
        })
    }

    /// Require an exact allowed client leaf before returning the session.
    pub fn bind_pinned(
        addr: SocketAddr,
        id: Identity,
        roots: Vec<CertificateDer<'static>>,
        peers: PeerAllowlist,
    ) -> Result<Self, Error> {
        let mut listener = Self::bind(addr, id, roots)?;
        listener.bound.peers = Peers::Fixed(peers);
        Ok(listener)
    }

    /// Like [Self::bind_pinned], with a list that can change while running and
    /// sessions that [Self::revoke] can close. Call `close` on a session when done
    /// with it: the endpoint holds a handle, so dropping yours does not close it
    /// or free its capacity slot.
    pub fn bind_revocable(
        addr: SocketAddr,
        id: Identity,
        roots: Vec<CertificateDer<'static>>,
        peers: PeerAllowlist,
    ) -> Result<Self, Error> {
        let mut listener = Self::bind(addr, id, roots)?;
        listener.bound = listener.bound.revocable(peers);
        Ok(listener)
    }
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.bound.endpoint.local_addr()
    }
    pub async fn accept(&self) -> Result<quinn::Connection, Error> {
        loop {
            let incoming = self.bound.endpoint.accept().await;
            if self.bound.is_shut() {
                if let Some(incoming) = incoming {
                    incoming.refuse();
                }
                return Err(ShutDown.into());
            }
            let incoming = incoming.ok_or("listener closed")?;
            if !incoming.remote_address_validated() {
                if incoming.may_retry() {
                    incoming.retry().map_err(|_| "retry failed")?;
                } else {
                    incoming.refuse();
                }
                continue;
            }
            let connecting = self.admit(incoming)?;
            return self.bound.handshake(connecting, self.limit.get()).await;
        }
    }
}

impl Client {
    /// Replace the allowlist of a revocable endpoint and close, with
    /// [CLOSE_REVOKED], every open session whose leaf it omits. Returns how many
    /// were closed. Fails on an endpoint that is not revocable.
    pub fn set_peers(&self, peers: PeerAllowlist) -> Result<usize, Error> {
        self.bound.set_peers(peers)
    }

    /// Add one exact leaf to the allowlist of a revocable endpoint.
    pub fn allow(&self, leaf: CertificateDer<'static>) -> Result<(), Error> {
        self.bound.allow(leaf)
    }

    /// Remove a leaf and close its open sessions with [CLOSE_REVOKED]. After this
    /// returns, [Self::connect] yields no open session for the leaf until it is allowed
    /// again. Data that already arrived can still be read from a closed session.
    pub fn revoke(&self, leaf: &CertificateDer<'_>) -> Result<usize, Error> {
        self.bound.revoke(leaf)
    }

    /// Open sessions held for revocation. Zero on other endpoints.
    pub fn tracked_sessions(&self) -> usize {
        self.bound.tracked_sessions()
    }

    /// Stop accepting work, close every session with [CLOSE_SHUTDOWN] and wait
    /// until the transport has drained or `deadline` passes. True means drained.
    /// Pending and later [Self::connect] calls fail with [ShutDown]. Safe to repeat.
    pub async fn shutdown(&self, deadline: tokio::time::Instant) -> bool {
        self.bound.shutdown(deadline).await
    }
}

impl Listener {
    /// Replace the allowlist of a revocable endpoint and close, with
    /// [CLOSE_REVOKED], every open session whose leaf it omits. Returns how many
    /// were closed. Fails on an endpoint that is not revocable.
    pub fn set_peers(&self, peers: PeerAllowlist) -> Result<usize, Error> {
        self.bound.set_peers(peers)
    }

    /// Add one exact leaf to the allowlist of a revocable endpoint.
    pub fn allow(&self, leaf: CertificateDer<'static>) -> Result<(), Error> {
        self.bound.allow(leaf)
    }

    /// Remove a leaf and close its open sessions with [CLOSE_REVOKED]. After this
    /// returns, [Self::accept] yields no open session for the leaf until it is allowed
    /// again. Data that already arrived can still be read from a closed session.
    pub fn revoke(&self, leaf: &CertificateDer<'_>) -> Result<usize, Error> {
        self.bound.revoke(leaf)
    }

    /// Open sessions held for revocation. Zero on other endpoints.
    pub fn tracked_sessions(&self) -> usize {
        self.bound.tracked_sessions()
    }

    /// Stop accepting work, close every session with [CLOSE_SHUTDOWN] and wait
    /// until the transport has drained or `deadline` passes. True means drained.
    /// Pending and later [Self::accept] calls fail with [ShutDown]. Safe to repeat.
    pub async fn shutdown(&self, deadline: tokio::time::Instant) -> bool {
        self.bound.shutdown(deadline).await
    }
}

/// Obtain the peer leaf from a completed rustls handshake for application authorization.
pub fn peer_leaf(conn: &quinn::Connection) -> Option<CertificateDer<'static>> {
    let chain = conn
        .peer_identity()?
        .downcast::<Vec<CertificateDer<'static>>>()
        .ok()?;
    chain.first().cloned()
}

/// A validated incoming request was refused because the endpoint was full.
#[derive(Debug)]
pub struct AtCapacity;
impl std::fmt::Display for AtCapacity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("listener at capacity")
    }
}
impl std::error::Error for AtCapacity {}

impl Listener {
    /// Configure before sharing this listener. Reducing the limit leaves existing sessions alive.
    pub fn with_connection_limit(mut self, limit: NonZeroUsize) -> Self {
        self.limit = limit;
        self
    }

    /// Includes handshakes and connections retained by the transport while draining.
    pub fn open_connections(&self) -> usize {
        self.bound.endpoint.open_connections()
    }

    fn admit(&self, incoming: quinn::Incoming) -> Result<quinn::Connecting, Error> {
        // Registration in Quinn is synchronous. Serialize the check and registration
        // across accept tasks, then release the guard before awaiting TLS.
        let _guard = self
            .admission
            .lock()
            .map_err(|_| "listener admission unavailable")?;
        if self.open_connections() >= self.limit.get() {
            incoming.refuse();
            return Err(AtCapacity.into());
        }
        Ok(incoming.accept()?)
    }

    /// Bound the entire wait, including idle time, retries and the handshake.
    pub async fn accept_until(
        &self,
        deadline: tokio::time::Instant,
    ) -> Result<quinn::Connection, Error> {
        if self.bound.is_shut() {
            return Err(ShutDown.into());
        }
        if deadline <= tokio::time::Instant::now() {
            return Err("accept deadline elapsed".into());
        }
        tokio::time::timeout_at(deadline, self.accept()).await?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity() -> Identity {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        Identity {
            chain: vec![cert.cert.der().clone()],
            key: quinn::rustls::pki_types::PrivatePkcs8KeyDer::from(
                cert.signing_key.serialize_der(),
            )
            .into(),
        }
    }

    #[tokio::test]
    async fn poisoned_registry_admits_nobody_and_still_revokes() {
        let (a, b) = (identity(), identity());
        let (leaf, roots) = (a.chain[0].clone(), b.chain.clone());
        let addr = "127.0.0.1:0".parse().unwrap();
        let client = Client::bind(addr, a, roots).unwrap();
        let peers = PeerAllowlist::new(vec![leaf.clone()]);
        let server = Listener::bind_revocable(addr, b, vec![leaf.clone()], peers).unwrap();
        let to = server.local_addr().unwrap();
        let (before, held) =
            tokio::try_join!(client.connect(to, "localhost"), server.accept()).unwrap();

        let Peers::Live(live) = &server.bound.peers else {
            panic!("revocable")
        };
        let poisoner = live.clone();
        std::thread::spawn(move || {
            let _guard = poisoner.0.lock().unwrap();
            panic!("poison the registry");
        })
        .join()
        .unwrap_err();

        assert!(server.allow(leaf.clone()).is_err());
        let (_, refused) = tokio::join!(client.connect(to, "localhost"), server.accept());
        assert_eq!(
            refused.unwrap_err().to_string(),
            "peer registry unavailable"
        );
        assert_eq!(server.revoke(&leaf).unwrap(), 1);
        assert!(held.close_reason().is_some());
        assert_eq!(close_kind(&before.closed().await), CloseKind::Revoked);
    }
}
