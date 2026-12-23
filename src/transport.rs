//! QUIC endpoints with mandatory mutual TLS and optional peer leaf allowlists.
use crate::tls::{self, Error, Identity};
use quinn::{Endpoint, TransportConfig, rustls::pki_types::CertificateDer};
use std::{net::SocketAddr, sync::Arc, time::Duration};

/// Application close code for a peer that is not authorized.
pub(crate) const REJECTED: quinn::VarInt = quinn::VarInt::from_u32(1);
const HANDSHAKE: Duration = Duration::from_secs(5);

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

struct Bound {
    endpoint: Endpoint,
    peers: Option<PeerAllowlist>,
}
impl Bound {
    async fn handshake(&self, connecting: quinn::Connecting) -> Result<quinn::Connection, Error> {
        let conn = tokio::time::timeout(HANDSHAKE, connecting).await??;
        let protocol_ok = conn
            .handshake_data()
            .and_then(|d| d.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
            .is_some_and(|d| d.protocol.as_deref() == Some(tls::ALPN));
        let allowed = peer_leaf(&conn)
            .is_some_and(|leaf| self.peers.as_ref().is_none_or(|peers| peers.permits(&leaf)));
        if !protocol_ok || !allowed || conn.max_datagram_size().is_none() {
            conn.close(REJECTED, b"session rejected");
            return Err(SessionRejected.into());
        }
        Ok(conn)
    }
}

pub struct Client(Bound);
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
        Ok(Self(Bound {
            endpoint,
            peers: None,
        }))
    }

    /// Require an exact allowed leaf in addition to the server chain and DNS checks.
    pub fn bind_pinned(
        addr: SocketAddr,
        id: Identity,
        roots: Vec<CertificateDer<'static>>,
        peers: PeerAllowlist,
    ) -> Result<Self, Error> {
        let mut client = Self::bind(addr, id, roots)?;
        client.0.peers = Some(peers);
        Ok(client)
    }

    /// Whether an exact peer allowlist applies to every connection.
    pub fn is_pinned(&self) -> bool {
        self.0.peers.is_some()
    }

    pub async fn connect(&self, addr: SocketAddr, name: &str) -> Result<quinn::Connection, Error> {
        self.0.handshake(self.0.endpoint.connect(addr, name)?).await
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

pub struct Listener {
    bound: Bound,
    limit: std::num::NonZeroUsize,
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
            bound: Bound {
                endpoint,
                peers: None,
            },
            limit: std::num::NonZeroUsize::new(DEFAULT_CONNECTION_LIMIT).expect("positive default"),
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
        listener.bound.peers = Some(peers);
        Ok(listener)
    }
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.bound.endpoint.local_addr()
    }
    pub async fn accept(&self) -> Result<quinn::Connection, Error> {
        loop {
            let incoming = self
                .bound
                .endpoint
                .accept()
                .await
                .ok_or("listener closed")?;
            if !incoming.remote_address_validated() {
                if incoming.may_retry() {
                    incoming.retry().map_err(|_| "retry failed")?;
                } else {
                    incoming.refuse();
                }
                continue;
            }
            let connecting = self.admit(incoming)?;
            return self.bound.handshake(connecting).await;
        }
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
    pub fn with_connection_limit(mut self, limit: std::num::NonZeroUsize) -> Self {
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
        if deadline <= tokio::time::Instant::now() {
            return Err("accept deadline elapsed".into());
        }
        tokio::time::timeout_at(deadline, self.accept()).await?
    }
}
