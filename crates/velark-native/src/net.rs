//! UDP drivers for [`Endpoint`]. Neither spawns tasks or threads: protocol
//! timers advance only while the application is polling, so poll continuously.
//!
//! A datagram the kernel refuses to take is treated like one lost in transit.
use crate::{
    CloseReason, Config, ConnId, Endpoint, Event, MAX_DATAGRAM, PublicKey, ResumeToken, SendError,
    Sent,
    time::{Clock, Duration, Instant},
};
use std::{
    io::{self, ErrorKind},
    net::{SocketAddr, UdpSocket},
    time,
};
use velark_sys::{FineTimer, wait_readable};

fn invalid(e: impl std::error::Error + Send + Sync + 'static) -> io::Error {
    io::Error::new(ErrorKind::InvalidInput, e)
}
fn refused(reason: CloseReason) -> io::Error {
    io::Error::new(
        ErrorKind::ConnectionRefused,
        format!("handshake failed: {reason:?}"),
    )
}

/// Bytes to ask for as the kernel's receive buffer, which may grant less. It covers
/// a full congestion window while this thread is busy or not scheduled. The usual
/// default holds about a hundred datagrams, and the rest of a burst would be lost.
/// The kernel only takes the memory while datagrams wait.
const RECEIVE_BUFFER: usize = 1 << 21;

fn bind(local: SocketAddr) -> io::Result<UdpSocket> {
    let socket = velark_sys::udp::bind(local)?;
    // Only throughput depends on it.
    let _ = velark_sys::udp::set_receive_buffer(&socket, RECEIVE_BUFFER);
    Ok(socket)
}

/// Default silence before a client tries another socket.
const REBIND_AFTER: Duration = Duration::from_secs(1);
/// Below this, ordinary jitter would look like a lost network.
const MIN_REBIND: Duration = Duration::from_millis(100);
/// Longest wait between tries, as a multiple of the first.
const REBIND_BACKOFF: u32 = 8;

/// Decides when a client should abandon its socket, because a socket stays tied
/// to the network that was active when it was connected.
struct Rebind {
    after: Option<Duration>,
    last: Option<Instant>,
    factor: u32,
}
impl Rebind {
    fn new(local: SocketAddr) -> Self {
        Self {
            // A fixed port was chosen for a reason, so do not abandon it unasked.
            after: (local.port() == 0).then_some(REBIND_AFTER),
            last: None,
            factor: 1,
        }
    }
    /// When to rebind if silence lasts since `since`.
    fn due(&mut self, since: Instant) -> Instant {
        let Some(after) = self.after else {
            return Instant::FAR;
        };
        if self.last.is_some_and(|t| t < since) {
            // Something arrived after the last rebind, so that one worked.
            self.last = None;
            self.factor = 1;
        }
        self.last.unwrap_or(since) + after * self.factor
    }
    fn done(&mut self, now: Instant) {
        if self.last.replace(now).is_some() {
            self.factor = (self.factor * 2).min(REBIND_BACKOFF);
        }
    }
}

/// A token from an earlier session, and a channel and message to send at once.
type First<'a> = (Option<ResumeToken>, Option<(u8, &'a [u8])>);

/// Buffers and state shared by both drivers.
struct Core {
    /// Protocol timers run for a few milliseconds. On the usual Windows tick of 15.6 ms,
    /// acknowledgements leave so late that the sender takes delivered packets for lost.
    _timer: FineTimer,
    endpoint: Endpoint,
    clock: Clock,
    /// The time, if it was read just before returning to the application.
    recent: Option<Instant>,
    /// Set when the UDP socket is connected, which saves a route lookup per send.
    remote: Option<SocketAddr>,
    /// The dialed session.
    session: Option<ConnId>,
    local: SocketAddr,
    rebind: Rebind,
    /// When to look whether silence has lasted too long. Only worked out once a
    /// wait has ended with nothing, which happens well before that time.
    rebind_by: Instant,
    /// One byte larger than any valid datagram so oversize input is noticed.
    rx: Box<[u8; MAX_DATAGRAM + 1]>,
    tx: Box<[u8; MAX_DATAGRAM]>,
}
impl Core {
    fn new(config: Config, local: SocketAddr) -> io::Result<Self> {
        let endpoint = Endpoint::new(time::Instant::now(), config).map_err(invalid)?;
        Ok(Self {
            _timer: FineTimer::request(),
            clock: endpoint.clock(),
            endpoint,
            recent: None,
            remote: None,
            session: None,
            local,
            rebind: Rebind::new(local),
            rebind_by: Instant::FAR,
            rx: Box::new([0; MAX_DATAGRAM + 1]),
            tx: Box::new([0; MAX_DATAGRAM]),
        })
    }
    fn dial(&mut self, peer: PublicKey, first: Option<First<'_>>) -> io::Result<ConnId> {
        let addr = self.remote.ok_or(ErrorKind::NotConnected)?;
        let now = time::Instant::now();
        let id = match first {
            None => self
                .endpoint
                .connect(now, addr, peer)
                .ok_or_else(|| io::Error::other("cannot start handshake"))?,
            Some((token, early)) => self
                .endpoint
                .connect_early(now, addr, peer, token, early)
                .map_err(send_error)?,
        };
        self.session = Some(id);
        Ok(id)
    }
    fn set_auto_rebind(&mut self, after: Option<time::Duration>) {
        self.rebind.after = after.map(|a| Duration::from(a).max(MIN_REBIND));
        self.rebind_by = self.rebind_at();
    }
    /// When silence will have lasted long enough to try another socket.
    fn rebind_at(&mut self) -> Instant {
        // A server that has sent no data may still wait for our first packet, and takes it
        // from the address of the handshake only.
        let heard = |id: &ConnId| {
            let stats = self.endpoint.stats(*id);
            stats.is_some_and(|s| s.packets_received > 0)
        };
        let since = self.session.filter(heard);
        let since = since.and_then(|id| self.endpoint.unanswered_at(id));
        since.map_or(Instant::FAR, |t| self.rebind.due(t))
    }
    /// Where to rebind unasked. The old socket still holds its port.
    fn elsewhere(&self) -> SocketAddr {
        SocketAddr::new(self.local.ip(), 0)
    }
    fn rebound(&mut self) -> Instant {
        let now = time::Instant::now();
        if let Some(id) = self.session {
            self.endpoint.path_changed(now, id);
        }
        self.clock.read(now)
    }
    /// The time at the start of a wait. An application that waits right after
    /// sending gets the time of that call: one clock read less in every exchange.
    /// If it did something else in between, timers run late by that much at most.
    fn start(&mut self) -> Instant {
        self.recent.take().unwrap_or_else(|| self.clock.now())
    }
    /// Run expired timers. Returns true if the client should try another socket.
    fn timers(&mut self, now: Instant, sink: impl FnMut(Event<'_>)) -> bool {
        self.endpoint.on_timeout_at(now, sink);
        self.rebind_by = self.rebind_at();
        let silent = self.rebind_by <= now;
        if silent {
            self.rebind.done(now);
            self.rebind_by = self.rebind_at();
        }
        silent
    }
    /// The next time anything needs attention.
    fn deadline(&self) -> Instant {
        self.endpoint.next_timeout_at().min(self.rebind_by)
    }
    /// Nothing to do but wait for the network.
    fn at_rest(&self, now: Instant) -> bool {
        self.endpoint.at_rest(now) && self.rebind_by > now
    }
}

fn transmit(socket: &UdpSocket, data: &[u8], to: SocketAddr, connected: bool) {
    // Some systems refuse an address on a connected socket.
    lossy(match connected {
        true => socket.send(data),
        false => socket.send_to(data, to),
    });
}

/// Whether to wait for a datagram before reading it. A read timeout loses some on Windows.
const WAITS_FIRST: bool = cfg!(windows);
fn bind_std(local: SocketAddr, nonblocking: bool) -> io::Result<UdpSocket> {
    let socket = bind(local)?;
    socket.set_nonblocking(nonblocking)?;
    Ok(socket)
}

/// Blocking driver over a standard UDP socket.
pub struct Socket {
    core: Core,
    socket: UdpSocket,
    busy: bool,
    /// Whether reading from `socket` waits for a datagram.
    blocks: bool,
    /// Milliseconds, zero when not set yet.
    timeout: u64,
}
impl Socket {
    /// Accept sessions on `local`. A socket on `[::]` takes IPv4 as well.
    pub fn listen(local: SocketAddr, config: Config) -> io::Result<Self> {
        Ok(Self {
            core: Core::new(config, local)?,
            socket: bind_std(local, WAITS_FIRST)?,
            busy: false,
            blocks: !WAITS_FIRST,
            timeout: 0,
        })
    }
    /// Bind `local` and establish a session with the holder of `peer` at `remote`.
    pub fn connect(
        local: SocketAddr,
        remote: SocketAddr,
        peer: PublicKey,
        config: Config,
    ) -> io::Result<(Self, ConnId)> {
        Self::open(local, remote, peer, config, None)
    }
    /// The same with fewer round trips, see [`Endpoint::connect_early`].
    pub fn connect_early(
        local: SocketAddr,
        remote: SocketAddr,
        peer: PublicKey,
        config: Config,
        token: Option<ResumeToken>,
        early: Option<(u8, &[u8])>,
    ) -> io::Result<(Self, ConnId)> {
        Self::open(local, remote, peer, config, Some((token, early)))
    }
    fn open(
        local: SocketAddr,
        remote: SocketAddr,
        peer: PublicKey,
        config: Config,
        first: Option<First<'_>>,
    ) -> io::Result<(Self, ConnId)> {
        let (mut this, id) = Self::begin(local, remote, peer, config, first)?;
        let mut outcome = None;
        while outcome.is_none() {
            this.poll(time::Duration::from_secs(1), |e| match e {
                Event::Connected { .. } => outcome = Some(Ok(id)),
                Event::Closed { reason, .. } => outcome = Some(Err(refused(reason))),
                Event::Message { .. } => {}
            })?;
        }
        outcome.unwrap_or_else(|| Err(ErrorKind::TimedOut.into()))?;
        Ok((this, id))
    }
    /// Like [`Socket::connect`], but return at once instead of waiting for the server.
    /// [`Event::Connected`] or [`Event::Closed`] tells how it went. For loops that must not
    /// stand still, together with [`Socket::poll_ready`].
    pub fn dial(
        local: SocketAddr,
        remote: SocketAddr,
        peer: PublicKey,
        config: Config,
    ) -> io::Result<(Self, ConnId)> {
        Self::begin(local, remote, peer, config, None)
    }
    /// The same with fewer round trips, see [`Endpoint::connect_early`].
    pub fn dial_early(
        local: SocketAddr,
        remote: SocketAddr,
        peer: PublicKey,
        config: Config,
        token: Option<ResumeToken>,
        early: Option<(u8, &[u8])>,
    ) -> io::Result<(Self, ConnId)> {
        Self::begin(local, remote, peer, config, Some((token, early)))
    }
    fn begin(
        local: SocketAddr,
        remote: SocketAddr,
        peer: PublicKey,
        config: Config,
        first: Option<First<'_>>,
    ) -> io::Result<(Self, ConnId)> {
        let mut this = Self::listen(local, config)?;
        this.socket.connect(remote)?;
        this.core.remote = Some(remote);
        let id = this.core.dial(peer, first)?;
        this.flush(this.core.clock.now());
        Ok((this, id))
    }
    /// The address that the socket is bound to.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }
    /// The protocol behind the socket, for its settings, keys and counters.
    pub fn endpoint(&mut self) -> &mut Endpoint {
        &mut self.core.endpoint
    }
    /// Spin instead of sleeping: [`Socket::poll`] then returns at once when idle.
    /// Lowest latency, at the cost of a full CPU core.
    pub fn set_busy_poll(&mut self, busy: bool) -> io::Result<()> {
        self.set_blocking(!busy && !WAITS_FIRST)?;
        self.busy = busy;
        Ok(())
    }
    fn set_blocking(&mut self, blocks: bool) -> io::Result<()> {
        if self.blocks != blocks {
            self.socket.set_nonblocking(!blocks)?;
            self.blocks = blocks;
        }
        Ok(())
    }

    /// Move a dialed session to a new socket bound to `local`, for example
    /// after the device changed networks. The server follows after one round
    /// trip and unacknowledged reliable data is sent again. Use
    /// `0.0.0.0:0` or `[::]:0` to let the system choose. On error the old
    /// socket stays in use.
    pub fn rebind(&mut self, local: SocketAddr) -> io::Result<()> {
        let remote = self.core.remote.ok_or(ErrorKind::NotConnected)?;
        let socket = bind_std(local, !self.blocks)?;
        socket.connect(remote)?;
        self.socket = socket;
        self.core.local = local;
        self.timeout = 0;
        let now = self.core.rebound();
        self.flush(now);
        Ok(())
    }
    /// Rebind by itself once the server has been silent for this long while
    /// owing a reply, then with backoff. It keeps the local IP and takes any port.
    /// `None` disables it. Clients that bind port 0 start with one second, others with
    /// `None`.
    pub fn set_auto_rebind(&mut self, after: Option<time::Duration>) {
        self.core.set_auto_rebind(after);
    }
    /// Run whatever is due at `now`.
    #[cold]
    fn attend(&mut self, now: Instant, sink: impl FnMut(Event<'_>)) {
        if self.core.timers(now, sink) {
            // Without any network this fails, and the next try comes later.
            let _ = self.rebind(self.core.elsewhere());
        }
        self.flush(now);
    }

    fn transmit(&self, n: usize, to: SocketAddr) {
        let connected = self.core.remote.is_some();
        transmit(&self.socket, &self.core.tx[..n], to, connected);
    }
    fn flush(&mut self, now: Instant) {
        while let Some((n, to)) = self.core.endpoint.poll_transmit_at(now, &mut self.core.tx) {
            self.transmit(n, to);
        }
    }

    /// Send a message now if congestion control allows, else queue it.
    pub fn send(&mut self, id: ConnId, channel: u8, payload: &[u8]) -> io::Result<()> {
        let now = self.core.clock.now();
        self.core.recent = Some(now);
        let (socket, connected) = (&self.socket, self.core.remote.is_some());
        let tx = &mut self.core.tx;
        let (sent, _) = self
            .core
            .endpoint
            .send_at(now, id, channel, payload, false, tx, |data, to| {
                transmit(socket, data, to, connected)
            })
            .map_err(send_error)?;
        if sent == Sent::Queued {
            self.flush(now);
        }
        Ok(())
    }

    /// End a session and tell the peer.
    pub fn close(&mut self, id: ConnId, code: u16) -> io::Result<()> {
        self.core.endpoint.close(id, code);
        self.flush(self.core.clock.now());
        Ok(())
    }

    /// Wait up to `wait` for one datagram or timer and hand its events to `sink`.
    pub fn poll(
        &mut self,
        wait: time::Duration,
        mut sink: impl FnMut(Event<'_>),
    ) -> io::Result<()> {
        let now = self.core.start();
        if !self.core.at_rest(now) {
            let mut told = false;
            self.attend(now, |e| {
                told = true;
                sink(e);
            });
            if told {
                // The caller may be waiting for just this, and nothing else may ever come.
                return Ok(());
            }
        }
        if !self.busy {
            let until = self.core.deadline().saturating_duration_since(now);
            let until = until.min(wait.into());
            if WAITS_FIRST {
                wait_readable(&self.socket, until.into())?;
            } else {
                self.set_blocking(true)?;
                self.set_timeout(until)?;
            }
        }
        self.take(sink).map(drop)
    }

    /// Take one datagram if one is there, and run the timers if not, without ever waiting.
    /// True if there was one, so call this until it says false. For loops with a rhythm of
    /// their own, such as the frames of a game. Between the calls no timer runs and no answer
    /// leaves, so call it often: at 60 frames a second everything takes up to 17 ms longer.
    pub fn poll_ready(&mut self, mut sink: impl FnMut(Event<'_>)) -> io::Result<bool> {
        self.set_blocking(false)?;
        let now = self.core.start();
        if !self.core.at_rest(now) {
            // Also while datagrams never stop coming.
            self.attend(now, &mut sink);
        }
        self.take(sink)
    }
    /// Read a datagram and handle it, or else run the timers.
    fn take(&mut self, sink: impl FnMut(Event<'_>)) -> io::Result<bool> {
        let (n, from) = match self.receive() {
            Ok(got) => got,
            Err(e) if is_quiet(&e) => {
                self.attend(self.core.clock.now(), sink);
                return Ok(!is_empty(&e));
            }
            Err(e) => return Err(e),
        };
        let c = &mut self.core;
        let now = c.clock.now();
        if let Some(n) = c
            .endpoint
            .receive_at(now, from, &mut c.rx[..n], &mut c.tx, sink)
        {
            self.transmit(n, from);
        }
        self.flush(now);
        Ok(true)
    }
    fn receive(&mut self) -> io::Result<(usize, SocketAddr)> {
        let rx = &mut self.core.rx[..];
        match self.core.remote {
            Some(from) => Ok((self.socket.recv(rx)?, from)),
            None => self.socket.recv_from(rx),
        }
    }
    /// Round down to a power of two milliseconds so the timeout rarely changes.
    /// Waking early is harmless, and each change costs a system call.
    fn set_timeout(&mut self, until: Duration) -> io::Result<()> {
        let ms = (until.as_micros() / 1000).clamp(1, 1 << 16);
        let wanted = 1 << ms.ilog2();
        if wanted < self.timeout || wanted >= self.timeout * 4 {
            self.timeout = wanted;
            self.socket
                .set_read_timeout(Some(time::Duration::from_millis(wanted)))?;
        }
        Ok(())
    }
}

fn send_error(e: SendError) -> io::Error {
    let kind = match e {
        SendError::NotConnected => ErrorKind::NotConnected,
        SendError::Full => ErrorKind::WouldBlock,
        SendError::UnknownChannel | SendError::TooLarge => ErrorKind::InvalidInput,
    };
    io::Error::new(kind, e)
}
/// A failed send counts as packet loss, whatever the error. Its destination may be
/// a spoofed source address the kernel refuses, which must not stop a server.
fn lossy(_: io::Result<usize>) {}
/// Whether nothing waits after this [quiet](is_quiet) error. Others, like a datagram that is too
/// large or the news that a peer is gone, took their place in the queue, and more may wait.
fn is_empty(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        ErrorKind::WouldBlock
            | ErrorKind::TimedOut
            | ErrorKind::Interrupted
            | ErrorKind::HostUnreachable
            | ErrorKind::NetworkUnreachable
            | ErrorKind::NetworkDown
    )
}
/// Errors that a stranger can cause must not stop a driver. ICMP errors are
/// unauthenticated hints, and Windows reports a datagram longer than the buffer as an
/// error where other systems cut it short.
fn is_quiet(e: &io::Error) -> bool {
    const WSAEMSGSIZE: i32 = 10040;
    const WSAENETRESET: i32 = 10052;
    if cfg!(windows) && matches!(e.raw_os_error(), Some(WSAEMSGSIZE | WSAENETRESET)) {
        return true;
    }
    // Linux hands ICMP errors to connected sockets. EACCES, ENONET, EPROTO, EMSGSIZE,
    // ENOPROTOOPT and EHOSTDOWN have no portable kind of their own. EMSGSIZE is the answer
    // of a router to a probe for larger datagrams.
    const ICMP: [i32; 6] = [13, 64, 71, 90, 92, 112];
    if cfg!(any(target_os = "linux", target_os = "android"))
        && e.raw_os_error().is_some_and(|code| ICMP.contains(&code))
    {
        return true;
    }
    // The same on systems with a BSD heritage: EMSGSIZE, ENOPROTOOPT and EHOSTDOWN.
    const BSD: [i32; 3] = [40, 42, 64];
    if cfg!(any(target_vendor = "apple", target_os = "freebsd"))
        && e.raw_os_error().is_some_and(|code| BSD.contains(&code))
    {
        return true;
    }
    matches!(
        e.kind(),
        ErrorKind::WouldBlock
            | ErrorKind::TimedOut
            | ErrorKind::Interrupted
            | ErrorKind::ConnectionRefused
            | ErrorKind::ConnectionReset
            | ErrorKind::HostUnreachable
            | ErrorKind::NetworkUnreachable
            | ErrorKind::NetworkDown
    )
}

#[cfg(feature = "tokio")]
pub use self::with_tokio::{AsyncSocket, Wait};

#[cfg(feature = "tokio")]
mod with_tokio {
    use super::*;
    use crate::batch::{self, Batch, try_transmit};
    use std::{future::Future, future::poll_fn, pin::Pin, sync::Arc, task::Poll};
    use tokio::time::Sleep;

    fn async_bind(local: SocketAddr) -> io::Result<tokio::net::UdpSocket> {
        let socket = bind(local)?;
        socket.set_nonblocking(true)?;
        tokio::net::UdpSocket::from_std(socket)
    }

    /// Tokio driver. One task owns it; there is no hand-off between tasks to wait for.
    pub struct AsyncSocket {
        core: Core,
        /// Shared with every [`Wait`].
        socket: Arc<tokio::net::UdpSocket>,
        batch: Batch,
        sleep: Pin<Box<Sleep>>,
        /// When `sleep` fires.
        armed: Instant,
    }

    /// See [`AsyncSocket::wait`].
    pub struct Wait {
        socket: Arc<tokio::net::UdpSocket>,
        until: Option<time::Instant>,
    }
    impl Wait {
        /// Returns once a datagram may be there. Cancelling it loses nothing.
        pub async fn readable(&self) -> io::Result<()> {
            self.socket.readable().await
        }
        /// When to call [`AsyncSocket::recv_now`] even if nothing comes. Often far away. `None`
        /// is at once, without a wait: something is left to be sent.
        pub fn until(&self) -> Option<time::Instant> {
            self.until
        }
    }

    impl AsyncSocket {
        /// Accept sessions on `local`. A socket on `[::]` takes IPv4 as well.
        pub async fn listen(local: SocketAddr, config: Config) -> io::Result<Self> {
            Self::on(async_bind(local)?, local, config)
        }
        /// The same on a socket that is bound and not connected, for example one that a
        /// router lets through already. Dial from it with [`Endpoint::connect`].
        pub fn from_std(socket: UdpSocket, config: Config) -> io::Result<Self> {
            let _ = velark_sys::udp::set_receive_buffer(&socket, RECEIVE_BUFFER);
            socket.set_nonblocking(true)?;
            let local = socket.local_addr()?;
            Self::on(tokio::net::UdpSocket::from_std(socket)?, local, config)
        }
        /// Give the socket back. Sessions end without a word to the peers.
        pub fn into_std(self) -> io::Result<UdpSocket> {
            // Only a `Wait` that is still in use can hold it too.
            let socket = Arc::into_inner(self.socket).ok_or(ErrorKind::ResourceBusy)?;
            socket.into_std()
        }
        fn on(
            socket: tokio::net::UdpSocket,
            local: SocketAddr,
            config: Config,
        ) -> io::Result<Self> {
            Ok(Self {
                core: Core::new(config, local)?,
                batch: Batch::new(),
                socket: Arc::new(socket),
                sleep: Box::pin(tokio::time::sleep(time::Duration::ZERO)),
                armed: Instant::FAR,
            })
        }
        /// Bind `local` and establish a session with the holder of `peer` at `remote`.
        pub async fn connect(
            local: SocketAddr,
            remote: SocketAddr,
            peer: PublicKey,
            config: Config,
        ) -> io::Result<(Self, ConnId)> {
            Self::open(local, remote, peer, config, None).await
        }
        /// The same with fewer round trips, see [`Endpoint::connect_early`].
        pub async fn connect_early(
            local: SocketAddr,
            remote: SocketAddr,
            peer: PublicKey,
            config: Config,
            token: Option<ResumeToken>,
            early: Option<(u8, &[u8])>,
        ) -> io::Result<(Self, ConnId)> {
            Self::open(local, remote, peer, config, Some((token, early))).await
        }
        async fn open(
            local: SocketAddr,
            remote: SocketAddr,
            peer: PublicKey,
            config: Config,
            first: Option<First<'_>>,
        ) -> io::Result<(Self, ConnId)> {
            let mut this = Self::listen(local, config).await?;
            this.socket.connect(remote).await?;
            this.core.remote = Some(remote);
            let id = this.core.dial(peer, first)?;
            this.send_due(this.core.clock.now()).await;
            let mut outcome = None;
            while outcome.is_none() {
                this.recv(|e| match e {
                    Event::Connected { .. } => outcome = Some(Ok(id)),
                    Event::Closed { reason, .. } => outcome = Some(Err(refused(reason))),
                    Event::Message { .. } => {}
                })
                .await?;
            }
            outcome.unwrap_or_else(|| Err(ErrorKind::TimedOut.into()))?;
            Ok((this, id))
        }
        /// The address that the socket is bound to.
        pub fn local_addr(&self) -> io::Result<SocketAddr> {
            self.socket.local_addr()
        }
        /// The protocol behind the socket, for its settings, keys and counters.
        pub fn endpoint(&mut self) -> &mut Endpoint {
            &mut self.core.endpoint
        }

        /// Move a dialed session to a new socket bound to `local`, for example
        /// after the device changed networks. The server follows after one round
        /// trip and unacknowledged reliable data is sent again. Use
        /// `0.0.0.0:0` or `[::]:0` to let the system choose. On error the old
        /// socket stays in use.
        pub async fn rebind(&mut self, local: SocketAddr) -> io::Result<()> {
            let remote = self.core.remote.ok_or(ErrorKind::NotConnected)?;
            let socket = async_bind(local)?;
            socket.connect(remote).await?;
            // Its options belong to one socket. A datagram it still held counts as lost.
            self.batch.restart(&socket);
            self.socket = Arc::new(socket);
            self.core.local = local;
            let now = self.core.rebound();
            self.send_due(now).await;
            Ok(())
        }
        /// Rebind by itself once the server has been silent for this long while
        /// owing a reply, then with backoff. It keeps the local IP and takes any port.
        /// `None` disables it. Clients that bind port 0 start with one second, others with
        /// `None`.
        pub fn set_auto_rebind(&mut self, after: Option<time::Duration>) {
            self.core.set_auto_rebind(after);
        }
        /// Run whatever is due at `now`.
        #[cold]
        fn attend(
            &mut self,
            now: Instant,
            sink: impl FnMut(Event<'_>),
        ) -> impl Future<Output = ()> {
            let silent = self.core.timers(now, sink);
            async move {
                if silent {
                    // Without any network this fails, and the next try comes later.
                    let _ = self.rebind(self.core.elsewhere()).await;
                }
                self.send_due(now).await;
            }
        }

        async fn transmit(&self, n: usize, to: SocketAddr) {
            let connected = self.core.remote.is_some();
            batch::transmit(&self.socket, &self.core.tx[..n], to, connected).await;
        }
        async fn send_due(&mut self, now: Instant) {
            self.send_out(now, false).await;
        }
        async fn send_out(&mut self, now: Instant, all: bool) {
            let Self {
                core,
                socket,
                batch,
                ..
            } = self;
            let connected = core.remote.is_some();
            batch
                .flush(now, &mut core.endpoint, socket, connected, all)
                .await;
        }

        /// Send a message now if congestion control allows, else queue it.
        /// Cancelling this future may lose the message on an unreliable channel.
        pub async fn send(&mut self, id: ConnId, channel: u8, payload: &[u8]) -> io::Result<()> {
            let now = self.core.clock.now();
            self.core.recent = Some(now);
            let (socket, connected) = (&self.socket, self.core.remote.is_some());
            let mut full = false;
            let tx = &mut self.core.tx;
            let (sent, to) = self
                .core
                .endpoint
                .send_at(now, id, channel, payload, false, tx, |data, to| {
                    full = !try_transmit(socket, data, to, connected);
                })
                .map_err(send_error)?;
            match sent {
                Sent::Datagram(n) if full => self.transmit(n, to).await,
                Sent::Datagram(_) => {}
                Sent::Queued => self.send_due(now).await,
            }
            Ok(())
        }

        /// Take a message but send nothing yet. Messages for one session that are
        /// queued before the next [`AsyncSocket::flush`] share datagrams where they fit.
        /// Limits, errors and congestion control are as with [`AsyncSocket::send`].
        /// A call to [`AsyncSocket::recv`] may send them too.
        pub fn queue(&mut self, id: ConnId, channel: u8, payload: &[u8]) -> io::Result<()> {
            let now = self.core.clock.now();
            // It would become the time of sending, if the next call to `recv` sends this.
            self.core.recent = None;
            let tx = &mut self.core.tx;
            self.core
                .endpoint
                .send_at(now, id, channel, payload, true, tx, |_, _| {})
                .map(drop)
                .map_err(send_error)
        }
        /// Send what is queued, as far as congestion control allows. With much of it, this
        /// stops after about 0.1 ms, so that what arrives does not wait. The next call to this or
        /// to [`AsyncSocket::recv`] goes on.
        /// Cancelling this future may lose messages on unreliable channels.
        pub async fn flush(&mut self) -> io::Result<()> {
            self.flush_as(false).await
        }
        /// As [`AsyncSocket::flush`], but without stopping early. For a caller of
        /// [`AsyncSocket::try_recv`] that has stopped although more was waiting. If it sent only
        /// a little after that, a flood would leave it next to no time for sending.
        pub async fn flush_all(&mut self) -> io::Result<()> {
            self.flush_as(true).await
        }
        async fn flush_as(&mut self, all: bool) -> io::Result<()> {
            let now = self.core.clock.now();
            self.core.recent = Some(now);
            self.send_out(now, all).await;
            Ok(())
        }

        /// Like [`AsyncSocket::send`], but never waits for the kernel. False if something is
        /// left to be sent: call [`AsyncSocket::flush`] soon.
        pub fn try_send(&mut self, id: ConnId, channel: u8, payload: &[u8]) -> io::Result<bool> {
            if self.batch.holds_back() {
                // What the kernel had no room for goes first.
                return self.queue(id, channel, payload).map(|()| false);
            }
            let now = self.core.clock.now();
            self.core.recent = Some(now);
            let (socket, connected) = (&self.socket, self.core.remote.is_some());
            let mut full = false;
            let tx = &mut self.core.tx;
            let (sent, to) = self
                .core
                .endpoint
                .send_at(now, id, channel, payload, false, tx, |data, to| {
                    full = !try_transmit(socket, data, to, connected);
                })
                .map_err(send_error)?;
            Ok(match sent {
                Sent::Datagram(n) if full => {
                    self.batch.hold_back(&self.core.tx[..n], to);
                    false
                }
                Sent::Datagram(_) => true,
                Sent::Queued => self.try_flush(),
            })
        }
        /// Like [`AsyncSocket::flush`], but never waits and sends a few datagrams at most, one
        /// by one. False if there may be more: call `flush` soon.
        pub fn try_flush(&mut self) -> bool {
            let now = self.core.clock.now();
            self.core.recent = Some(now);
            let connected = self.core.remote.is_some();
            let endpoint = &mut self.core.endpoint;
            self.batch.try_flush(now, endpoint, &self.socket, connected)
        }

        /// End a session and tell the peer. What was queued is sent first, as far as
        /// congestion control allows.
        pub async fn close(&mut self, id: ConnId, code: u16) -> io::Result<()> {
            self.send_out(self.core.clock.now(), true).await;
            self.core.endpoint.close(id, code);
            self.send_out(self.core.clock.now(), true).await;
            Ok(())
        }

        /// Wait for datagrams or a timer and hand their events to `sink`. One call takes
        /// everything that has arrived, up to a limit, so expect several events.
        ///
        /// Cancel safe: events are delivered as soon as datagrams are taken from
        /// the kernel. Use it in `tokio::select!` with application work.
        pub async fn recv(&mut self, mut sink: impl FnMut(Event<'_>)) -> io::Result<()> {
            let now = self.core.start();
            let mut told = false;
            if self.batch.more || !self.core.at_rest(now) {
                let sink = |e: Event<'_>| {
                    told = true;
                    sink(e);
                };
                self.attend(now, sink).await;
            }
            if told {
                // The caller may be waiting for just this, and nothing else may ever come.
                return Ok(());
            }
            let at = match self.batch.more {
                true => now,
                false => self.core.deadline(),
            };
            let mut now = None;
            let result = loop {
                if !self.ready(at).await? {
                    let now = self.core.clock.now();
                    self.attend(now, sink).await;
                    return Ok(());
                }
                let result = self.take_batch(&mut now, &mut sink);
                // Readiness is a guess until a call has failed.
                if !matches!(&result, Err(e) if e.kind() == ErrorKind::WouldBlock) {
                    break result;
                }
            };
            match result {
                Err(e) if !is_quiet(&e) => return Err(e),
                _ => {}
            }
            if let Some(now) = now {
                self.send_due(now).await;
            }
            Ok(())
        }
        /// What [`AsyncSocket::recv`] would wait for, for a program in which several threads
        /// share the socket behind a lock. One of them waits here without the lock, takes it,
        /// and calls [`AsyncSocket::recv_now`]. Meanwhile the others can send.
        ///
        /// Ask again after every use of the socket, which can bring the time forward.
        pub fn wait(&self) -> Wait {
            Wait {
                socket: self.socket.clone(),
                until: match self.batch.more || self.core.endpoint.has_due() {
                    // Such as the first packet of a dial.
                    true => None,
                    false => Some(self.core.clock.show(self.core.deadline())),
                },
            }
        }
        /// Like [`AsyncSocket::recv`], but does not wait for datagrams or timers. False if no
        /// datagram was there. Only then does [`Wait::readable`] wait for the next one.
        pub async fn recv_now(&mut self, mut sink: impl FnMut(Event<'_>)) -> io::Result<bool> {
            // Before the timers: what waits here may be what they are about, and an
            // acknowledgement that is due can also cover it.
            let mut now = None;
            let found = match self.take_batch(&mut now, &mut sink) {
                Err(e) if e.kind() == ErrorKind::WouldBlock => false,
                Err(e) if !is_quiet(&e) => return Err(e),
                _ => true,
            };
            let now = now.unwrap_or_else(|| self.core.clock.now());
            if self.batch.more || !self.core.at_rest(now) {
                self.attend(now, sink).await;
            }
            Ok(found)
        }
        /// Take what has already arrived, without waiting and without sending, and hand
        /// its events to `sink`. Returns false once nothing is there.
        ///
        /// A server that calls this until it is done, or some number of times, and only
        /// then queues and flushes, puts what it has for one peer into fewer datagrams.
        /// Follow it with [`AsyncSocket::flush`], or with `recv`, so that
        /// acknowledgements leave.
        pub fn try_recv(&mut self, mut sink: impl FnMut(Event<'_>)) -> io::Result<bool> {
            match self.take_batch(&mut None, &mut sink) {
                Err(e) if e.kind() == ErrorKind::WouldBlock => Ok(false),
                Err(e) if !is_quiet(&e) => Err(e),
                _ => Ok(true),
            }
        }
        /// Receive what one call to the kernel gives. `now` is read for the first datagram.
        #[inline]
        fn take_batch(
            &mut self,
            now: &mut Option<Instant>,
            sink: &mut impl FnMut(Event<'_>),
        ) -> io::Result<()> {
            let Self {
                core,
                socket,
                batch,
                ..
            } = self;
            batch.receive(socket, |from, datagram| {
                let now = *now.get_or_insert_with(|| core.clock.now());
                // The peer may be dialed by an address it does not answer from, such
                // as the wildcard. The kernel already checked the source.
                let from = core.remote.unwrap_or(from);
                let reply = core
                    .endpoint
                    .receive_at(now, from, datagram, &mut core.tx, &mut *sink);
                if let Some(n) = reply {
                    // Only handshakes and lost goodbyes are answered here. A full buffer loses one.
                    lossy(socket.try_send_to(&core.tx[..n], from));
                }
            })
        }
        /// Wait for a datagram, or return false at `at`.
        async fn ready(&mut self, at: Instant) -> io::Result<bool> {
            let Self {
                core,
                socket,
                sleep,
                armed,
                ..
            } = self;
            poll_fn(|cx| {
                if let Poll::Ready(result) = socket.poll_recv_ready(cx) {
                    return Poll::Ready(result.map(|()| true));
                }
                // An earlier pending wake-up is harmless, so avoid touching the timer.
                if *armed > at || sleep.is_elapsed() {
                    *armed = at;
                    let at = tokio::time::Instant::from_std(core.clock.show(at));
                    sleep.as_mut().reset(at);
                }
                sleep.as_mut().poll(cx).map(|()| Ok(false))
            })
            .await
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::{ChannelConfig, Identity};

        // Their handshakes fit into the receive buffer of every system.
        const SESSIONS: usize = 40;
        const LONG: time::Duration = time::Duration::from_secs(10);

        /// A socket that has much to send to the other one, and stops as early as it can.
        async fn with_much_to_send() -> (AsyncSocket, tokio::net::UdpSocket) {
            let keys = || Identity::generate().unwrap();
            let any = SocketAddr::from(([127, 0, 0, 1], 0));
            let peer = tokio::net::UdpSocket::bind(any).await.unwrap();
            let config = Config::new(keys(), vec![ChannelConfig::latest(1)]);
            let mut socket = AsyncSocket::listen(any, config).await.unwrap();
            socket.batch.share = time::Duration::ZERO;
            for _ in 0..SESSIONS {
                let (now, to) = (time::Instant::now(), peer.local_addr().unwrap());
                let dialed = socket.endpoint().connect(now, to, keys().public());
                assert!(dialed.is_some());
            }
            (socket, peer)
        }

        #[tokio::test]
        async fn all_is_sent_if_that_is_wanted() {
            let (mut socket, _peer) = with_much_to_send().await;
            socket.flush_all().await.unwrap();
            assert!(!socket.batch.more);
        }

        /// A flush of much stops, and `recv` goes on with it, though nothing arrives that would
        /// wake it. If it waited, the handshakes would be sent again.
        #[tokio::test]
        async fn what_a_flush_leaves_is_sent_without_a_wait() {
            let (mut socket, peer) = with_much_to_send().await;
            let (mut buffer, mut count) = ([0; 2048], 0);
            let mut arrived = || {
                while peer.try_recv_from(&mut buffer).is_ok() {
                    count += 1;
                }
                count
            };
            socket.flush().await.unwrap();
            assert!(socket.batch.more);
            while socket.batch.more {
                assert!(arrived() < SESSIONS);
                let going_on = tokio::time::timeout(LONG, socket.recv(|_| {}));
                going_on.await.expect("it waits").unwrap();
            }
            while arrived() < SESSIONS {
                let more = tokio::time::timeout(LONG, peer.readable());
                more.await.expect("some are missing").unwrap();
            }
            assert_eq!(arrived(), SESSIONS);
        }
    }
}
