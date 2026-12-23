//! One client and one server per transport, each on a thread of its own.
use crate::load::{DEADLINE, Kind, Log, Schedule};
use rusty_enet as enet;
use std::{
    future::Future,
    io,
    net::SocketAddr,
    sync::{Arc, mpsc},
    thread::{self, JoinHandle},
    time::Duration,
};
use tokio::{net::UdpSocket, time};
use velark_native::{ChannelConfig, Config, Event, Identity, net::AsyncSocket};

pub type Error = Box<dyn std::error::Error + Send + Sync>;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Transport {
    /// No repair, no encryption: what the path itself does.
    Udp,
    /// Every packet repeats the two messages before. No encryption, no congestion control.
    UdpRepeating,
    Native,
    /// Voice in datagrams, events on one stream.
    QuinnDatagrams,
    /// Every voice message on a stream of its own, so none waits for another.
    QuinnStreams,
    /// Unreliable, unsequenced voice. Not encrypted.
    EnetUnreliable,
    /// Reliable voice on a channel of its own. Not encrypted.
    EnetReliable,
}
pub const ALL: [Transport; 7] = [
    Transport::Udp,
    Transport::UdpRepeating,
    Transport::Native,
    Transport::QuinnDatagrams,
    Transport::QuinnStreams,
    Transport::EnetUnreliable,
    Transport::EnetReliable,
];
impl Transport {
    pub fn name(self) -> &'static str {
        match self {
            Transport::Udp => "raw UDP",
            Transport::UdpRepeating => "raw UDP, last 3 in each packet",
            Transport::Native => "velark-native",
            Transport::QuinnDatagrams => "Quinn, datagrams",
            Transport::QuinnStreams => "Quinn, stream per message",
            Transport::EnetUnreliable => "ENet, unreliable",
            Transport::EnetReliable => "ENet, reliable",
        }
    }
}

/// Address to bind on this machine.
fn any() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 0))
}
fn run(task: impl Future<Output = Result<(), Error>>) -> Result<(), Error> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(task)
}

/// Everything one endpoint needs besides its transport.
pub struct Job {
    /// Where the client connects: the relay.
    pub to: mpsc::Receiver<SocketAddr>,
    /// Called by the client once connected. Losses begin here.
    pub connected: Box<dyn FnOnce() + Send>,
    pub length: Duration,
    /// Time for the last repairs.
    pub drain: Duration,
}

/// Starts the server, then the client. Returns the server's address at once.
pub fn start(
    kind: Transport,
    job: Job,
    log: Arc<Log>,
) -> Result<(SocketAddr, JoinHandle<Result<(), Error>>), Error> {
    let (tell, address) = mpsc::channel();
    let handle = match kind {
        Transport::Udp | Transport::UdpRepeating => {
            let copies = if kind == Transport::Udp { 1 } else { 3 };
            spawn_server(udp_server(tell, log));
            thread::spawn(move || run(udp_client(copies, job)))
        }
        Transport::Native => {
            let (me, server) = (Identity::generate()?, Identity::generate()?);
            let (allowed, key) = (me.public(), server.public());
            spawn_server(native_server(server, allowed, tell, log));
            thread::spawn(move || run(native_client(me, key, job)))
        }
        Transport::QuinnDatagrams | Transport::QuinnStreams => {
            let cert = rcgen::generate_simple_self_signed(["localhost".to_owned()])?;
            let der = cert.cert.der().clone();
            spawn_server(quinn_server(cert, tell, log));
            let streams = kind == Transport::QuinnStreams;
            thread::spawn(move || run(quinn_client(der, streams, job)))
        }
        Transport::EnetUnreliable | Transport::EnetReliable => {
            let reliable = kind == Transport::EnetReliable;
            spawn_server(enet_server(tell, log));
            thread::spawn(move || run(enet_client(reliable, job)))
        }
    };
    Ok((address.recv()?, handle))
}
/// Servers run until the process ends, waiting for packets.
fn spawn_server(task: impl Future<Output = Result<(), Error>> + Send + 'static) {
    thread::spawn(move || {
        if let Err(e) = run(task) {
            eprintln!("server ended: {e}");
        }
    });
}

async fn udp_server(tell: mpsc::Sender<SocketAddr>, log: Arc<Log>) -> Result<(), Error> {
    let socket = UdpSocket::bind(any()).await?;
    tell.send(socket.local_addr()?)?;
    let mut buf = [0; 2048];
    loop {
        let n = socket.recv(&mut buf).await?;
        let mut rest = &buf[..n];
        while let Some(kind) = Kind::of(rest) {
            log.arrived(&rest[..kind.len()]);
            rest = &rest[kind.len()..];
        }
    }
}
async fn udp_client(copies: usize, job: Job) -> Result<(), Error> {
    let socket = UdpSocket::bind(any()).await?;
    socket.connect(job.to.recv()?).await?;
    (job.connected)();
    let mut plan = Schedule::new(job.length);
    // The latest packet of each kind.
    let mut last = [Vec::new(), Vec::new()];
    while let Some((at, kind)) = plan.next() {
        time::sleep_until(at.into()).await;
        let packet = &mut last[kind as usize - 1];
        packet.splice(0..0, plan.take(kind));
        packet.truncate(copies * kind.len());
        socket.send(packet).await?;
    }
    time::sleep(job.drain).await;
    Ok(())
}

fn channels() -> Vec<ChannelConfig> {
    vec![
        ChannelConfig::unordered(Kind::Voice as u8)
            .priority(0)
            .max_age(DEADLINE),
        ChannelConfig::reliable(Kind::Event as u8).priority(1),
    ]
}
async fn native_server(
    me: Identity,
    client: velark_native::PublicKey,
    tell: mpsc::Sender<SocketAddr>,
    log: Arc<Log>,
) -> Result<(), Error> {
    let mut socket = AsyncSocket::listen(any(), Config::new(me, channels()).allow(client)).await?;
    tell.send(socket.local_addr()?)?;
    loop {
        socket
            .recv(|e| {
                if let Event::Message { payload, .. } = e {
                    log.arrived(payload);
                }
            })
            .await?;
    }
}
async fn native_client(
    me: Identity,
    server: velark_native::PublicKey,
    job: Job,
) -> Result<(), Error> {
    let config = Config::new(me, channels());
    let (mut socket, id) = AsyncSocket::connect(any(), job.to.recv()?, server, config).await?;
    (job.connected)();
    let mut plan = Schedule::new(job.length);
    let mut closed = None;
    while let Some((at, kind)) = plan.next() {
        tokio::select! {
            () = time::sleep_until(at.into()) => {
                socket.send(id, kind as u8, &plan.take(kind)).await?;
            }
            r = socket.recv(|e| if let Event::Closed { reason, .. } = e { closed = Some(reason) }) => r?,
        }
        if let Some(reason) = closed {
            return Err(format!("closed: {reason:?}").into());
        }
    }
    let end = time::Instant::now() + job.drain;
    while let Ok(r) = time::timeout_at(end, socket.recv(|_| {})).await {
        r?;
    }
    Ok(())
}

async fn quinn_server(
    cert: rcgen::CertifiedKey<rcgen::KeyPair>,
    tell: mpsc::Sender<SocketAddr>,
    log: Arc<Log>,
) -> Result<(), Error> {
    let key = quinn::rustls::pki_types::PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der());
    let config = quinn::ServerConfig::with_single_cert(vec![cert.cert.der().clone()], key.into())?;
    let endpoint = quinn::Endpoint::server(config, any())?;
    tell.send(endpoint.local_addr()?)?;
    let conn = endpoint.accept().await.ok_or("no client")?.await?;
    let datagrams = async {
        loop {
            let m = conn.read_datagram().await?;
            log.arrived(&m);
        }
        #[expect(unreachable_code)]
        Ok::<_, Error>(())
    };
    let streams = async {
        loop {
            let mut stream = conn.accept_uni().await?;
            let log = log.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                while let Ok(Some(chunk)) = stream.read_chunk(4096, true).await {
                    buf.extend_from_slice(&chunk.bytes);
                    while let Some(kind) = Kind::of(&buf)
                        && buf.len() >= kind.len()
                    {
                        log.arrived(&buf[..kind.len()]);
                        buf.drain(..kind.len());
                    }
                }
            });
        }
        #[expect(unreachable_code)]
        Ok::<_, Error>(())
    };
    // The client closes the connection when it is done.
    let _ = tokio::try_join!(datagrams, streams);
    Ok(())
}
async fn quinn_client(
    cert: quinn::rustls::pki_types::CertificateDer<'static>,
    streams: bool,
    job: Job,
) -> Result<(), Error> {
    let mut roots = quinn::rustls::RootCertStore::empty();
    roots.add(cert)?;
    let mut endpoint = quinn::Endpoint::client(any())?;
    endpoint.set_default_client_config(quinn::ClientConfig::with_root_certificates(roots.into())?);
    let conn = endpoint.connect(job.to.recv()?, "localhost")?.await?;
    let mut events = conn.open_uni().await?;
    (job.connected)();
    let mut plan = Schedule::new(job.length);
    while let Some((at, kind)) = plan.next() {
        time::sleep_until(at.into()).await;
        let m = plan.take(kind);
        match kind {
            Kind::Event => events.write_all(&m).await?,
            Kind::Voice if streams => {
                let mut stream = conn.open_uni().await?;
                stream.write_all(&m).await?;
                stream.finish()?;
            }
            Kind::Voice => conn.send_datagram(m.into())?,
        }
    }
    time::sleep(job.drain).await;
    Ok(())
}

/// Lets ENet use a socket that Tokio can wait for.
struct EnetSocket(Arc<UdpSocket>);
impl enet::Socket for EnetSocket {
    type Address = SocketAddr;
    type Error = io::Error;
    fn send(&mut self, to: SocketAddr, data: &[u8]) -> io::Result<usize> {
        match self.0.try_send_to(data, to) {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(0),
            r => r,
        }
    }
    fn receive(
        &mut self,
        buf: &mut [u8; enet::MTU_MAX],
    ) -> io::Result<Option<(SocketAddr, enet::PacketReceived)>> {
        match self.0.try_recv_from(buf) {
            Ok((n, from)) => Ok(Some((from, enet::PacketReceived::Complete(n)))),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(None),
            Err(e) => Err(e),
        }
    }
}
type EnetHost = enet::Host<EnetSocket>;
async fn enet_host() -> Result<(EnetHost, Arc<UdpSocket>), Error> {
    let socket = Arc::new(UdpSocket::bind(any()).await?);
    let settings = enet::HostSettings {
        peer_limit: 1,
        channel_limit: 3,
        ..Default::default()
    };
    let host = enet::Host::new(EnetSocket(socket.clone()), settings)
        .map_err(|e| format!("ENet host: {e:?}"))?;
    Ok((host, socket))
}
/// ENet does not say when its next timer is due, so look every millisecond.
async fn enet_wait(socket: &UdpSocket) -> io::Result<()> {
    match time::timeout(Duration::from_millis(1), socket.readable()).await {
        Ok(r) => r,
        Err(_) => Ok(()),
    }
}
async fn enet_server(tell: mpsc::Sender<SocketAddr>, log: Arc<Log>) -> Result<(), Error> {
    let (mut host, socket) = enet_host().await?;
    tell.send(socket.local_addr()?)?;
    loop {
        while let Some(event) = host.service()? {
            if let enet::Event::Receive { packet, .. } = event {
                log.arrived(packet.data());
            }
        }
        enet_wait(&socket).await?;
    }
}
async fn enet_client(reliable: bool, job: Job) -> Result<(), Error> {
    let (mut host, socket) = enet_host().await?;
    let peer = host
        .connect(job.to.recv()?, 3, 0)
        .map_err(|e| format!("ENet connect: {e:?}"))?
        .id();
    while !matches!(host.service()?, Some(enet::Event::Connect { .. })) {
        enet_wait(&socket).await?;
    }
    // By default ENet drops unreliable packets when the round trip varies, 4 % of them
    // even on a clean path from a busy machine, and gives up after a few losses in a
    // row. Interactive applications turn both off.
    host.peer_mut(peer).set_throttle(5000, 32, 0);
    host.peer_mut(peer).set_timeout(1 << 30, 60_000, 60_000);
    (job.connected)();
    let mut plan = Schedule::new(job.length);
    let mut end = None;
    loop {
        while let Some(event) = host.service()? {
            if matches!(event, enet::Event::Disconnect { .. }) {
                return Err("ENet disconnected".into());
            }
        }
        let now = std::time::Instant::now();
        match plan.next() {
            Some((at, kind)) if at <= now => {
                let m = plan.take(kind);
                let packet = if reliable || kind == Kind::Event {
                    enet::Packet::reliable(&m[..])
                } else {
                    enet::Packet::unreliable_unsequenced(&m[..])
                };
                host.peer_mut(peer)
                    .send(kind as u8, &packet)
                    .map_err(|e| format!("ENet send: {e:?}"))?;
                host.flush();
                continue;
            }
            Some((at, _)) => {
                let _ = time::timeout_at(at.into(), enet_wait(&socket)).await;
            }
            None if now >= *end.get_or_insert(now + job.drain) => return Ok(()),
            None => enet_wait(&socket).await?,
        }
    }
}
