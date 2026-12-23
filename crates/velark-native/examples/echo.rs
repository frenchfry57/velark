//! Sequential echo latency: raw UDP, this crate, Quinn, and Velark over Quinn.
//!
//! Every transport keeps one connection open and takes short turns in an order
//! shuffled each round, so background load falls on all of them alike.
//!
//! `echo [runs] [rounds] [payload bytes]`, defaults `5 50 256`.
use std::{
    net::{SocketAddr, UdpSocket},
    thread,
    time::{Duration, Instant},
};
use velark_native::{
    ChannelConfig, Config, ConnId, Event, Identity,
    net::{AsyncSocket, Socket},
};

type Error = Box<dyn std::error::Error + Send + Sync>;
const TURN: usize = 200;
const WARMUP: usize = 20;
const WAIT: Duration = Duration::from_secs(1);
const MAX: usize = 1200;

fn any() -> SocketAddr {
    ([127, 0, 0, 1], 0).into()
}
fn fill(data: &mut [u8], i: usize) {
    data.fill(0x55);
    let n = data.len().min(8);
    data[..n].copy_from_slice(&i.to_be_bytes()[..n]);
}
fn native() -> Result<(Config, Config), Error> {
    let (c, s) = (Identity::generate()?, Identity::generate()?);
    let channels = vec![ChannelConfig::latest(1)];
    let server = Config::new(s, channels.clone()).allow(c.public());
    Ok((Config::new(c, channels), server))
}

/// Holds one received message, as an application buffer would.
struct Inbox {
    from: Option<ConnId>,
    data: [u8; MAX],
    len: usize,
}
impl Inbox {
    fn new() -> Self {
        Self {
            from: None,
            data: [0; MAX],
            len: 0,
        }
    }
    fn put(&mut self, e: Event<'_>) {
        if let Event::Message { conn, payload, .. } = e {
            self.from = Some(conn);
            self.len = payload.len();
            self.data[..self.len].copy_from_slice(payload);
        }
    }
}
async fn take(s: &mut AsyncSocket, b: &mut Inbox) -> Result<ConnId, Error> {
    loop {
        if let Some(id) = b.from.take() {
            return Ok(id);
        }
        s.recv(|e| b.put(e)).await?;
    }
}
fn take_blocking(s: &mut Socket, b: &mut Inbox) -> Result<ConnId, Error> {
    loop {
        if let Some(id) = b.from.take() {
            return Ok(id);
        }
        s.poll(WAIT, |e| b.put(e))?;
    }
}

/// The client side of a transport, plus the server when both share one task.
enum Echo {
    StdUdp(UdpSocket, Option<UdpSocket>),
    StdNative(Box<Socket>, ConnId, Option<Box<Socket>>),
    Udp(tokio::net::UdpSocket, Option<tokio::net::UdpSocket>),
    Native(Box<AsyncSocket>, ConnId, Option<Box<AsyncSocket>>),
    Quinn(quinn::Connection, Option<quinn::Connection>),
    Velark(Box<Framed>, Option<Box<Framed>>),
}
struct Framed(velark::session::Sender, velark::session::Receiver);
impl Framed {
    fn new(c: quinn::Connection) -> Box<Self> {
        let (tx, rx) = velark::session::split(c);
        Box::new(Self(tx, rx))
    }
    async fn recv(&mut self) -> Result<bytes::Bytes, Error> {
        loop {
            if let velark::session::Event::Data(m) = self.1.recv().await? {
                return Ok(m.payload);
            }
        }
    }
    fn send(&mut self, data: &[u8]) -> Result<(), Error> {
        self.0.send(1, velark::wire::Mode::Latest, data)?;
        Ok(())
    }
}

impl Echo {
    async fn exchange(&mut self, data: &[u8]) -> Result<Duration, Error> {
        let mut buf = [0; MAX];
        let mut inbox = Inbox::new();
        let start = Instant::now();
        let (elapsed, ok) = match self {
            Self::StdUdp(a, b) => {
                a.send(data)?;
                if let Some(b) = b {
                    let n = b.recv(&mut buf)?;
                    b.send(&buf[..n])?;
                }
                let n = a.recv(&mut buf)?;
                (start.elapsed(), buf[..n] == *data)
            }
            Self::StdNative(a, id, b) => {
                a.send(*id, 1, data)?;
                if let Some(b) = b {
                    let from = take_blocking(b, &mut inbox)?;
                    b.send(from, 1, &inbox.data[..inbox.len])?;
                }
                take_blocking(a, &mut inbox)?;
                (start.elapsed(), inbox.data[..inbox.len] == *data)
            }
            Self::Udp(a, b) => {
                a.send(data).await?;
                if let Some(b) = b {
                    let n = b.recv(&mut buf).await?;
                    b.send(&buf[..n]).await?;
                }
                let n = a.recv(&mut buf).await?;
                (start.elapsed(), buf[..n] == *data)
            }
            Self::Native(a, id, b) => {
                a.send(*id, 1, data).await?;
                if let Some(b) = b {
                    let from = take(b, &mut inbox).await?;
                    b.send(from, 1, &inbox.data[..inbox.len]).await?;
                }
                take(a, &mut inbox).await?;
                (start.elapsed(), inbox.data[..inbox.len] == *data)
            }
            Self::Quinn(a, b) => {
                a.send_datagram(bytes::Bytes::copy_from_slice(data))?;
                if let Some(b) = b {
                    b.send_datagram(b.read_datagram().await?)?;
                }
                let reply = a.read_datagram().await?;
                (start.elapsed(), reply == data)
            }
            Self::Velark(a, b) => {
                a.send(data)?;
                if let Some(b) = b {
                    let m = b.recv().await?;
                    b.send(&m)?;
                }
                let reply = a.recv().await?;
                (start.elapsed(), reply == data)
            }
        };
        if !ok {
            return Err("echo mismatch".into());
        }
        Ok(elapsed)
    }
}

fn identity() -> Result<velark::tls::Identity, Error> {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
    let key = quinn::rustls::pki_types::PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der());
    Ok(velark::tls::Identity {
        chain: vec![cert.cert.der().clone()],
        key: key.into(),
    })
}
/// Endpoints configured exactly as the Velark crate configures Quinn.
fn quic() -> Result<(velark::transport::Client, velark::transport::Listener), Error> {
    use velark::transport::{Client, Listener, PeerAllowlist};
    let (a, b) = (identity()?, identity()?);
    let (ac, bc) = (a.chain.clone(), b.chain.clone());
    Ok((
        Client::bind_pinned(any(), a, bc.clone(), PeerAllowlist::new(bc))?,
        Listener::bind_pinned(any(), b, ac.clone(), PeerAllowlist::new(ac))?,
    ))
}
async fn quic_pair() -> Result<(quinn::Connection, quinn::Connection), Error> {
    let (client, server) = quic()?;
    let to = server.local_addr()?;
    tokio::try_join!(client.connect(to, "localhost"), server.accept())
}
fn std_pair() -> Result<(UdpSocket, UdpSocket), Error> {
    let (a, b) = (UdpSocket::bind(any())?, UdpSocket::bind(any())?);
    a.connect(b.local_addr()?)?;
    b.connect(a.local_addr()?)?;
    Ok((a, b))
}
fn to_tokio(s: UdpSocket) -> Result<tokio::net::UdpSocket, Error> {
    s.set_nonblocking(true)?;
    Ok(tokio::net::UdpSocket::from_std(s)?)
}

const NAMES: [&str; 6] = [
    "udp/std",
    "native/std",
    "udp/tokio",
    "native/tokio",
    "quinn",
    "velark/quinn",
];

/// Client and server in one task: no wake-ups between threads, so this isolates
/// protocol work. This matches the repository's `latency` example.
async fn inline() -> Result<Vec<Echo>, Error> {
    let (a, b) = std_pair()?;
    let mut all = vec![Echo::StdUdp(a, Some(b))];
    let (c, s) = native()?;
    let key = s.identity.public();
    let mut server = Socket::listen(any(), s)?;
    let to = server.local_addr()?;
    let dial = thread::spawn(move || Socket::connect(any(), to, key, c));
    let mut up = false;
    while !up {
        server.poll(WAIT, |e| up |= matches!(e, Event::Connected { .. }))?;
    }
    let (client, id) = dial.join().map_err(|_| "dial panicked")??;
    all.push(Echo::StdNative(Box::new(client), id, Some(server.into())));

    let (a, b) = std_pair()?;
    all.push(Echo::Udp(to_tokio(a)?, Some(to_tokio(b)?)));
    let (c, s) = native()?;
    let key = s.identity.public();
    let mut server = AsyncSocket::listen(any(), s).await?;
    let to = server.local_addr()?;
    let accept = async {
        let mut up = false;
        while !up {
            server
                .recv(|e| up |= matches!(e, Event::Connected { .. }))
                .await?;
        }
        Ok(())
    };
    let ((client, id), ()) = tokio::try_join!(AsyncSocket::connect(any(), to, key, c), accept)?;
    all.push(Echo::Native(Box::new(client), id, Some(server.into())));
    let (a, b) = quic_pair().await?;
    all.push(Echo::Quinn(a, Some(b)));
    let (a, b) = quic_pair().await?;
    all.push(Echo::Velark(Framed::new(a), Some(Framed::new(b))));
    Ok(all)
}

/// Run a server on its own thread and Tokio runtime until the process exits.
fn serve<F>(server: impl FnOnce() -> F + Send + 'static)
where
    F: Future<Output = Result<(), Error>>,
{
    thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build();
        // Servers fail when the client side goes away at the end of a run.
        let _ = rt.map(|rt| rt.block_on(server()));
    });
}

/// Server on its own thread, so every direction includes a scheduler wake-up.
async fn threads() -> Result<Vec<Echo>, Error> {
    let (a, b) = std_pair()?;
    thread::spawn(move || {
        let mut buf = [0; MAX];
        while let Ok(n) = b.recv(&mut buf) {
            if b.send(&buf[..n]).is_err() {
                break;
            }
        }
    });
    let mut all = vec![Echo::StdUdp(a, None)];

    let (c, s) = native()?;
    let key = s.identity.public();
    let mut server = Socket::listen(any(), s)?;
    let to = server.local_addr()?;
    thread::spawn(move || {
        let mut inbox = Inbox::new();
        while let Ok(from) = take_blocking(&mut server, &mut inbox) {
            if server.send(from, 1, &inbox.data[..inbox.len]).is_err() {
                break;
            }
        }
    });
    let (client, id) = Socket::connect(any(), to, key, c)?;
    all.push(Echo::StdNative(Box::new(client), id, None));

    let (a, b) = std_pair()?;
    serve(move || async move {
        let b = to_tokio(b)?;
        let mut buf = [0; MAX];
        loop {
            let n = b.recv(&mut buf).await?;
            b.send(&buf[..n]).await?;
        }
    });
    all.push(Echo::Udp(to_tokio(a)?, None));

    let (c, s) = native()?;
    let key = s.identity.public();
    let (tx, rx) = std::sync::mpsc::channel();
    serve(move || async move {
        let mut server = AsyncSocket::listen(any(), s).await?;
        tx.send(server.local_addr()?)?;
        let mut inbox = Inbox::new();
        loop {
            let from = take(&mut server, &mut inbox).await?;
            server.send(from, 1, &inbox.data[..inbox.len]).await?;
        }
    });
    let (client, id) = AsyncSocket::connect(any(), rx.recv()?, key, c).await?;
    all.push(Echo::Native(Box::new(client), id, None));

    for framed in [false, true] {
        use velark::transport::{Client, Listener, PeerAllowlist};
        let (a, b) = (identity()?, identity()?);
        let (ac, bc) = (a.chain.clone(), b.chain.clone());
        let (tx, rx) = std::sync::mpsc::channel();
        serve(move || async move {
            let allow = PeerAllowlist::new(ac.clone());
            let server = Listener::bind_pinned(any(), b, ac, allow)?;
            tx.send(server.local_addr()?)?;
            let c = server.accept().await?;
            if framed {
                let mut f = Framed::new(c);
                loop {
                    let m = f.recv().await?;
                    f.send(&m)?;
                }
            }
            loop {
                c.send_datagram(c.read_datagram().await?)?;
            }
        });
        let client = Client::bind_pinned(any(), a, bc.clone(), PeerAllowlist::new(bc))?;
        let c = client.connect(rx.recv()?, "localhost").await?;
        all.push(if framed {
            Echo::Velark(Framed::new(c), None)
        } else {
            Echo::Quinn(c, None)
        });
    }
    Ok(all)
}

/// Nearest-rank percentile in microseconds.
fn rank(sorted: &[Duration], p: f64) -> f64 {
    let i = (sorted.len() as f64 * p).ceil() as usize;
    sorted[i.clamp(1, sorted.len()) - 1].as_secs_f64() * 1e6
}
fn table(title: &str, samples: &mut [Vec<Duration>]) {
    println!("\n{title}\n| transport | n | p50 | p95 | p99 | p99.9 |\n|---|--:|--:|--:|--:|--:|");
    for (name, s) in NAMES.iter().zip(samples) {
        s.sort_unstable();
        println!(
            "| {name} | {} | {:.2} | {:.2} | {:.2} | {:.2} |",
            s.len(),
            rank(s, 0.5),
            rank(s, 0.95),
            rank(s, 0.99),
            rank(s, 0.999)
        );
    }
}

async fn run(all: &mut [Echo], rounds: usize, size: usize) -> Result<Vec<Vec<Duration>>, Error> {
    let mut samples = vec![Vec::with_capacity(rounds * TURN); all.len()];
    let mut data = vec![0; size];
    let mut order: Vec<usize> = (0..all.len()).collect();
    let mut x = u64::from(std::process::id()) << 20 | 1;
    for _ in 0..rounds {
        for i in (1..order.len()).rev() {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            order.swap(i, x as usize % (i + 1));
        }
        for &t in &order {
            for i in 0..WARMUP + TURN {
                fill(&mut data, i);
                let d = tokio::time::timeout(WAIT * 5, all[t].exchange(&data))
                    .await
                    .map_err(|_| format!("{} stalled", NAMES[t]))??;
                if i >= WARMUP {
                    samples[t].push(d);
                }
            }
        }
    }
    Ok(samples)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let arg = |i, default| {
        std::env::args()
            .nth(i)
            .map_or(Ok(default), |a| a.parse::<usize>())
    };
    let (runs, rounds, size) = (arg(1, 5)?, arg(2, 50)?, arg(3, 256)?);
    if runs == 0 || rounds == 0 || size > velark::wire::MAX_PAYLOAD {
        return Err("runs and rounds must be positive, payload at most 1100".into());
    }
    println!("payload {size} B, {runs} runs x {rounds} rounds x {TURN} echoes, microseconds");
    for name in ["inline", "threads"] {
        let mut pooled = vec![Vec::new(); NAMES.len()];
        for r in 1..=runs {
            let mut all = if name == "inline" {
                inline().await?
            } else {
                threads().await?
            };
            let mut samples = run(&mut all, rounds, size).await?;
            table(&format!("{name}, run {r}"), &mut samples);
            for (p, s) in pooled.iter_mut().zip(samples) {
                p.extend(s);
            }
        }
        table(&format!("{name}, all runs pooled"), &mut pooled);
    }
    Ok(())
}
