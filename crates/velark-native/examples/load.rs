//! Throughput and scale over loopback: this crate against Quinn.
//!
//! Client and server each run on their own thread with a single-threaded Tokio
//! runtime. CPU time covers the whole process: both sides, user and kernel.
//!
//! `load bulk [seconds] [repeats] [largest datagram]` sends one reliable stream in one
//! direction. Both sides look for the largest datagram up to 1452 bytes, or the given size.
//! `load first [one-way delay in ms] [repeats]` dials through a relay that delays every
//! datagram and measures the time until the first message is answered.
//! `load echo [sessions] [rounds] [repeats] [pairs]` echoes a 100-byte datagram on every
//! session, 50 sessions at a time, from one client socket to one server socket. Raw
//! UDP does the same on one unconnected socket pair, as the floor. More than one pair of
//! client and server shows how independent endpoints share the cores.
//! `load tick [peers] [rounds] [repeats]` queues a 100-byte message for each of many peers
//! with addresses of their own and sends them, as a game server does in every step.
use quinn::rustls::pki_types::PrivatePkcs8KeyDer;
use std::{
    future::Future,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};
use velark_native::{ChannelConfig, Config, Event, Identity, net::AsyncSocket};

type Error = Box<dyn std::error::Error + Send + Sync>;
const CHUNK: usize = 16 * 1024;
const SMALL: usize = 100;
/// Sessions with a message in flight at once. More would overflow socket buffers,
/// and Quinn does not repair lost datagrams.
const GROUP: usize = 50;

fn any() -> SocketAddr {
    ([127, 0, 0, 1], 0).into()
}
fn run<T>(f: impl Future<Output = Result<T, Error>>) -> Result<T, Error> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(f)
}
/// CPU time of the whole process, in the kernel's 10 ms ticks.
fn cpu() -> Duration {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let fields = stat.rsplit(')').next().unwrap_or_default();
    let ticks = fields.split_whitespace().skip(11).take(2);
    Duration::from_millis(10 * ticks.filter_map(|t| t.parse::<u64>().ok()).sum::<u64>())
}

fn native(channel: ChannelConfig, sessions: usize) -> Result<(Config, Config), Error> {
    let (c, s) = (Identity::generate()?, Identity::generate()?);
    let mut server = Config::new(s, vec![channel.clone()]).allow(c.public());
    let mut client = Config::new(c, vec![channel]);
    for config in [&mut server, &mut client] {
        config.max_sessions = sessions;
        config.max_datagram = LARGEST.load(Relaxed);
        config.handshakes_per_second = 1_000_000;
        config.max_sessions_per_peer = sessions;
    }
    Ok((client, server))
}

/// Quinn with default settings, except for `LARGEST`, and mutual authentication.
fn transport() -> Arc<quinn::TransportConfig> {
    let mut config = quinn::TransportConfig::default();
    let mut search = quinn::MtuDiscoveryConfig::default();
    search.upper_bound(LARGEST.load(Relaxed) as u16);
    config.mtu_discovery_config(Some(search));
    Arc::new(config)
}
fn quinn_endpoint(server: Option<quinn::ServerConfig>) -> Result<quinn::Endpoint, Error> {
    let mut config = quinn::EndpointConfig::default();
    // The default is 1472, just what the default search needs.
    config.max_udp_payload_size(LARGEST.load(Relaxed).max(1472) as u16)?;
    let socket = std::net::UdpSocket::bind(any())?;
    let runtime = Arc::new(quinn::TokioRuntime);
    Ok(quinn::Endpoint::new(config, server, socket, runtime)?)
}
fn quic() -> Result<(quinn::ClientConfig, quinn::ServerConfig), Error> {
    let identity = || -> Result<velark::tls::Identity, Error> {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
        Ok(velark::tls::Identity {
            chain: vec![cert.cert.der().clone()],
            key: PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()).into(),
        })
    };
    let (c, s) = (identity()?, identity()?);
    let (c_chain, s_chain) = (c.chain.clone(), s.chain.clone());
    let mut server = velark::tls::server(s, c_chain)?;
    server.transport_config(transport()).max_incoming(1 << 16);
    let mut client = velark::tls::client(c, s_chain)?;
    client.transport_config(transport());
    Ok((client, server))
}

#[derive(Default)]
struct Outcome {
    /// Bytes delivered, or echoes completed.
    amount: u64,
    time: Duration,
    cpu: Duration,
}

/// Largest datagram either side may look for in a bulk transfer.
static LARGEST: AtomicUsize = AtomicUsize::new(1452);
/// Bytes that arrived at any bulk receiver.
static RECEIVED: AtomicU64 = AtomicU64::new(0);

/// Measures what arrives between a short warm-up and the end of sending, so that
/// neither start-up nor closing counts.
struct Clock {
    start: Instant,
    length: Duration,
    base: Option<(Instant, Duration, u64)>,
    outcome: Outcome,
}
impl Clock {
    const WARMUP: Duration = Duration::from_millis(300);
    fn new(length: Duration) -> Self {
        Self {
            start: Instant::now(),
            length: length + Self::WARMUP,
            base: None,
            outcome: Outcome::default(),
        }
    }
    fn running(&mut self) -> bool {
        let elapsed = self.start.elapsed();
        if self.base.is_none() && elapsed >= Self::WARMUP {
            self.base = Some((Instant::now(), cpu(), RECEIVED.load(Relaxed)));
        }
        if elapsed < self.length {
            return true;
        }
        if let Some((start, before, received)) = self.base {
            self.outcome = Outcome {
                amount: RECEIVED.load(Relaxed) - received,
                time: start.elapsed(),
                cpu: cpu() - before,
            };
        }
        false
    }
}

fn bulk_native(length: Duration) -> Result<Outcome, Error> {
    let channel = ChannelConfig::reliable(1).window(512).queue_bytes(1 << 20);
    let (client, server) = native(channel, 4)?;
    let key = server.identity.public();
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        run(async move {
            let mut s = AsyncSocket::listen(any(), server).await?;
            tx.send(s.local_addr()?)?;
            let mut stop = false;
            while !stop {
                s.recv(|e| match e {
                    Event::Message { payload, .. } => {
                        RECEIVED.fetch_add(payload.len() as u64, Relaxed);
                    }
                    Event::Closed { .. } => stop = true,
                    Event::Connected { .. } => {}
                })
                .await?;
            }
            Ok(())
        })
    });
    let to = rx.recv()?;
    run(async move {
        let (mut c, id) = AsyncSocket::connect(any(), to, key, client).await?;
        let mut clock = Clock::new(length);
        let data = [7; CHUNK];
        while clock.running() {
            match c.send(id, 1, &data).await {
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => c.recv(|_| {}).await?,
                other => other?,
            }
        }
        c.close(id, 0).await?;
        Ok(clock.outcome)
    })
}

fn bulk_quinn(length: Duration) -> Result<Outcome, Error> {
    let (client, server) = quic()?;
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        run(async move {
            let s = quinn_endpoint(Some(server))?;
            tx.send(s.local_addr()?)?;
            let conn = s.accept().await.ok_or("closed")?.await?;
            let mut stream = conn.accept_uni().await?;
            while let Ok(Some(chunk)) = stream.read_chunk(CHUNK, true).await {
                RECEIVED.fetch_add(chunk.bytes.len() as u64, Relaxed);
            }
            Ok(())
        })
    });
    let to = rx.recv()?;
    run(async move {
        let mut c = quinn_endpoint(None)?;
        c.set_default_client_config(client);
        let conn = c.connect(to, "localhost")?.await?;
        let mut stream = conn.open_uni().await?;
        let mut clock = Clock::new(length);
        let data = [7; CHUNK];
        while clock.running() {
            stream.write_all(&data).await?;
        }
        conn.close(0u32.into(), b"");
        c.wait_idle().await;
        Ok(clock.outcome)
    })
}

fn echo_native(sessions: usize, rounds: usize) -> Result<Outcome, Error> {
    let (client, server) = native(ChannelConfig::unordered(1), sessions)?;
    let key = server.identity.public();
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        run(async move {
            let mut s = AsyncSocket::listen(any(), server).await?;
            tx.send(s.local_addr()?)?;
            let mut messages = Vec::new();
            loop {
                let mut closed = false;
                messages.clear();
                s.recv(|e| match e {
                    Event::Message { conn, payload, .. } => {
                        let mut data = [0; SMALL];
                        data.copy_from_slice(payload);
                        messages.push((conn, data));
                    }
                    Event::Closed { .. } => closed = true,
                    Event::Connected { .. } => {}
                })
                .await?;
                for (id, data) in &messages {
                    s.send(*id, 1, data).await?;
                }
                if closed {
                    return Ok(());
                }
            }
        })
    });
    let to = rx.recv()?;
    run(async move {
        let (mut c, first) = AsyncSocket::connect(any(), to, key, client).await?;
        let mut ids = vec![first];
        while ids.len() < sessions {
            // One at a time, so that the handshake rate limit is not in the way.
            let id = c
                .endpoint()
                .connect(Instant::now(), to, key)
                .ok_or("connect")?;
            let mut up = false;
            while !up {
                c.recv(|e| up |= matches!(e, Event::Connected { .. }))
                    .await?;
            }
            ids.push(id);
        }
        let (mut begin, mut before) = (Instant::now(), cpu());
        for round in 0..rounds + 10 {
            if round == 10 {
                (begin, before) = (Instant::now(), cpu());
            }
            for group in ids.chunks(GROUP) {
                for id in group {
                    c.send(*id, 1, &[7; SMALL]).await?;
                }
                let mut back = 0;
                while back < group.len() {
                    c.recv(|e| back += usize::from(matches!(e, Event::Message { .. })))
                        .await?;
                }
            }
        }
        let (time, cpu) = (begin.elapsed(), cpu() - before);
        for id in ids {
            c.close(id, 0).await?;
        }
        Ok(Outcome {
            amount: (sessions * rounds) as u64,
            time,
            cpu,
        })
    })
}

fn echo_raw(sessions: usize, rounds: usize) -> Result<Outcome, Error> {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        run(async move {
            let s = tokio::net::UdpSocket::bind(any()).await?;
            tx.send(s.local_addr()?)?;
            let mut buf = [0; 1500];
            loop {
                let (n, from) = s.recv_from(&mut buf).await?;
                if n == 0 {
                    return Ok(());
                }
                s.send_to(&buf[..n], from).await?;
            }
        })
    });
    let to = rx.recv()?;
    run(async move {
        let c = tokio::net::UdpSocket::bind(any()).await?;
        let mut buf = [0; 1500];
        let (begin, before) = (Instant::now(), cpu());
        for _ in 0..rounds {
            for left in (1..=sessions).rev().step_by(GROUP) {
                let group = left.min(GROUP);
                for _ in 0..group {
                    c.send_to(&[7; SMALL], to).await?;
                }
                for _ in 0..group {
                    c.recv_from(&mut buf).await?;
                }
            }
        }
        let (time, cpu) = (begin.elapsed(), cpu() - before);
        c.send_to(&[], to).await?;
        Ok(Outcome {
            amount: (sessions * rounds) as u64,
            time,
            cpu,
        })
    })
}

fn echo_quinn(sessions: usize, rounds: usize) -> Result<Outcome, Error> {
    let (client, server) = quic()?;
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        run(async move {
            let s = quinn_endpoint(Some(server))?;
            tx.send(s.local_addr()?)?;
            let mut tasks = Vec::new();
            for _ in 0..sessions {
                let conn = s.accept().await.ok_or("closed")?.await?;
                tasks.push(tokio::spawn(async move {
                    while let Ok(m) = conn.read_datagram().await {
                        let _ = conn.send_datagram(m);
                    }
                }));
            }
            for t in tasks {
                t.await?;
            }
            Ok(())
        })
    });
    let to = rx.recv()?;
    run(async move {
        let mut c = quinn_endpoint(None)?;
        c.set_default_client_config(client);
        let mut all = Vec::new();
        for _ in 0..sessions {
            all.push(c.connect(to, "localhost")?.await?);
        }
        let (mut begin, mut before) = (Instant::now(), cpu());
        for round in 0..rounds + 10 {
            if round == 10 {
                (begin, before) = (Instant::now(), cpu());
            }
            for group in all.chunks(GROUP) {
                for conn in group {
                    conn.send_datagram(bytes::Bytes::from_static(&[7; SMALL]))?;
                }
                for conn in group {
                    conn.read_datagram().await?;
                }
            }
        }
        let (time, cpu) = (begin.elapsed(), cpu() - before);
        for conn in all {
            conn.close(0u32.into(), b"");
        }
        c.wait_idle().await;
        Ok(Outcome {
            amount: (sessions * rounds) as u64,
            time,
            cpu,
        })
    })
}

/// Forwards datagrams between one client and `server`, each `delay` later.
fn slow_path(server: SocketAddr, delay: Duration) -> Result<SocketAddr, Error> {
    use std::net::UdpSocket;
    let (near, far) = (UdpSocket::bind(any())?, UdpSocket::bind(any())?);
    far.connect(server)?;
    let front = near.local_addr()?;
    let client = Arc::new(std::sync::OnceLock::new());
    let known = client.clone();
    let carry = move |from: UdpSocket, to: UdpSocket, up: bool| -> Result<(), Error> {
        from.set_read_timeout(Some(Duration::from_secs(2)))?;
        let (tx, rx) = mpsc::channel::<(Instant, Vec<u8>)>();
        let (learned, known) = (client.clone(), known.clone());
        thread::spawn(move || {
            for (at, data) in rx {
                thread::sleep(at.saturating_duration_since(Instant::now()));
                let _ = match known.get() {
                    Some(client) if !up => to.send_to(&data, client),
                    _ => to.send(&data),
                };
            }
        });
        thread::spawn(move || {
            let mut buf = [0; 2048];
            while let Ok((n, source)) = from.recv_from(&mut buf) {
                if up {
                    learned.get_or_init(|| source);
                }
                let _ = tx.send((Instant::now() + delay, buf[..n].to_vec()));
            }
        });
        Ok(())
    };
    carry(near.try_clone()?, far.try_clone()?, true)?;
    carry(far, near, false)?;
    Ok(front)
}

/// Time from dialing until the answer to the first message is back.
fn first_native(delay: Duration, repeats: usize) -> Result<[Vec<Duration>; 3], Error> {
    let (client, server) = native(ChannelConfig::reliable(1).early(true), 1 << 12)?;
    let key = server.identity.public();
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        run::<()>(async move {
            let mut s = AsyncSocket::listen(any(), server).await?;
            tx.send(s.local_addr()?)?;
            loop {
                let mut asked = None;
                s.recv(|e| {
                    if let Event::Message { conn, .. } = e {
                        asked = Some(conn);
                    }
                })
                .await?;
                if let Some(id) = asked {
                    s.send(id, 1, &[2; SMALL]).await?;
                }
            }
        })
    });
    let to = rx.recv()?;
    run(async move {
        let mut times = [vec![], vec![], vec![]];
        let mut token = None;
        for _ in 0..repeats {
            for (kind, times) in times.iter_mut().enumerate() {
                let path = slow_path(to, delay)?;
                let config = client.clone();
                let begin = Instant::now();
                let ask = [1; SMALL];
                let (mut c, id) = match kind {
                    0 => AsyncSocket::connect(any(), path, key, config).await?,
                    _ => {
                        let token = token.take().filter(|_| kind == 2);
                        let early = Some((1, &ask[..]));
                        AsyncSocket::connect_early(any(), path, key, config, token, early).await?
                    }
                };
                if kind == 0 {
                    c.send(id, 1, &ask).await?;
                }
                let mut answered = false;
                while !answered {
                    c.recv(|e| answered |= matches!(e, Event::Message { .. }))
                        .await?;
                }
                times.push(begin.elapsed());
                token = c.endpoint().resume_token(id);
                c.close(id, 0).await?;
            }
        }
        Ok(times)
    })
}
fn first_quinn(delay: Duration, repeats: usize) -> Result<Vec<Duration>, Error> {
    let (client, server) = quic()?;
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        run::<()>(async move {
            let s = quinn_endpoint(Some(server))?;
            tx.send(s.local_addr()?)?;
            loop {
                let conn = s.accept().await.ok_or("closed")?.await?;
                tokio::spawn(async move {
                    while let Ok(m) = conn.read_datagram().await {
                        let _ = conn.send_datagram(m);
                    }
                });
            }
        })
    });
    let to = rx.recv()?;
    run(async move {
        let mut times = vec![];
        for _ in 0..repeats {
            let path = slow_path(to, delay)?;
            let mut c = quinn_endpoint(None)?;
            c.set_default_client_config(client.clone());
            let begin = Instant::now();
            let conn = c.connect(path, "localhost")?.await?;
            conn.send_datagram(bytes::Bytes::from_static(&[1; SMALL]))?;
            conn.read_datagram().await?;
            times.push(begin.elapsed());
            conn.close(0u32.into(), b"");
        }
        Ok(times)
    })
}
fn first(delay: Duration, repeats: usize) -> Result<(), Error> {
    let [plain, early, token] = first_native(delay, repeats)?;
    let rtt = 2 * delay;
    println!("| first answer, {rtt:?} RTT | median ms | worst ms |\n|---|--:|--:|");
    for (name, mut times) in [
        ("native", plain),
        ("native, early message", early),
        ("native, early message and token", token),
        ("quinn", first_quinn(delay, repeats)?),
    ] {
        times.sort();
        let ms = |t: Duration| t.as_secs_f64() * 1e3;
        let (median, worst) = (times[times.len() / 2], times[times.len() - 1]);
        println!("| {name} | {:.2} | {:.2} |", ms(median), ms(worst));
    }
    Ok(())
}

/// Independent pairs of client and server, each on its own port and two threads. Their
/// rates add up. The CPU time of the process is averaged over their measurements.
fn side_by_side(
    pairs: usize,
    echo: fn(usize, usize) -> Result<Outcome, Error>,
    sessions: usize,
    rounds: usize,
) -> Result<(f64, f64), Error> {
    let all: Vec<_> = (0..pairs)
        .map(|_| thread::spawn(move || echo(sessions, rounds)))
        .collect();
    let (mut rate, mut cpu, mut echoes) = (0.0, 0.0, 0.0);
    for one in all {
        let o = one.join().map_err(|_| "a pair panicked")??;
        rate += o.amount as f64 / o.time.as_secs_f64();
        cpu += o.cpu.as_nanos() as f64 / 1e3 / pairs as f64;
        echoes += o.amount as f64;
    }
    Ok((rate, cpu / echoes))
}
/// What a server needs to send one message to each of `peers`, who all have an address of
/// their own, in ns per message. Then the same with plain UDP.
fn tick(peers: usize, rounds: usize) -> Result<[f64; 2], Error> {
    let (client, server) = native(ChannelConfig::latest(1), peers)?;
    let key = server.identity.public();
    run(async move {
        let mut s = AsyncSocket::listen(any(), server).await?;
        let to = s.local_addr()?;
        let (mut clients, mut ids) = (vec![], vec![]);
        while clients.len() < peers {
            let dial = AsyncSocket::connect(any(), to, key, client.clone());
            let serve = async {
                let before = ids.len();
                while ids.len() == before {
                    s.recv(|e| {
                        if let Event::Connected { conn, .. } = e {
                            ids.push(conn);
                        }
                    })
                    .await?;
                }
                Ok::<_, std::io::Error>(())
            };
            clients.push(tokio::try_join!(dial, serve)?.0.0);
        }
        let mut all = [vec![], vec![]];
        let raw = tokio::net::UdpSocket::bind(any()).await?;
        let mut sinks = vec![];
        for _ in 0..peers {
            let sink = tokio::net::UdpSocket::bind(any()).await?;
            sinks.push((sink.local_addr()?, sink));
        }
        for round in 0..rounds + 10 {
            let begin = Instant::now();
            for id in &ids {
                s.queue(*id, 1, &[7; SMALL])?;
            }
            s.flush().await?;
            let ours = begin.elapsed();
            for c in &mut clients {
                let mut got = false;
                while !got {
                    c.recv(|e| got |= matches!(e, Event::Message { .. }))
                        .await?;
                }
            }
            while s.try_recv(|_| {})? {}
            let begin = Instant::now();
            for (to, _) in &sinks {
                raw.send_to(&[7; SMALL], *to).await?;
            }
            let plain = begin.elapsed();
            for (_, sink) in &sinks {
                sink.recv_from(&mut [0; SMALL]).await?;
            }
            if round >= 10 {
                all[0].push(ours);
                all[1].push(plain);
            }
        }
        Ok(all.map(|mut a| {
            a.sort_unstable();
            a[a.len() / 2].as_nanos() as f64 / peers as f64
        }))
    })
}

fn main() -> Result<(), Error> {
    let args: Vec<String> = std::env::args().collect();
    let number = |i: usize, default| args.get(i).map_or(Ok(default), |s| s.parse::<usize>());
    if args.get(1).is_some_and(|s| s == "first") {
        return first(Duration::from_millis(number(2, 25)? as u64), number(3, 20)?);
    }
    if args.get(1).is_some_and(|s| s == "tick") {
        println!("| a message to each of many peers | ns per message |\n|---|--:|");
        for _ in 0..number(4, 3)? {
            let [ours, plain] = tick(number(2, 100)?, number(3, 1000)?.max(1))?;
            println!("| native | {ours:.0} |\n| raw UDP | {plain:.0} |");
        }
        return Ok(());
    }
    let bulk = args.get(1).is_none_or(|s| s == "bulk");
    if bulk {
        let length = Duration::from_secs(number(2, 3)? as u64);
        LARGEST.store(number(4, 1452)?, Relaxed);
        println!("| bulk transfer | MB/s | CPU ns per kB |\n|---|--:|--:|");
        for _ in 0..number(3, 3)? {
            for (name, f) in [("native", bulk_native as fn(_) -> _), ("quinn", bulk_quinn)] {
                let o = f(length)?;
                let (mb, kb) = (o.amount as f64 / 1e6, o.amount as f64 / 1e3);
                let (rate, cost) = (mb / o.time.as_secs_f64(), o.cpu.as_nanos() as f64 / kb);
                println!("| {name} | {rate:.1} | {cost:.0} |");
            }
        }
    } else {
        let (sessions, rounds) = (number(2, 100)?, number(3, 200)?);
        let pairs = number(5, 1)?.max(1);
        println!(
            "| {pairs} x {sessions} sessions, echo | echoes/s | CPU us per echo |\n|---|--:|--:|"
        );
        for _ in 0..number(4, 3)? {
            for (name, f) in [
                ("native", echo_native as fn(_, _) -> _),
                ("quinn", echo_quinn),
                ("raw UDP", echo_raw),
            ] {
                let (rate, cost) = side_by_side(pairs, f, sessions, rounds)?;
                println!("| {name} | {rate:.0} | {cost:.1} |");
            }
        }
    }
    Ok(())
}
