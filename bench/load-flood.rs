//! How much a server carries, and where it breaks, over loopback.
//!
//! `cargo run --release -p velark-kit --example load -- [clients ...]`
//!
//! The server runs in a process of its own, so that its CPU time and memory can be told
//! from the clients'. All clients share this process. Clients are in rooms of 8. Each one
//! talks (80 bytes, 50 times a second) and makes a call a second. The server sets 20 keys
//! in every room 20 times a second. Without arguments the sizes are 8, 64, 256 and 512.
//!
//! The server is told the clients' keys, so no limit on strangers applies.
//!
//! With `LOAD_STALL_MS=1000` the server is frozen for that long before the measurement,
//! which starts 3 s after it wakes. A server that gets over it shows a clean row.
//!
//! Loopback has no loss, delay, reordering or bandwidth limit of its own. What is measured
//! here is processing, not how the protocol copes with a network.
use std::{
    collections::BTreeMap,
    error::Error,
    io::{BufRead, BufReader, Write},
    net::SocketAddr,
    process::{Child, Command, Stdio},
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::watch,
    task::JoinSet,
    time::{MissedTickBehavior, interval, sleep, timeout},
};
use velark_kit::{
    Event, Identity, Limits, Node, PublicKey, Room, StreamKind, key_from_text, key_to_text,
};

type Failure = Box<dyn Error + Send + Sync>;

const ROOM_SIZE: usize = 8;
const FRAME: Duration = Duration::from_millis(20);
const FRAME_BYTES: usize = 80;
const KEYS: u32 = 20;
const STATE_EVERY: Duration = Duration::from_millis(50);
const ECHO: u16 = 1;
/// Clients dial this far apart, or the engine's limit on handshakes a second from one
/// address would hit.
const DIAL_EVERY: Duration = Duration::from_millis(12);
const SECONDS: u64 = 8;
/// What a server gets to recover in before it is measured, after a stall.
const AFTER_STALL: Duration = Duration::from_secs(3);

/// Both processes run on one machine, so they share this clock.
fn now() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.unwrap_or_default().as_micros() as u64
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

// ---- server ----

/// Set the keys of a room for as long as it lasts.
async fn keep_setting(room: Room) {
    let mut beat = interval(STATE_EVERY);
    beat.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        beat.tick().await;
        for key in 0..KEYS {
            if room.set(key, &now().to_be_bytes()).await.is_err() {
                return;
            }
        }
    }
}

/// Print the address and key, serve, and print why sessions ended when a line arrives.
async fn serve(clients: usize) -> Result<(), Failure> {
    let identity = Identity::generate()?;
    let key = identity.public();
    let mut limits = Limits::default();
    limits.sessions = clients + 8;
    let mut allowed = vec![];
    for line in std::io::stdin().lines().take(clients) {
        allowed.push(key_from_text(&line?).ok_or("bad key")?);
    }
    let mut node = Node::listen("127.0.0.1:0".parse()?, identity, allowed, limits).await?;
    println!("{} {}", node.local_addr(), key_to_text(&key));

    let lost = Arc::new(Mutex::new(BTreeMap::<String, usize>::new()));
    let report = lost.clone();
    let (stall, mut stalls) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Some(ms) = stalls.recv().await {
            // Holds the only thread, as a machine that is busy elsewhere would.
            std::thread::sleep(Duration::from_millis(ms));
        }
    });
    std::thread::spawn(move || {
        let mut last = std::time::Instant::now();
        for line in std::io::stdin().lines() {
            let Ok(line) = line else {
                break;
            };
            match line.parse() {
                Ok(ms) => drop(stall.send(ms)),
                Err(_) => {
                    let counts = velark_native::count::take();
                    let since = std::mem::replace(&mut last, std::time::Instant::now());
                    let ms = since.elapsed().as_millis();
                    println!("{:?} | {ms} {counts:?}", lock(&report));
                }
            }
        }
        // The parent is gone.
        std::process::exit(0);
    });

    let mut rooms = BTreeMap::new();
    loop {
        match node.next().await? {
            Event::JoinRequest(ask) => {
                let name = ask.room().to_owned();
                if let Ok(room) = ask.accept().await {
                    rooms
                        .entry(name)
                        .or_insert_with(|| tokio::spawn(keep_setting(room)));
                }
            }
            Event::Call(call) => {
                let body = call.body().to_vec();
                // The caller may have given up.
                let _ = call.answer(&body).await;
            }
            Event::Disconnected { reason, .. } => {
                *lock(&lost).entry(format!("{reason:?}")).or_default() += 1;
            }
            _ => {}
        }
    }
}

struct Server {
    child: Child,
    out: BufReader<std::process::ChildStdout>,
    addr: SocketAddr,
    key: PublicKey,
}
impl Server {
    fn start(clients: &[Identity]) -> Result<Self, Failure> {
        let mut child = Command::new("taskset")
            .args(["-c", "0"])
            .arg(std::env::current_exe()?)
            .args(["serve", &clients.len().to_string()])
            .env("BENCH_BUFFER", std::env::var("LOAD_BUFFER").unwrap_or("212992".into()))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let input = child.stdin.as_mut().ok_or("no input")?;
        for client in clients {
            writeln!(input, "{}", key_to_text(&client.public()))?;
        }
        let mut out = BufReader::new(child.stdout.take().ok_or("no output")?);
        let mut line = String::new();
        out.read_line(&mut line)?;
        let (addr, key) = line.trim().split_once(' ').ok_or("server did not start")?;
        let (addr, key) = (addr.parse()?, key_from_text(key).ok_or("bad key")?);
        Ok(Self {
            child,
            out,
            addr,
            key,
        })
    }
    fn stall(&mut self, ms: u64) -> Result<(), Failure> {
        writeln!(self.child.stdin.as_mut().ok_or("no input")?, "{ms}")?;
        Ok(())
    }
    fn lost(&mut self) -> Result<String, Failure> {
        writeln!(self.child.stdin.as_mut().ok_or("no input")?)?;
        let mut line = String::new();
        self.out.read_line(&mut line)?;
        Ok(line.trim().to_owned())
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        // It may have died already.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}


// ---- a flood from outside, for the review ----

/// Send garbage to `addr` for `seconds`, `rate` a second or as fast as it goes with 0. Prints
/// how many a second left.
fn flood(addr: SocketAddr, rate: &str, seconds: f64) -> Result<(), Failure> {
    if rate == "joined" {
        return flood_joined(addr, seconds);
    }
    let rate: u64 = rate.parse()?;
    let socket = std::net::UdpSocket::bind("127.0.0.1:0")?;
    let begun = std::time::Instant::now();
    let (mut sent, mut x, mut data) = (0u64, 0x9e37_79b9_7f4a_7c15u64, [0u8; 64]);
    loop {
        let at = begun.elapsed().as_secs_f64();
        if at >= seconds {
            println!("{:.0}", sent as f64 / at);
            return Ok(());
        }
        if rate > 0 && sent as f64 > at * rate as f64 {
            std::hint::spin_loop();
            continue;
        }
        for part in data.chunks_exact_mut(8) {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            part.copy_from_slice(&x.to_ne_bytes());
        }
        let _ = socket.send_to(&data, addr);
        sent += 1;
    }
}

/// The same with as many datagrams in a call as the system takes, all of 64 bytes.
fn flood_joined(addr: SocketAddr, seconds: f64) -> Result<(), Failure> {
    let socket = std::net::UdpSocket::bind("127.0.0.1:0")?;
    let batch = velark_sys::udp::Batch::new(&socket);
    let many = batch.segments().min(64);
    let begun = std::time::Instant::now();
    let (mut sent, mut x, mut data) = (0u64, 0x9e37_79b9_7f4a_7c15u64, vec![0u8; 64 * many]);
    while begun.elapsed().as_secs_f64() < seconds {
        for part in data.chunks_exact_mut(16) {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            part[..8].copy_from_slice(&x.to_ne_bytes());
        }
        if batch.send(&socket, &data, 64, addr).is_ok() {
            sent += many as u64;
        }
    }
    println!("{:.0}", sent as f64 / begun.elapsed().as_secs_f64());
    Ok(())
}

/// Datagrams that the kernel dropped because the socket on this port was full.
fn dropped(port: u16) -> u64 {
    let table = std::fs::read_to_string("/proc/net/udp").unwrap_or_default();
    let port = format!(":{port:04X}");
    let ours = |l: &&str| {
        let local = l.split_whitespace().nth(1);
        local.is_some_and(|a| a.ends_with(&port))
    };
    let line = table.lines().find(ours);
    let drops = line.and_then(|l| l.split_whitespace().last()?.parse().ok());
    drops.unwrap_or(0)
}

// ---- measuring a process ----

#[derive(Clone, Copy, Default)]
struct Usage {
    at: f64,
    cpu: f64,
    /// Most memory resident so far, in bytes. On a Mac, what is resident now.
    memory: u64,
}
impl Usage {
    /// Ask the system, since the standard library cannot tell.
    fn of(pid: u32) -> Result<Self, Failure> {
        let at = now() as f64 / 1e6;
        if cfg!(windows) {
            let script = format!(
                "$p = Get-Process -Id {pid}; '{{0}} {{1}} {{2}}' -f \
                 ([DateTime]::UtcNow.Ticks), $p.TotalProcessorTime.Ticks, $p.PeakWorkingSet64"
            );
            let out = Command::new("powershell")
                .args(["-NoProfile", "-NonInteractive", "-Command", &script])
                .output()?;
            let text = String::from_utf8(out.stdout)?;
            let mut numbers = text.split_whitespace().map(str::parse::<u64>);
            let mut next = || numbers.next().ok_or("no such process");
            // Ticks of 100 ns.
            return Ok(Self {
                at: next()?? as f64 / 1e7,
                cpu: next()?? as f64 / 1e7,
                memory: next()??,
            });
        }
        if cfg!(not(any(target_os = "linux", target_os = "android"))) {
            // A Mac has no figure for the peak here, only what is resident now.
            let out = Command::new("ps")
                .args(["-o", "cputime=,rss=", "-p", &pid.to_string()])
                .output()?;
            let text = String::from_utf8(out.stdout)?;
            let mut fields = text.split_whitespace();
            let (Some(time), Some(kb)) = (fields.next(), fields.next()) else {
                return Err("no such process".into());
            };
            // Hours, if there are any, minutes and seconds.
            let mut cpu = 0.0;
            for part in time.split(':') {
                cpu = cpu * 60.0 + part.parse::<f64>()?;
            }
            let memory = kb.parse::<u64>()? * 1024;
            return Ok(Self { at, cpu, memory });
        }
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))?;
        let fields = stat.rsplit(')').next().unwrap_or_default();
        let ticks = fields.split_whitespace().skip(11).take(2);
        // The kernel counts in hundredths of a second.
        let cpu = ticks.filter_map(|t| t.parse::<u64>().ok()).sum::<u64>() as f64 / 100.0;
        let status = std::fs::read_to_string(format!("/proc/{pid}/status"))?;
        let peak = status.lines().find_map(|l| l.strip_prefix("VmHWM:"));
        let kb = peak.and_then(|l| l.split_whitespace().next());
        Ok(Self {
            at,
            cpu,
            memory: kb.ok_or("no memory figure")?.parse::<u64>()? * 1024,
        })
    }
    /// Percent of one core since `before`.
    fn percent(self, before: Self) -> f64 {
        100.0 * (self.cpu - before.cpu) / (self.at - before.at)
    }
}

// ---- clients ----

/// What all clients count, within the window from `from` to `to`.
#[derive(Default)]
struct Counts {
    from: AtomicU64,
    to: AtomicU64,
    joined: AtomicUsize,
    failed: AtomicUsize,
    lost: AtomicUsize,
    /// Frames pushed, by room, and frames that came.
    pushed: Mutex<BTreeMap<usize, u64>>,
    members: Mutex<BTreeMap<usize, u64>>,
    heard: AtomicU64,
    /// Microseconds from pushing a frame to hearing it.
    voice: Mutex<Vec<u64>>,
    calls: Mutex<Vec<u64>>,
    calls_failed: AtomicUsize,
    state: Mutex<Vec<u64>>,
}
impl Counts {
    fn within(&self, at: u64) -> bool {
        (self.from.load(Relaxed)..self.to.load(Relaxed)).contains(&at)
    }
}

async fn client(
    i: usize,
    addr: SocketAddr,
    key: PublicKey,
    identity: Identity,
    counts: Arc<Counts>,
    mut stop: watch::Receiver<bool>,
) -> Result<(), Failure> {
    sleep(DIAL_EVERY * i as u32).await;
    let number = i / ROOM_SIZE;
    let entered = timeout(Duration::from_secs(10), async {
        let mut node = Node::connect(addr, key, identity, Limits::default()).await?;
        let joining = node.join(&format!("r{number}"), b"");
        tokio::pin!(joining);
        // Take events meanwhile, as an application would.
        let room = loop {
            tokio::select! {
                room = &mut joining => break room?,
                event = node.next() => drop(event?),
            }
        };
        let stream = room.open_stream(StreamKind::Voice).await?;
        Ok::<_, Failure>((node, stream))
    });
    let Ok(Ok((mut node, stream))) = entered.await else {
        counts.failed.fetch_add(1, Relaxed);
        return Ok(());
    };
    counts.joined.fetch_add(1, Relaxed);
    *lock(&counts.members).entry(number).or_default() += 1;

    let mut beat = interval(FRAME);
    beat.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let data = [7; FRAME_BYTES];
    let (mut ticks, mut pushed) = (i as u64, 0);
    let mut calls = JoinSet::new();
    loop {
        tokio::select! {
            _ = stop.changed() => break,
            _ = beat.tick() => {
                let at = now();
                // A frame that is not taken counts as missing at the listeners.
                let _ = stream.push(Duration::from_micros(at), &data);
                pushed += u64::from(counts.within(at));
                ticks += 1;
                if ticks.is_multiple_of(50) {
                    let call = node.call(ECHO, &data, Duration::from_secs(5));
                    let counts = counts.clone();
                    calls.spawn(async move {
                        let start = now();
                        let result = call.await;
                        if !counts.within(start) {
                            return;
                        }
                        match result {
                            Ok(_) => lock(&counts.calls).push(now() - start),
                            Err(_) => drop(counts.calls_failed.fetch_add(1, Relaxed)),
                        }
                    });
                }
            }
            event = node.next() => match event {
                Ok(Event::Stream { frame, .. }) => {
                    let at = frame.captured_at.as_micros() as u64;
                    if counts.within(at) {
                        counts.heard.fetch_add(1, Relaxed);
                        lock(&counts.voice).push(now().saturating_sub(at));
                    }
                }
                Ok(Event::State { value: Some(value), .. }) => {
                    let Ok(set) = <[u8; 8]>::try_from(value.as_slice()) else {
                        continue;
                    };
                    let set = u64::from_be_bytes(set);
                    if counts.within(set) {
                        lock(&counts.state).push(now().saturating_sub(set));
                    }
                }
                Ok(Event::Disconnected { .. }) | Err(_) => {
                    counts.lost.fetch_add(1, Relaxed);
                    break;
                }
                Ok(_) => {}
            },
        }
        while calls.try_join_next().is_some() {}
    }
    *lock(&counts.pushed).entry(number).or_default() += pushed;
    // A call may take 5 s to fail, and must be counted all the same.
    while calls.join_next().await.is_some() {}
    Ok(())
}

/// The value below which `percent` of them lie, in milliseconds.
fn percentile(values: &mut [u64], percent: usize) -> String {
    values.sort_unstable();
    let at = values.len().saturating_sub(1) * percent / 100;
    let value = values.get(at);
    value.map_or("-".into(), |&v| format!("{:.1}", v as f64 / 1000.0))
}

/// One run, printed as a row of the table.
async fn measure(clients: usize, seconds: u64) -> Result<(), Failure> {
    let identities = (0..clients)
        .map(|_| Identity::generate())
        .collect::<Result<Vec<_>, _>>()?;
    let mut server = Server::start(&identities)?;
    let counts = Arc::new(Counts::default());
    let (stop, stopped) = watch::channel(false);
    let mut tasks = JoinSet::new();
    for (i, identity) in identities.into_iter().enumerate() {
        tasks.spawn(client(
            i,
            server.addr,
            server.key,
            identity,
            counts.clone(),
            stopped.clone(),
        ));
    }
    while counts.joined.load(Relaxed) + counts.failed.load(Relaxed) < clients {
        sleep(Duration::from_millis(50)).await;
    }
    sleep(Duration::from_secs(1)).await;
    // To see whether a server that was overloaded for a moment gets over it.
    if let Ok(ms) = std::env::var("LOAD_STALL_MS") {
        let ms = ms.parse()?;
        server.stall(ms)?;
        sleep(Duration::from_millis(ms) + AFTER_STALL).await;
    }
    let rate = std::env::var("LOAD_FLOOD").unwrap_or("none".into());
    let cores = std::env::var("LOAD_CORES").unwrap_or("1".into());
    let mut flooders = vec![];
    for core in cores.split(',').filter(|_| rate != "none") {
        let mut c = Command::new("taskset");
        c.args(["-c", core]).arg(std::env::current_exe()?);
        c.args(["flood", &server.addr.to_string(), &rate]);
        c.arg((seconds + 2).to_string()).stdout(Stdio::piped());
        flooders.push(c.spawn()?);
    }
    sleep(Duration::from_secs(1)).await;
    let drops = dropped(server.addr.port());
    let (server_pid, own_pid) = (server.child.id(), std::process::id());
    let before = (Usage::of(server_pid)?, Usage::of(own_pid)?);
    server.lost()?;
    velark_native::count::take();
    let from = now();
    counts.to.store(from + seconds * 1_000_000, Relaxed);
    counts.from.store(from, Relaxed);
    sleep(Duration::from_secs(seconds)).await;
    let after = (Usage::of(server_pid), Usage::of(own_pid)?);
    // What is still on its way may arrive.
    sleep(Duration::from_secs(1)).await;
    let drops = (dropped(server.addr.port()) - drops) / (seconds + 1);
    let reasons = server.lost()?;
    let own = velark_native::count::take();
    let reasons = format!("{reasons} | {own:?}");
    let mut flooded = 0u64;
    for f in flooders {
        flooded += String::from_utf8(f.wait_with_output()?.stdout)?.trim().parse::<u64>()?;
    }
    stop.send(true)?;
    while let Some(done) = tasks.join_next().await {
        done??;
    }

    let members = lock(&counts.members);
    let pushed = lock(&counts.pushed);
    let expected: u64 = pushed
        .iter()
        .map(|(room, n)| n * members.get(room).map_or(0, |m| m.saturating_sub(1)))
        .sum();
    let heard = counts.heard.load(Relaxed);
    let missing = 100.0 * (1.0 - heard as f64 / expected.max(1) as f64);
    let sent: u64 = pushed.values().sum();
    let due = (clients as u64 * seconds * 50).max(1);
    // Every member should hear of every key each time that it is set.
    let joined = counts.joined.load(Relaxed) as u64;
    let due_state =
        (joined * u64::from(KEYS) * seconds * 1000).max(1) / STATE_EVERY.as_millis() as u64;
    let mut calls = lock(&counts.calls);
    let mut state = lock(&counts.state);
    let mut voice = lock(&counts.voice);
    let (server_cpu, memory) = match after.0 {
        Ok(after) => (
            format!("{:.0}", after.percent(before.0)),
            format!("{:.0}", after.memory as f64 / 1e6),
        ),
        Err(_) => ("died".into(), "-".into()),
    };
    let got_state = 100.0 * state.len() as f64 / due_state as f64;
    println!(
        "| {clients} | {} | {missing:.2} | {} / {} | {} / {} | {} | {} / {} | {got_state:.0} | {server_cpu} | {memory} | {:.0} | {:.0} | {flooded} | {drops} | {reasons} |",
        counts.failed.load(Relaxed) + counts.lost.load(Relaxed),
        percentile(&mut voice, 50),
        percentile(&mut voice, 99),
        percentile(&mut calls, 50),
        percentile(&mut calls, 99),
        counts.calls_failed.load(Relaxed),
        percentile(&mut state, 50),
        percentile(&mut state, 99),
        100.0 * sent as f64 / due as f64,
        after.1.percent(before.1),
    );
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Failure> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let [word, clients] = &args[..]
        && word == "serve"
    {
        // One thread, so that its CPU time is that of the work alone.
        let clients = clients.parse()?;
        return std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            runtime.block_on(serve(clients))
        })
        .join()
        .map_err(|_| "the server panicked")?;
    }
    if let [word, addr, rate, seconds] = &args[..]
        && word == "flood"
    {
        return flood(addr.parse()?, rate, seconds.parse()?);
    }
    let mut sizes = args
        .iter()
        .map(|a| a.parse())
        .collect::<Result<Vec<usize>, _>>()?;
    if sizes.is_empty() {
        sizes = vec![8, 64, 256, 512];
    }
    println!(
        "| clients | lost | voice missing % | voice ms p50 / p99 | call ms p50 / p99 | calls failed | state ms p50 / p99 \
         | sets seen % | server CPU % | server MB | frames sent % | clients CPU % |"
    );
    println!("|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|");
    for clients in sizes {
        measure(clients, SECONDS).await?;
    }
    Ok(())
}
