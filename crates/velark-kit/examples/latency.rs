//! How long a message takes there and back, and what that costs, over loopback.
//!
//! `cargo run --release -p velark-kit --example latency -- [rounds] [trips|members|quiet]`
//!
//! Server and client have a runtime each, as two programs would. Three ways to run them:
//!
//! * `beside`: the application waits on its own thread, and a worker of Tokio runs the node.
//! * `one`: a runtime with a single thread runs both.
//! * `polled`: no runtime in sight, see `Polled`.
//!
//! Context switches and CPU time are those of the whole process, as Linux counts them.
//! Elsewhere they show as 0.
use std::{
    error::Error,
    net::SocketAddr,
    sync::mpsc::{Sender, channel},
    thread,
    time::{Duration, Instant},
};
use tokio::runtime::{Builder, Runtime};
use velark_kit::{Event, Identity, Limits, Node, Polled, PublicKey, Room};

type Failure = Box<dyn Error + Send + Sync>;

const ECHO: u16 = 1;
const BODY: [u8; 64] = [7; 64];
const WARM_UP: usize = 500;
const SECOND: Duration = Duration::from_secs(1);
const MEMBERS: [usize; 3] = [1, 10, 100];
const PIPE: usize = 64 << 20;
const WAYS: [Way; 3] = [Way::Beside, Way::One, Way::Polled];

#[derive(Clone, Copy, Debug, PartialEq)]
enum Way {
    Beside,
    One,
    Polled,
}

/// A node and what runs it.
enum End {
    Async(Runtime, Node),
    Polled(Polled),
}
impl End {
    fn new<F>(way: Way, name: &str, node: F) -> Result<Self, Failure>
    where
        F: Future<Output = Result<Node, velark_kit::Error>>,
    {
        let mut builder = match way {
            Way::Polled => return Ok(Self::Polled(Polled::new(node)?)),
            Way::One => Builder::new_current_thread(),
            Way::Beside => Builder::new_multi_thread(),
        };
        let runtime = builder
            .worker_threads(1)
            .thread_name(name)
            .enable_all()
            .build()?;
        let node = runtime.block_on(node)?;
        Ok(Self::Async(runtime, node))
    }
    fn next(&mut self) -> Result<Event, Failure> {
        match self {
            Self::Async(runtime, node) => Ok(runtime.block_on(node.next())?),
            Self::Polled(node) => loop {
                if let Some(event) = node.poll(SECOND)? {
                    return Ok(event);
                }
            },
        }
    }
    fn run<T>(&self, work: impl Future<Output = T>) -> T {
        match self {
            Self::Async(runtime, _) => runtime.block_on(work),
            Self::Polled(node) => node.run(work),
        }
    }
    fn node(&self) -> &Node {
        match self {
            Self::Async(_, node) => node,
            Self::Polled(node) => node,
        }
    }
    fn close(self) {
        match self {
            Self::Async(runtime, node) => runtime.block_on(node.close()),
            Self::Polled(node) => node.close(),
        }
    }
}

/// Let everybody in, say everything to the whole room, answer calls, and read pipes. Ends
/// with the first client that leaves.
fn serve(
    way: Way,
    identity: Identity,
    allowed: Vec<PublicKey>,
    ready: Sender<SocketAddr>,
) -> Result<(), Failure> {
    let mut limits = Limits::default();
    limits.sessions = allowed.len() + 8;
    let listening = Node::listen("127.0.0.1:0".parse()?, identity, allowed, limits);
    let mut end = End::new(way, "server", listening)?;
    ready.send(end.node().local_addr())?;
    loop {
        match end.next()? {
            Event::JoinRequest(ask) => drop(end.run(ask.accept())?),
            Event::Message { room, body, .. } => end.run(room.send(&body))?,
            Event::Call(call) => {
                let body = call.body().to_vec();
                end.run(call.answer(&body))?;
            }
            Event::Pipe(offer) => {
                let mut pipe = offer.accept().ok_or("gone")?;
                end.run(async { while let Ok(Some(_)) = pipe.read().await {} });
            }
            Event::Disconnected { .. } => break,
            _ => {}
        }
    }
    end.close();
    Ok(())
}

/// Context switches and nanoseconds of CPU time of all threads, or of those with this name.
fn usage(name: Option<&str>) -> (u64, u64) {
    let (mut switches, mut cpu) = (0, 0);
    for task in std::fs::read_dir("/proc/self/task").into_iter().flatten() {
        let Ok(task) = task else {
            continue;
        };
        let read = |file| std::fs::read_to_string(task.path().join(file)).unwrap_or_default();
        if name.is_some_and(|n| read("comm").trim() != n) {
            continue;
        }
        let number = |text: &str| text.trim().parse::<u64>().unwrap_or(0);
        for line in read("status").lines() {
            if let Some((_, n)) = line.split_once("ctxt_switches:") {
                switches += number(n);
            }
        }
        let time = read("schedstat");
        cpu += number(time.split(' ').next().unwrap_or_default());
    }
    (switches, cpu)
}

struct Client {
    end: End,
    room: Room,
}
impl Client {
    fn join(way: Way, to: SocketAddr, key: PublicKey, identity: Identity) -> Result<Self, Failure> {
        let dial = Node::connect(to, key, identity, Limits::default());
        let end = End::new(way, "client", dial)?;
        let joining = end.node().join("a", b"");
        let room = end.run(joining)?;
        Ok(Self { end, room })
    }
    fn until_message(&mut self) -> Result<(), Failure> {
        while !matches!(self.end.next()?, Event::Message { .. }) {}
        Ok(())
    }
}

/// Run `rounds` of something and print a row: microseconds, and the cost of a round.
fn measure(
    name: &str,
    rounds: usize,
    pause: Duration,
    whose: Option<&str>,
    mut round: impl FnMut() -> Result<(), Failure>,
) -> Result<(), Failure> {
    for _ in 0..WARM_UP.min(rounds) {
        round()?;
    }
    let mut times = Vec::with_capacity(rounds);
    let before = usage(whose);
    for _ in 0..rounds {
        if !pause.is_zero() {
            thread::sleep(pause);
        }
        let start = Instant::now();
        round()?;
        times.push(start.elapsed());
    }
    let after = usage(whose);
    times.sort_unstable();
    let at = |permille: usize| times[(rounds - 1) * permille / 1000].as_secs_f64() * 1e6;
    let each = |a: u64, b: u64| (b - a) as f64 / rounds as f64;
    println!(
        "| {name} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} |",
        at(500),
        at(990),
        at(999),
        each(before.0, after.0),
        each(before.1, after.1) / 1000.0,
    );
    Ok(())
}

/// Start a server and `count` clients in its room, and hand them to `work`.
fn with_room(
    ways: (Way, Way),
    count: usize,
    work: impl FnOnce(&mut Vec<Client>) -> Result<(), Failure>,
) -> Result<(), Failure> {
    let host = Identity::generate()?;
    let key = host.public();
    let guests = (0..count)
        .map(|_| Identity::generate())
        .collect::<Result<Vec<_>, _>>()?;
    let allowed = guests.iter().map(Identity::public).collect();
    let (ready, listening) = channel();
    let server = thread::Builder::new()
        .name("server".into())
        .spawn(move || serve(ways.0, host, allowed, ready))?;
    let to = listening.recv()?;
    let mut clients = vec![];
    for guest in guests {
        clients.push(Client::join(ways.1, to, key, guest)?);
    }
    work(&mut clients)?;
    for client in clients {
        client.end.close();
    }
    server.join().map_err(|_| "the server panicked")?
}

fn main() -> Result<(), Failure> {
    let rounds = std::env::args().nth(1).map_or(Ok(20_000), |n| n.parse())?;
    let part = std::env::args().nth(2);
    let wanted = |name| part.as_deref().is_none_or(|part| part == name);
    if wanted("trips") {
        trips(rounds)?;
    }
    if wanted("members") {
        members(rounds)?;
    }
    if wanted("quiet") {
        quiet()?;
    }
    Ok(())
}

/// There and back, for one client.
fn trips(rounds: usize) -> Result<(), Failure> {
    println!("| | p50 µs | p99 µs | p99.9 µs | switches | CPU µs |");
    println!("|---|--:|--:|--:|--:|--:|");
    for way in WAYS {
        with_room((way, way), 1, |clients| {
            let c = &mut clients[0];
            // Now and then, as in a game, everybody has gone to sleep in between.
            for (label, rounds, pause) in [("", rounds, 0), (", every 5 ms", rounds / 20, 5)] {
                let pause = Duration::from_millis(pause);
                measure(
                    &format!("{way:?}: message{label}"),
                    rounds,
                    pause,
                    None,
                    || {
                        c.end.run(c.room.send(&BODY))?;
                        c.until_message()
                    },
                )?;
                measure(
                    &format!("{way:?}: call{label}"),
                    rounds,
                    pause,
                    None,
                    || {
                        let call = c.end.node().call(ECHO, &BODY, SECOND);
                        c.end.run(call)?;
                        Ok(())
                    },
                )?;
            }
            Ok(())
        })?;
    }

    Ok(())
}

/// The server passes on what one member says.
fn members(rounds: usize) -> Result<(), Failure> {
    println!("\nOne speaks and all hear it. Time until the last has it, cost of the server:\n");
    println!("| | p50 µs | p99 µs | p99.9 µs | switches | CPU µs |");
    println!("|---|--:|--:|--:|--:|--:|");
    for way in WAYS {
        for count in MEMBERS {
            with_room((way, Way::One), count, |clients| {
                let name = format!("{way:?}: {count} members");
                let rounds = (rounds / 4 / count.isqrt()).max(1);
                measure(&name, rounds, Duration::ZERO, Some("server"), || {
                    let c = &clients[0];
                    c.end.run(c.room.send(&BODY))?;
                    clients.iter_mut().try_for_each(Client::until_message)
                })
            })?;
        }
    }

    Ok(())
}

/// A lot at once, and then nothing.
fn quiet() -> Result<(), Failure> {
    println!("\n| | pipe MB/s | CPU ms per MB | idle: switches/s | idle: CPU µs/s |");
    println!("|---|--:|--:|--:|--:|");
    for way in WAYS {
        with_room((way, way), 1, |clients| {
            let c = &mut clients[0];
            let (before, start) = (usage(None), Instant::now());
            let opening = c.end.node().open_pipe(b"");
            c.end.run(async {
                let mut pipe = opening.await?;
                let data = vec![7; 1 << 20];
                for _ in 0..PIPE / data.len() {
                    pipe.write(&data).await?;
                }
                pipe.finish().await?;
                Ok::<_, Failure>(())
            })?;
            let (after, took) = (usage(None), start.elapsed().as_secs_f64());
            let megabytes = PIPE as f64 / 1e6;
            let cpu = (after.1 - before.1) as f64 / 1e6 / megabytes;
            // Nobody says anything. Both wait for events, like most programs most of the time.
            thread::sleep(SECOND);
            let before = usage(None);
            let quiet = Duration::from_secs(10);
            match &mut c.end {
                End::Async(runtime, node) => {
                    let _ = runtime.block_on(async {
                        tokio::time::timeout(quiet, async { while node.next().await.is_ok() {} })
                            .await
                    });
                }
                End::Polled(node) => {
                    let until = Instant::now() + quiet;
                    while let Some(left) = until.checked_duration_since(Instant::now()) {
                        node.poll(left)?;
                    }
                }
            }
            let after = usage(None);
            let each = |a: u64, b: u64| (b - a) as f64 / quiet.as_secs_f64();
            println!(
                "| {way:?} | {:.0} | {cpu:.2} | {:.1} | {:.0} |",
                megabytes / took,
                each(before.0, after.0),
                each(before.1, after.1) / 1000.0,
            );
            Ok(())
        })?;
    }
    Ok(())
}
