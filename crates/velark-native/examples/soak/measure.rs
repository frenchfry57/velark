//! What the soak programs of `velark-native` and `velark-kit` have in common: messages that
//! can be checked, delays, and an eye on memory, files and sessions over the whole run.
use std::{
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{
            AtomicBool, AtomicIsize, AtomicU64, AtomicUsize,
            Ordering::{Relaxed, SeqCst},
        },
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

pub type Error = Box<dyn std::error::Error + Send + Sync>;
pub const MS: u64 = 1000;
pub const SECOND: u64 = 1000 * MS;

pub struct Rng(u64);
impl Rng {
    pub fn new(seed: u64) -> Self {
        let mut rng = Self(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        rng.next();
        rng
    }
    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    pub fn between(&mut self, from: u64, to: u64) -> u64 {
        from + (self.next() >> 8) % (to - from).max(1)
    }
}

/// Fill `out` with `head` and then bytes that follow from `seed`, `len` in all, so that the
/// receiver can check every one of them.
pub fn write(out: &mut Vec<u8>, head: &[u64], seed: u64, len: usize) {
    let mut rng = Rng::new(seed);
    out.clear();
    for n in head {
        out.extend(n.to_be_bytes());
    }
    let len = len.max(out.len());
    while out.len() < len {
        out.extend(rng.next().to_be_bytes());
    }
    out.truncate(len);
}
/// Number `i` of the head.
pub fn field(message: &[u8], i: usize) -> Option<u64> {
    let bytes = message.get(8 * i..8 * i + 8)?;
    Some(u64::from_be_bytes(bytes.try_into().ok()?))
}

#[derive(Clone, Copy, PartialEq)]
pub enum Promise {
    /// Never older than what came before.
    Newest,
    /// At most once.
    Once,
    /// Exactly once, in any order.
    All,
    /// Exactly once and in order.
    InOrder,
}

/// Which of the latest numbers have arrived.
pub struct Seen {
    next: u64,
    bits: Vec<u64>,
}
impl Seen {
    const SPAN: u64 = 8192;
    pub fn new() -> Self {
        Self::starting(0)
    }
    /// The first number may be a later one.
    pub fn starting(next: u64) -> Self {
        Self {
            next,
            bits: vec![0; Self::SPAN as usize / 64],
        }
    }
    /// Take a number and say what is wrong with it.
    pub fn take(&mut self, n: u64, promise: Promise) -> Result<(), &'static str> {
        let place = |n: u64| ((n % Self::SPAN) as usize / 64, 1 << (n % 64));
        if n + Self::SPAN < self.next {
            return Err("far too old");
        }
        if n < self.next {
            let (word, bit) = place(n);
            if self.bits[word] & bit != 0 {
                return Err("twice");
            }
            self.bits[word] |= bit;
            return match promise {
                Promise::Newest | Promise::InOrder => Err("older than the one before"),
                Promise::Once | Promise::All => Ok(()),
            };
        }
        let gap = n - self.next;
        for n in self.next.max(n.saturating_sub(Self::SPAN - 1))..n {
            let (word, bit) = place(n);
            self.bits[word] &= !bit;
        }
        let (word, bit) = place(n);
        self.bits[word] |= bit;
        self.next = n + 1;
        match promise {
            Promise::InOrder if gap > 0 => Err("after a gap"),
            _ => Ok(()),
        }
    }
}

/// Counts of delays in steps of about 3 %, however many there are.
struct Delays(Vec<AtomicU64>);
impl Delays {
    fn new() -> Self {
        Self((0..1280).map(|_| AtomicU64::new(0)).collect())
    }
    fn add(&self, micros: u64) {
        let shift = (63 - micros.max(1).leading_zeros()).saturating_sub(5);
        let i = shift as usize * 32 + (micros >> shift) as usize;
        self.0[i.min(self.0.len() - 1)].fetch_add(1, Relaxed);
    }
    fn counts(&self) -> Vec<u64> {
        self.0.iter().map(|n| n.load(Relaxed)).collect()
    }
}
/// The delay in milliseconds that this share of the messages stayed below.
fn below(counts: &[u64], share: f64) -> f64 {
    let all: u64 = counts.iter().sum();
    let mut left = (all as f64 * share).ceil() as u64;
    for (i, n) in counts.iter().enumerate() {
        if *n >= left && all > 0 {
            let shift = (i / 32).saturating_sub(1);
            return (((i - shift * 32 + 1) << shift) - 1) as f64 / 1000.0;
        }
        left -= n;
    }
    0.0
}

/// One kind of traffic.
pub struct Row {
    name: &'static str,
    /// Microseconds after which a message is late.
    pub late: u64,
    delays: Delays,
    pub sent: AtomicU64,
    pub got: AtomicU64,
    pub got_late: AtomicU64,
}
impl Row {
    /// Note how long a message took. Counting it is up to the caller.
    pub fn delay(&self, micros: u64) -> bool {
        self.delays.add(micros);
        micros > self.late
    }
    pub fn count(&self, sent: u64, got: u64, late: u64) {
        self.sent.fetch_add(sent, Relaxed);
        self.got.fetch_add(got, Relaxed);
        self.got_late.fetch_add(late, Relaxed);
    }
}

/// What all threads of a run share.
pub struct Watch {
    start: Instant,
    pub rows: Vec<Row>,
    /// Of all messages that arrived.
    pub bytes: AtomicU64,
    pub joined: AtomicU64,
    /// Dials that led to nothing. Few may, on a machine that others use too.
    pub refused: AtomicU64,
    /// Nobody may be on, as a round is over.
    pub rest: AtomicBool,
    pub stop: AtomicBool,
    pub clients_on: AtomicUsize,
    /// What the server says about itself.
    pub server_heap: AtomicIsize,
    pub server_sessions: AtomicUsize,
    problems: Mutex<usize>,
}
impl Watch {
    /// The kinds of traffic, and when each is late.
    pub fn new(rows: impl IntoIterator<Item = (&'static str, u64)>) -> Self {
        let row = |(name, late)| Row {
            name,
            late,
            delays: Delays::new(),
            sent: AtomicU64::new(0),
            got: AtomicU64::new(0),
            got_late: AtomicU64::new(0),
        };
        Self {
            start: Instant::now(),
            rows: rows.into_iter().map(row).collect(),
            bytes: AtomicU64::new(0),
            joined: AtomicU64::new(0),
            refused: AtomicU64::new(0),
            rest: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            clients_on: AtomicUsize::new(0),
            server_heap: AtomicIsize::new(0),
            server_sessions: AtomicUsize::new(0),
            problems: Mutex::new(0),
        }
    }
    /// Microseconds since the run began.
    pub fn now(&self) -> u64 {
        self.start.elapsed().as_micros() as u64
    }
    pub fn problem(&self, what: String) {
        let mut problems = lock(&self.problems);
        *problems += 1;
        // The first ones tell the story.
        if *problems <= 200 {
            println!("PROBLEM at {:.3} s: {what}", self.now() as f64 / 1e6);
        }
    }
    /// Whether to stay away.
    pub fn resting(&self) -> bool {
        self.rest.load(Relaxed) || self.stopped()
    }
    pub fn stopped(&self) -> bool {
        self.stop.load(Relaxed)
    }

    /// Run for `minutes`, and let everybody leave after each `round` minutes, for which they
    /// have `patience`. `tidy` is called every second. Stops early if a thread has ended.
    pub fn run(
        &self,
        minutes: f64,
        round: f64,
        patience: Duration,
        threads: &[(&str, JoinHandle<Result<(), Error>>)],
        tidy: impl Fn(),
    ) {
        let going = || !threads.iter().any(|(_, t)| t.is_finished());
        let end = (minutes * 60e6) as u64;
        let round = (round * 60e6) as u64;
        let (mut rss, mut heaps, mut empty) = (vec![], vec![], vec![]);
        let counts = || self.rows.iter().map(|r| r.delays.counts()).collect();
        let mut before: Vec<Vec<u64>> = counts();
        let mut bytes = 0;
        println!(
            "minute  sessions  server kB  RSS MB  files  joined  MB/s  p99 ms: {}",
            self.rows
                .iter()
                .map(|r| r.name)
                .collect::<Vec<_>>()
                .join(" ")
        );
        while self.now() < end && going() {
            let (from, mut lines) = (self.now(), 0);
            let until = (from + round).min(end);
            while self.now() < until && going() {
                thread::sleep(Duration::from_secs(1));
                tidy();
                let on = self.server_sessions.load(SeqCst);
                let held = self.server_heap.load(SeqCst);
                let (resident, files, _) = process().unwrap_or_default();
                // While a round fills up it says little.
                if self.now() > from + 10 * SECOND {
                    rss.push(resident);
                    heaps.push(held.max(0) as u64);
                }
                if (self.now() - from) / (60 * SECOND) > lines {
                    lines += 1;
                    let now: Vec<Vec<u64>> = counts();
                    let p99 = now.iter().zip(&before).map(|(now, before)| {
                        let since: Vec<_> = now.iter().zip(before).map(|(a, b)| a - b).collect();
                        format!("{:.1}", below(&since, 0.99))
                    });
                    let p99 = p99.collect::<Vec<_>>().join(" ");
                    let all = self.bytes.load(Relaxed);
                    println!(
                        "{:>6.1} {on:>9} {:>10} {:>7.1} {files:>6} {:>7} {:>5.1}  {p99}",
                        self.now() as f64 / 60e6,
                        held / 1000,
                        resident as f64 / 1e6,
                        self.joined.load(Relaxed),
                        (all - bytes) as f64 / 60e6,
                    );
                    bytes = all;
                    before = now;
                }
            }
            self.rest.store(true, SeqCst);
            empty.push(self.wait_until_empty(patience));
            println!(
                "all gone after round {}: the server holds {} B, {:.1} MB resident, {} files",
                empty.len(),
                empty[empty.len() - 1].0,
                process().unwrap_or_default().0 as f64 / 1e6,
                empty[empty.len() - 1].1,
            );
            // Those who came back now would find that the server stops.
            self.stop.store(self.now() >= end, SeqCst);
            self.rest.store(false, SeqCst);
        }
        self.judge("resident memory", &rss, 8 << 20);
        self.judge("the server's heap", &heaps, 1 << 20);
        if let [(first, files), .., (last, files_last)] = empty[..] {
            // What a server remembers of used tokens lasts an hour, and has a limit.
            if last > first + (512 << 10) {
                self.problem(format!("an empty server grew from {first} to {last} B"));
            }
            if files_last > files {
                self.problem(format!("open files grew from {files} to {files_last}"));
            }
        }
    }
    /// Bytes that the server still holds, and open files.
    fn wait_until_empty(&self, patience: Duration) -> (u64, usize) {
        let on = || {
            let clients = self.clients_on.load(SeqCst);
            (clients, self.server_sessions.load(SeqCst))
        };
        let since = Instant::now();
        while on() != (0, 0) && since.elapsed() < patience {
            thread::sleep(Duration::from_millis(100));
        }
        if on() != (0, 0) {
            self.problem(format!("clients and sessions after a round: {:?}", on()));
        }
        // The server looks at itself ten times a second.
        thread::sleep(Duration::from_secs(2));
        let files = process().unwrap_or_default().1;
        (self.server_heap.load(SeqCst).max(0) as u64, files)
    }
    /// Whether `values`, one for each second, went up for good: the median of the last
    /// quarter against that of the second. The first quarter is for warming up.
    fn judge(&self, name: &str, values: &[u64], slack: u64) {
        let quarter = values.len() / 4;
        if quarter < 30 {
            return;
        }
        let median = |part: &[u64]| {
            let mut part = part.to_vec();
            part.sort_unstable();
            part[part.len() / 2]
        };
        let early = median(&values[quarter..2 * quarter]);
        let late = median(&values[values.len() - quarter..]);
        println!("{name}: {early} B in the second quarter, {late} B in the last");
        if late > early + early / 10 + slack {
            self.problem(format!("{name} grew from {early} to {late} B"));
        }
    }

    /// Stop the threads and print what was measured. The process fails if anything was wrong.
    pub fn finish(&self, threads: Vec<(&str, JoinHandle<Result<(), Error>>)>) -> ! {
        self.stop.store(true, SeqCst);
        for (name, thread) in threads {
            match thread.join() {
                Ok(Ok(())) => {}
                Ok(Err(e)) => self.problem(format!("{name}: {e}")),
                Err(_) => self.problem(format!("{name}: panicked")),
            }
        }
        let seconds = self.now() as f64 / 1e6;
        println!(
            "\n{} sessions, {:.1} GB of messages in {seconds:.0} s, with {:.0} % of one core for all",
            self.joined.load(Relaxed),
            self.bytes.load(Relaxed) as f64 / 1e9,
            100.0 * process().unwrap_or_default().2 / seconds
        );
        println!(
            "\n| class | sent | in time | late | lost or replaced | p50 ms | p99 ms | p99.9 ms |"
        );
        println!("|---|--:|--:|--:|--:|--:|--:|--:|");
        for row in &self.rows {
            let [sent, got, late] = [&row.sent, &row.got, &row.got_late].map(|n| n.load(Relaxed));
            let delays = row.delays.counts();
            println!(
                "| {} | {sent} | {:.3} % | {late} | {} | {:.2} | {:.2} | {:.2} |",
                row.name,
                100.0 * got.saturating_sub(late) as f64 / sent.max(1) as f64,
                sent.saturating_sub(got),
                below(&delays, 0.5),
                below(&delays, 0.99),
                below(&delays, 0.999),
            );
            if got == 0 {
                self.problem(format!("nothing of {} arrived", row.name));
            }
        }
        let (joined, refused) = (self.joined.load(Relaxed), self.refused.load(Relaxed));
        if refused * 100 > joined {
            self.problem(format!("{refused} dials failed, and {joined} did not"));
        }
        let problems = *lock(&self.problems);
        if problems > 0 {
            println!("\nFAILED: {problems} problems");
            std::process::exit(1);
        }
        println!("\nPASSED");
        std::process::exit(0)
    }
}

/// Counts a client as long as it is on.
pub struct Present<T: AsRef<Watch>>(Arc<T>);
impl<T: AsRef<Watch>> Present<T> {
    pub fn new(shared: &Arc<T>) -> Self {
        (**shared).as_ref().clients_on.fetch_add(1, SeqCst);
        Self(shared.clone())
    }
}
impl<T: AsRef<Watch>> Drop for Present<T> {
    fn drop(&mut self) {
        (*self.0).as_ref().clients_on.fetch_sub(1, SeqCst);
    }
}

pub fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Resident memory in bytes, open files, and seconds of CPU time. Linux only.
fn process() -> Option<(u64, usize, f64)> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find_map(|l| l.strip_prefix("VmRSS:"))?;
    let kb: u64 = line.split_whitespace().next()?.parse().ok()?;
    // One is open to read the list.
    let files = std::fs::read_dir("/proc/self/fd").ok()?.count() - 1;
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    let fields = stat.rsplit(')').next()?.split_whitespace();
    let ticks: u64 = fields
        .skip(11)
        .take(2)
        .filter_map(|t| t.parse::<u64>().ok())
        .sum();
    Some((kb * 1024, files, ticks as f64 / 100.0))
}

/// A runtime for one thread, so that all that it does counts for the heap of that thread.
pub fn runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
}
/// The minutes, clients, minutes of a round and seed from the command line.
pub fn arguments(clients: usize) -> Result<(f64, usize, f64, u64), Error> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let arg = |i: usize, or: f64| args.get(i).map_or(Ok(or), |a| a.parse::<f64>());
    let clients = arg(1, clients as f64)? as usize;
    Ok((arg(0, 1.0)?, clients, arg(2, 1.0)?, arg(3, 1.0)? as u64))
}
