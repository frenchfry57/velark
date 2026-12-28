//! The command line. What it can do is in the README.
#![forbid(unsafe_code)]
use std::{
    io::{IsTerminal, stdin},
    net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket},
    path::Path,
    process::ExitCode,
    time::Duration,
};
use velark_demo::{
    Failure,
    arena::{MAX_NAME, clean},
    bots::{self, Plan},
    host::Host,
    line::{Line, Weather},
    play,
    player::Player,
};
use velark_kit::{Identity, Invite, stored_identity};

const USAGE: &str = "\
Usage:
  velark-demo try                    a server, three bots and you, in one window
  velark-demo host [ip:port]         start a server and print the line for others
  velark-demo join <line>            play
  velark-demo bots <n> <line>        simulated players, which print numbers at the end

  --name <you>      your name, for try and join
  --key <file>      keep the key of the host there, so that its line stays the same
  --seconds <n>     how long the bots play, 10 by default
  --file            one of the bots sends big files meanwhile

A bad line on this computer, for try, join and bots. In the game, b turns it on and off:
  --loss <percent>  --delay <ms, each way>  --jitter <ms>  --rate <Mbit/s>";

#[derive(Default)]
struct Args {
    words: Vec<String>,
    name: Option<String>,
    key: Option<String>,
    seconds: Option<u64>,
    file: bool,
    /// Present if one of its options was given.
    weather: Option<Weather>,
}
impl Args {
    fn read() -> Result<Self, Failure> {
        let mut args = Self::default();
        let mut words = std::env::args().skip(1);
        while let Some(word) = words.next() {
            if !word.starts_with("--") {
                args.words.push(word);
                continue;
            }
            if word == "--help" {
                args.words = vec![];
                return Ok(args);
            }
            if word == "--file" {
                args.file = true;
                continue;
            }
            let value = words.next().ok_or(format!("{word} needs a value"))?;
            let number = || {
                let number = value.parse::<f64>().ok();
                // Up to a million, so that nothing below overflows.
                let sane = number.filter(|n| (0.0..=1e6).contains(n));
                sane.ok_or(format!("{word} needs a number, not {value}"))
            };
            let weather = args.weather.unwrap_or_default();
            match word.as_str() {
                "--name" => args.name = Some(value),
                "--key" => args.key = Some(value),
                "--seconds" => args.seconds = Some(number()? as u64),
                "--loss" => {
                    let loss = number()?;
                    args.weather = Some(Weather { loss, ..weather });
                }
                "--delay" => {
                    let delay = Duration::from_secs_f64(number()? / 1e3);
                    args.weather = Some(Weather { delay, ..weather });
                }
                "--jitter" => {
                    let jitter = Duration::from_secs_f64(number()? / 1e3);
                    args.weather = Some(Weather { jitter, ..weather });
                }
                "--rate" => {
                    let rate = (number()? * 1e6) as u64;
                    args.weather = Some(Weather { rate, ..weather });
                }
                _ => return Err(format!("unknown option {word}").into()),
            }
        }
        Ok(args)
    }
    fn name(&self) -> String {
        let name = clean(self.name.as_deref().unwrap_or("You"), MAX_NAME);
        if name.is_empty() { "You".into() } else { name }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), Failure> {
    let args = Args::read()?;
    let words: Vec<&str> = args.words.iter().map(String::as_str).collect();
    match words[..] {
        ["try"] => try_it(&args).await,
        ["host"] => host((Ipv4Addr::UNSPECIFIED, 7777).into(), &args).await,
        ["host", addr] => host(addr.parse()?, &args).await,
        ["join", invite] => {
            let invite: Invite = invite.parse()?;
            let line = match args.weather {
                Some(bad) => Some(Line::start(invite.addr, bad).await?),
                None => None,
            };
            join(invite, &args, line, args.weather.unwrap_or_default()).await
        }
        ["bots", count, invite] => {
            let plan = Plan {
                bots: count.parse()?,
                time: Some(Duration::from_secs(args.seconds.unwrap_or(10))),
                talk: Duration::from_secs(1),
                weather: args.weather,
                file: args.file,
            };
            println!("{}", bots::run(invite.parse()?, plan).await?);
            Ok(())
        }
        _ => {
            println!("{USAGE}");
            Ok(())
        }
    }
}

/// Everything at once, for a first look.
async fn try_it(args: &Args) -> Result<(), Failure> {
    let here = (Ipv4Addr::LOCALHOST, 0).into();
    let host = Host::start(here, Identity::generate()?, |_| {}).await?;
    let bad = args.weather.unwrap_or(Weather::BAD);
    let good = Weather {
        rate: bad.rate,
        ..Weather::default()
    };
    let plan = Plan {
        bots: 3,
        time: None,
        talk: Duration::from_secs(12),
        weather: None,
        file: false,
    };
    let invite = host.invite;
    let company = tokio::spawn(async move { drop(bots::run(invite, plan).await) });
    let line = Line::start(invite.addr, good).await?;
    // It begins well, so that one sees the difference.
    let result = join(invite, args, Some(line), bad).await;
    company.abort();
    result
}

async fn join(
    invite: Invite,
    args: &Args,
    line: Option<Line>,
    bad: Weather,
) -> Result<(), Failure> {
    if !stdin().is_terminal() {
        return Err("this needs a terminal. Without one, try velark-demo bots".into());
    }
    let name = args.name();
    let player = Player::join(invite, line.as_ref().map(|l| l.addr), &name);
    let player = player.await?;
    play::play(player, &name, line, bad).await
}

async fn host(addr: SocketAddr, args: &Args) -> Result<(), Failure> {
    let identity = match &args.key {
        Some(file) => stored_identity(Path::new(file))?,
        None => Identity::generate()?,
    };
    let host = Host::start(addr, identity, |line| println!("{line}")).await?;
    let mut invite = host.invite;
    if invite.addr.ip().is_unspecified() {
        invite
            .addr
            .set_ip(own_address().unwrap_or(Ipv4Addr::LOCALHOST.into()));
    }
    println!("Others join with this line. Whoever has it gets in:\n");
    println!("  velark-demo join {invite}\n");
    println!("Enter stops the server.");
    // Without a keyboard it runs until it is killed.
    let entered = tokio::task::spawn_blocking(|| stdin().read_line(&mut String::new()));
    if !matches!(entered.await?, Ok(1..)) {
        std::future::pending::<()>().await;
    }
    host.stop().await
}

/// The address that others in the same network reach this computer at, most likely. Nothing
/// is sent: the system only says which one it would use to get to an address elsewhere.
fn own_address() -> Option<IpAddr> {
    let socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).ok()?;
    // Reserved for documentation, so it is nobody's.
    socket.connect((Ipv4Addr::new(192, 0, 2, 1), 9)).ok()?;
    Some(socket.local_addr().ok()?.ip())
}
