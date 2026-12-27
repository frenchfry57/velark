//! Two clients meet directly, or find that they cannot. Start a server that both reach, then
//! two clients anywhere with the key that it prints:
//!
//! ```sh
//! meet server 0.0.0.0:7000
//! meet client <address of the server>:7000 <key>
//! ```
//!
//! Anybody with the key gets in, so stop the server after the test.
use std::{
    error::Error,
    net::SocketAddr,
    time::{Duration, Instant},
};
use velark_kit::{Event, Identity, Limits, Node, PublicKey};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const WAIT: Duration = Duration::from_secs(10);

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args[..] {
        ["server", addr] => server(addr.parse()?).await,
        ["client", addr, key] => client(addr.parse()?, from_hex(key).ok_or("bad key")?).await,
        _ => Err("meet server <ip:port> | meet client <ip:port> <key>".into()),
    }
}

/// Introduces every two that come one after the other, and answers calls.
async fn server(addr: SocketAddr) -> Result<()> {
    let identity = Identity::generate()?;
    let mut limits = Limits::default();
    limits.strangers = 16;
    println!("key {}", hex(&identity.public()));
    let mut node = Node::listen(addr, identity, [], limits).await?;
    let mut waiting = None;
    loop {
        match node.next().await? {
            Event::Connected { peer, .. } => match waiting.take() {
                None => waiting = Some(peer),
                Some(first) => node.introduce(first, peer).await?,
            },
            Event::Disconnected { peer, .. } if waiting == Some(peer) => waiting = None,
            Event::Call(call) => {
                let body = call.body().to_vec();
                let _ = call.answer(&body).await;
            }
            _ => {}
        }
    }
}

async fn client(addr: SocketAddr, key: PublicKey) -> Result<()> {
    let mut node = Node::connect(addr, key, Identity::generate()?, Limits::default()).await?;
    println!("connected to the server, waiting for another client");
    let introduction = loop {
        if let Event::Introduced(introduction) = node.next().await? {
            break introduction;
        }
    };
    let hosts = introduction.hosts();
    let start = Instant::now();
    match node.meet(introduction, Limits::default()).await {
        Ok(direct) => {
            println!("found a way in {} ms", start.elapsed().as_millis());
            // From here on nothing can go through the server.
            node.close().await;
            talk(direct, hosts).await?;
            println!("DIRECT");
        }
        Err(e) => {
            println!("{e}");
            node.call(1, b"still there?", WAIT).await?;
            println!("SERVER");
            node.close().await;
        }
    }
    Ok(())
}

/// The guest calls ten times and leaves, the host answers.
async fn talk(mut node: Node, hosts: bool) -> Result<()> {
    if hosts {
        let mut answered = 0;
        loop {
            match tokio::time::timeout(WAIT, node.next()).await?? {
                Event::Call(call) => {
                    let body = call.body().to_vec();
                    call.answer(&body).await?;
                    answered += 1;
                }
                Event::Disconnected { .. } if answered >= 10 => return Ok(()),
                Event::Disconnected { reason, .. } => return Err(format!("{reason:?}").into()),
                _ => {}
            }
        }
    }
    let mut fastest = Duration::MAX;
    for _ in 0..10 {
        let start = Instant::now();
        if node.call(1, b"are you there?", WAIT).await? != b"are you there?" {
            return Err("a wrong answer".into());
        }
        fastest = fastest.min(start.elapsed());
    }
    println!("fastest answer {} us", fastest.as_micros());
    node.close().await;
    Ok(())
}

fn hex(key: &PublicKey) -> String {
    key.iter().map(|b| format!("{b:02x}")).collect()
}
fn from_hex(text: &str) -> Option<PublicKey> {
    let byte = |i| u8::from_str_radix(text.get(i..i + 2)?, 16).ok();
    let bytes: Option<Vec<u8>> = (0..text.len()).step_by(2).map(byte).collect();
    bytes?.try_into().ok()
}
