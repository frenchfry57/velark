//! Lose a session with a command in doubt, reconnect and settle it exactly once.
#[path = "../tests/common/mod.rs"]
mod common;
use common::identity;
use std::{num::NonZeroUsize, time::Duration};
use tokio::time::Instant;
use velark::{
    control::{Reader, Writer},
    recovery::{Backoff, Host, Session, Supervisor},
    session::Event,
    tls::Error,
    transport::{Client, Listener, PeerAllowlist},
    wire::Mode,
};

const SYNC: u8 = 200;
const COMMANDS: u8 = 9;

/// The host is authoritative. It remembers the last command it applied.
#[derive(Default)]
struct World {
    shots: u32,
    last_command: u32,
}
impl World {
    fn apply(&mut self, id: u32) {
        if id == self.last_command + 1 {
            self.last_command = id;
            self.shots += 1;
        }
    }
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}
fn number(bytes: &[u8]) -> Result<u32, Error> {
    Ok(u32::from_be_bytes(bytes.try_into()?))
}

async fn join(
    supervisor: &mut Supervisor,
    listener: &Listener,
    host: &Host,
    world: &World,
) -> Result<(Session, Session, u32), Error> {
    let serve = async {
        let returning = host.accept(listener.accept().await?, deadline()).await?;
        returning.resume(&world.last_command.to_be_bytes()).await
    };
    let (client, server) = tokio::join!(supervisor.establish(Vec::new), serve);
    let (client, state) = client?;
    Ok((client, server?, number(&state)?))
}

async fn fire(from: &Session, to: &Session, world: &mut World, id: u32) -> Result<(), Error> {
    let mut writer = Writer::open_until(from.connection(), COMMANDS, deadline()).await?;
    writer.send_until(&id.to_be_bytes(), deadline()).await?;
    let mut reader = Reader::accept_until(to.connection(), deadline()).await?;
    let record = reader.recv_until(deadline()).await?.ok_or("no command")?;
    world.apply(number(&record)?);
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let any = "127.0.0.1:0".parse()?;
    let (c, s) = (identity(), identity());
    let (cc, sc) = (c.chain.clone(), s.chain.clone());
    let client = Client::bind_pinned(any, c, sc.clone(), PeerAllowlist::new(sc))?;
    let listener = Listener::bind_pinned(any, s, cc.clone(), PeerAllowlist::new(cc))?;
    let host = Host::new(NonZeroUsize::MIN, SYNC, 64).ok_or("invalid host limits")?;
    let addr = listener.local_addr()?;
    let mut supervisor = Supervisor::new(client, addr, "localhost", SYNC, 64, Backoff::default())?;
    let mut world = World::default();

    let (a, b, _) = join(&mut supervisor, &listener, &host, &world).await?;
    // The host applies command 1, then the session dies before any acknowledgement.
    fire(&a, &b, &mut world, 1).await?;
    drop(b);
    println!("lost generation {}: {}", a.generation(), a.closed().await);

    let start = std::time::Instant::now();
    let (mut a, mut b, applied) = join(&mut supervisor, &listener, &host, &world).await?;
    println!("resynchronized in {:?}", start.elapsed());
    // The snapshot settles command 1, so the client sends only what is missing.
    for id in applied + 1..=2 {
        fire(&a, &b, &mut world, id).await?;
    }
    assert_eq!((world.shots, world.last_command), (2, 2));

    let (mut outbox, _) = a.split(8, 4096).ok_or("already split")?;
    let (_, mut receiver) = b.split(8, 4096).ok_or("already split")?;
    let header = outbox.sender().send(1, Mode::Latest, b"position")?;
    let event = tokio::time::timeout_at(deadline(), receiver.recv()).await??;
    assert!(matches!(event, Event::Data(_)) && header.sequence == 0);
    println!("two commands applied once each; input resumed at sequence 0");
    Ok(())
}
