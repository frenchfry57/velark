//! The server: who is in the arena, where the coins are, and who has how many.
use crate::{
    Failure,
    arena::{
        COINS, GRAB, HEIGHT, Invite, MAX_CHAT, MAX_NAME, NOT_UNDERSTOOD, NOT_WELCOME, PING, ROLL,
        ROOM, SPEED, Spot, TOO_FAR, TOO_LATE, WIDTH, clean, coin_value, player_key, player_value,
    },
};
use std::{
    collections::HashMap,
    net::SocketAddr,
    time::{Duration, Instant},
};
use tokio::{sync::oneshot, task::JoinHandle};
use velark_kit::{
    Call, Error, Event, Hear, Identity, JoinRequest, Limits, MemberId, Node, PeerId, PipeOffer,
    PublicKey, Room, StreamKind,
};

/// Players at the same time. Anybody with the invite gets in, so this is the only bound.
const MOST_PLAYERS: usize = 64;
/// Players who left that are remembered, in case they come back.
const MOST_SCORES: usize = 1000;

/// Cells a second that a player can make. A bit more than they need, to catch up with those
/// of whom some positions came late.
const FASTEST: f32 = SPEED * 1.15;
/// And no jump for those who stood still before.
const LONGEST: Duration = Duration::from_secs(1);
/// Cells that a player may be away from a coin that it takes. The newest position may be lost,
/// and the call may take longer than those after it.
const LEEWAY: f32 = 4.0;

/// A server that runs until this is dropped or stopped.
pub struct Host {
    pub invite: Invite,
    stop: oneshot::Sender<()>,
    task: JoinHandle<Result<(), Error>>,
}
impl Host {
    /// `tell` gets a line about everything that happens.
    pub async fn start(
        listen: SocketAddr,
        identity: Identity,
        tell: impl Fn(String) + Send + Sync + 'static,
    ) -> Result<Self, Error> {
        let mut limits = Limits::default();
        // Nobody's key is known here, so everybody is a stranger, and bots share an address.
        limits.sessions = MOST_PLAYERS;
        limits.strangers = MOST_PLAYERS;
        limits.strangers_per_address = MOST_PLAYERS;
        let key = identity.public();
        let node = Node::listen(listen, identity, [], limits).await?;
        let addr = node.local_addr();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(serve(node, stopped, tell));
        Ok(Self {
            invite: Invite { addr, key },
            stop,
            task,
        })
    }
    /// Say goodbye to everybody. Their programs then dial again for a while.
    pub async fn stop(self) -> Result<(), Failure> {
        let _ = self.stop.send(());
        Ok(self.task.await??)
    }
}

async fn serve(
    mut node: Node,
    mut stopped: oneshot::Receiver<()>,
    tell: impl Fn(String),
) -> Result<(), Error> {
    let mut arena = Arena::default();
    loop {
        let event = tokio::select! {
            event = node.next() => event?,
            _ = &mut stopped => break,
        };
        // What fails below fails because somebody has just left. Then there is nobody to
        // tell, and an event about it follows.
        match event {
            Event::JoinRequest(ask) => {
                if let Some(name) = arena.enter(ask).await {
                    tell(format!("{name} joined"));
                }
            }
            Event::MemberLeft { room, member, .. } => {
                if let Some(name) = arena.leave(&room, member).await {
                    tell(format!("{name} left"));
                }
            }
            Event::Message { room, from, body } if body.len() <= MAX_CHAT * 4 => {
                let _ = room.send_to_others(from, &body).await;
            }
            Event::Stream {
                room, from, frame, ..
            } => arena.follow(&room, from, &frame.data),
            Event::Call(call) => arena.answer(call).await,
            Event::Pipe(offer) => {
                if let Some((room, name)) = arena.who(offer.peer()) {
                    tokio::spawn(swallow(offer, room, name));
                }
            }
            _ => {}
        }
    }
    node.close().await;
    Ok(())
}

struct Seat {
    peer: PeerId,
    member: MemberId,
    key: PublicKey,
    name: String,
    score: u32,
    /// Where we believe the player to be, and since when.
    at: Spot,
    seen: Instant,
}
#[derive(Default)]
struct Arena {
    /// Lives as long as somebody is in it. The next one starts without any state.
    room: Option<Room>,
    seats: Vec<Seat>,
    coins: [(u8, u8); COINS as usize],
    /// Scores and places of players who left, by their key.
    left: HashMap<PublicKey, (u32, Spot)>,
}
impl Arena {
    async fn enter(&mut self, ask: JoinRequest) -> Option<String> {
        // The ticket is ours to give a meaning. Here it is the name.
        let name = clean(&String::from_utf8_lossy(ask.ticket()), MAX_NAME);
        if name.is_empty() || ask.room() != ROOM {
            let _ = ask.refuse(NOT_WELCOME).await;
            return None;
        }
        let (room, member) = ask.admit().await.ok()?;
        let same = |old: &Room| old.number() == room.number();
        if !self.room.as_ref().is_some_and(same) {
            self.seats.drain(..).for_each(|seat| {
                self.left.insert(seat.key, (seat.score, seat.at));
            });
            self.room = Some(room.clone());
            // The others get the positions as well, without waiting for us.
            let _ = room.hear(StreamKind::Data, Hear::Too).await;
            for coin in 0..COINS {
                self.place(coin).await;
            }
        }
        // Whoever lost the connection may be back before we have noticed the loss.
        if let Some(i) = self.seats.iter().position(|s| s.key == ask.key()) {
            let old = self.seats.swap_remove(i);
            self.left.insert(old.key, (old.score, old.at));
            let _ = room.remove(player_key(old.member)).await;
            let _ = room.kick(old.member, 0).await;
        }
        // Whoever is new begins in the corner, as `Player` does.
        let (score, at) = self.left.remove(&ask.key()).unwrap_or_default();
        let _ = room
            .set(player_key(member), &player_value(&name, score))
            .await;
        self.seats.push(Seat {
            peer: ask.peer(),
            member,
            key: ask.key(),
            name: name.clone(),
            score,
            at,
            seen: Instant::now(),
        });
        Some(name)
    }
    async fn leave(&mut self, room: &Room, member: MemberId) -> Option<String> {
        // Ids start again in the next room, so an old one must not be mistaken.
        self.room.as_ref().filter(|r| r.number() == room.number())?;
        let i = self.seats.iter().position(|s| s.member == member)?;
        let seat = self.seats.swap_remove(i);
        if self.left.len() >= MOST_SCORES {
            self.left.clear();
        }
        self.left.insert(seat.key, (seat.score, seat.at));
        let _ = room.remove(player_key(member)).await;
        Some(seat.name)
    }
    /// A player says where it is. We believe that it is on the way there, as far as it can
    /// have got. So whoever is honest is soon where it says, and nobody jumps.
    fn follow(&mut self, room: &Room, member: MemberId, place: &[u8]) {
        let ours = self
            .room
            .as_ref()
            .is_some_and(|r| r.number() == room.number());
        let seat = self.seats.iter_mut().find(|s| ours && s.member == member);
        if let (Some(seat), Some(to)) = (seat, Spot::read(place)) {
            let time = seat.seen.elapsed().min(LONGEST);
            seat.at = seat.at.towards(to.inside(), FASTEST * time.as_secs_f32());
            seat.seen = Instant::now();
        }
    }
    fn who(&self, peer: PeerId) -> Option<(Room, String)> {
        let seat = self.seats.iter().find(|s| s.peer == peer)?;
        Some((self.room.clone()?, seat.name.clone()))
    }

    /// Put a coin somewhere else.
    async fn place(&mut self, coin: u32) {
        let Some(room) = &self.room else { return };
        let place = (1 + below(WIDTH - 2), 1 + below(HEIGHT - 2));
        self.coins[coin as usize] = place;
        let _ = room.set(coin, &coin_value(place)).await;
    }

    async fn answer(&mut self, call: Call) {
        let seat = self.seats.iter_mut().find(|s| s.peer == call.peer());
        let (Some(seat), Some(room)) = (seat, &self.room) else {
            let _ = call.refuse(NOT_UNDERSTOOD).await;
            return;
        };
        let _ = match (call.method(), call.body()) {
            // The first who asks gets it, if it can be there.
            (GRAB, &[coin, x, y]) => {
                if self.coins.get(usize::from(coin)) != Some(&(x, y)) {
                    call.refuse(TOO_LATE).await
                } else if !seat.at.near((x, y), LEEWAY) {
                    call.refuse(TOO_FAR).await
                } else {
                    seat.score += 1;
                    let value = player_value(&seat.name, seat.score);
                    let _ = room.set(player_key(seat.member), &value).await;
                    self.place(coin.into()).await;
                    call.answer(&[]).await
                }
            }
            (ROLL, _) => {
                let number = 1 + below(6);
                let line = format!("{} rolled a {number}", seat.name);
                let _ = room.send(line.as_bytes()).await;
                call.answer(&[number]).await
            }
            (PING, _) => call.answer(&[]).await,
            _ => call.refuse(NOT_UNDERSTOOD).await,
        };
    }
}

/// Read what somebody sends and throw it away. Not in the loop above, which would stand
/// still meanwhile.
async fn swallow(offer: PipeOffer, room: Room, name: String) {
    let Some(mut reader) = offer.accept() else {
        return;
    };
    let (start, mut bytes) = (Instant::now(), 0);
    while let Ok(Some(chunk)) = reader.read().await {
        bytes += chunk.len();
    }
    let (mb, seconds) = (bytes as f64 / 1e6, start.elapsed().as_secs_f64());
    let line = format!("{name} sent {mb:.1} MB in {seconds:.1} s");
    let _ = room.send(line.as_bytes()).await;
}

/// A random number from 0 up to, but not including, `end`, each as likely as the others.
pub(crate) fn below(end: u8) -> u8 {
    let fair = u8::MAX - u8::MAX % end;
    loop {
        let mut byte = [0];
        // It does not fail on any system that could make a key.
        if velark_sys::random(&mut byte).is_err() {
            return 0;
        }
        if byte[0] < fair {
            return byte[0] % end;
        }
    }
}
