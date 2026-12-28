//! A player without a screen: the connection, and what is known of the arena. Bots use it
//! as well as the one at the keyboard.
use crate::{
    Failure,
    arena::{Fact, GRAB, MAX_CHAT, PING, ROLL, ROOM, Spot, TOO_FAR, clean, read_state},
    track::Track,
};
use std::{
    collections::BTreeMap,
    future::Future,
    net::SocketAddr,
    time::{Duration, Instant},
};
use tokio::{sync::watch, task::JoinHandle};
use velark_kit::{
    CallError, Error, Event, Identity, Invite, Limits, MemberId, Node, PipeError, PipeWriter,
    Quality, Reason, Room, Stats, Stream, StreamKind,
};

/// How often a player tells its position.
pub const STEP: Duration = Duration::from_millis(33);
const PATIENCE: Duration = Duration::from_secs(5);

/// What the state of the room says. Everybody ends up with the same.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Facts {
    pub coins: BTreeMap<u32, (u8, u8)>,
    /// Names and scores.
    pub players: BTreeMap<MemberId, (String, u32)>,
}
impl Facts {
    fn learn(&mut self, key: u32, value: Option<&[u8]>) {
        match read_state(key, value) {
            Some(Fact::Coin(coin, Some(place))) => drop(self.coins.insert(coin, place)),
            Some(Fact::Coin(coin, None)) => drop(self.coins.remove(&coin)),
            Some(Fact::Player(id, Some(player))) => drop(self.players.insert(id, player)),
            Some(Fact::Player(id, None)) => drop(self.players.remove(&id)),
            None => {}
        }
    }
}

/// What the application may want to show.
#[derive(Debug, PartialEq, Eq)]
pub enum News {
    /// `None` is the server.
    Said(Option<MemberId>, String),
    /// The session is lost and is dialed again.
    Down(Reason),
    Back,
}

pub struct Player {
    node: Node,
    room: Room,
    pub me: MemberId,
    /// None while there is no session.
    moves: Option<Stream>,
    start: Instant,
    pub at: Spot,
    pub facts: Facts,
    pub tracks: BTreeMap<MemberId, Track>,
    /// How much longer positions took than the fastest. Whoever reads it empties it.
    pub delays: Vec<Duration>,
    claim: Option<JoinHandle<Result<Vec<u8>, CallError>>>,
    /// Coins that the server gave us, and calls of which nobody knows whether it did.
    pub won: u32,
    pub unsure: u32,
    /// Coins that the server refused because it does not believe that we were there.
    pub doubted: u32,
}
impl Player {
    /// `via` is dialed in place of the address in the invite, for a relay.
    pub async fn join(
        invite: Invite,
        via: Option<SocketAddr>,
        name: &str,
    ) -> Result<Self, Failure> {
        let addr = via.unwrap_or(invite.addr);
        // A new key each time. Use `stored_identity` to be recognised next time.
        let me = Identity::generate()?;
        let node = Node::connect(addr, invite.key, me, Limits::default()).await?;
        let room = node.join(ROOM, name.as_bytes()).await?;
        Ok(Self {
            me: room.me().await?,
            moves: Some(room.open_stream(StreamKind::Data).await?),
            node,
            room,
            start: Instant::now(),
            at: Spot::default(),
            facts: Facts::default(),
            tracks: BTreeMap::new(),
            delays: vec![],
            claim: None,
            won: 0,
            unsure: 0,
            doubted: 0,
        })
    }

    /// Wait for something to happen, and give it to `take`. Cancelling this loses nothing,
    /// which cannot be said of `take`. That is why there are two.
    pub async fn event(&mut self) -> Result<Event, Error> {
        self.node.next().await
    }
    pub async fn take(&mut self, event: Event) -> Option<News> {
        match event {
            // Movement: at once or not at all, so there may be gaps.
            Event::StreamOpened { from, .. } => {
                self.tracks.insert(from, Track::default());
            }
            Event::Stream { from, frame, .. } => {
                let spot = Spot::read(&frame.data)?;
                let track = self.tracks.entry(from).or_default();
                let late = track.add(self.start.elapsed(), frame.number, frame.captured_at, spot);
                if self.delays.len() < 100_000 {
                    self.delays.push(late);
                }
            }
            Event::StreamClosed { from, .. } => drop(self.tracks.remove(&from)),
            // What everybody agrees on. The newest value counts.
            Event::State { key, value, .. } => self.facts.learn(key, value.as_deref()),
            // Chat: in order and once.
            Event::Message { from, body, .. } => {
                let text = clean(&String::from_utf8_lossy(&body), MAX_CHAT);
                return Some(News::Said((from != MemberId::SERVER).then_some(from), text));
            }
            // The kit dials again and joins again. What we had opened is gone.
            Event::Disconnected { reason, .. } => {
                self.moves = None;
                self.tracks.clear();
                return Some(News::Down(reason));
            }
            Event::Rejoined { room, .. } => {
                // If one of these fails the session is lost again, and this comes again.
                self.me = room.me().await.ok()?;
                self.moves = room.open_stream(StreamKind::Data).await.ok();
                self.room = room;
                return Some(News::Back);
            }
            _ => {}
        }
        None
    }

    /// Tell the others where we are. Do it every `STEP`, also when standing still: whoever
    /// joins later learns it from this alone.
    pub fn stand(&self) {
        if let Some(moves) = &self.moves {
            // The next one is due soon, so one that does not go out is no loss.
            let _ = moves.push(self.start.elapsed(), &self.at.write());
        }
    }
    /// The same at a new place, and take a coin if there is one.
    pub async fn walk(&mut self, to: Spot) {
        self.at = to.inside();
        self.stand();
        self.settle().await;
        let coin = (self.facts.coins.iter()).find(|(_, place)| self.at.touches(**place));
        if let (Some((&coin, &(x, y))), None) = (coin, &self.claim) {
            let call = self.node.call(GRAB, &[coin as u8, x, y], PATIENCE);
            self.claim = Some(tokio::spawn(call));
        }
    }
    /// Whether the server has not answered about the last coin.
    pub fn busy(&self) -> bool {
        self.claim.is_some()
    }
    /// See what came of the last coin, if the server has answered.
    pub async fn settle(&mut self) {
        if let Some(claim) = self.claim.take_if(|c| c.is_finished()) {
            match claim.await {
                Ok(Ok(_)) => self.won += 1,
                Ok(Err(CallError::Refused(TOO_FAR))) => self.doubted += 1,
                Ok(Err(CallError::Refused(_))) => {}
                _ => self.unsure += 1,
            }
        }
    }

    pub async fn say(&self, text: &str) -> Result<(), Failure> {
        Ok(self.room.send(text.as_bytes()).await?)
    }
    /// The dice says something to everybody. The time is what the call took.
    pub fn roll(&self) -> impl Future<Output = Result<Duration, CallError>> + Send + use<> {
        self.timed(ROLL)
    }
    pub fn ping(&self) -> impl Future<Output = Result<Duration, CallError>> + Send + use<> {
        self.timed(PING)
    }
    fn timed(
        &self,
        method: u16,
    ) -> impl Future<Output = Result<Duration, CallError>> + Send + use<> {
        let call = self.node.call(method, &[], PATIENCE);
        async move {
            let start = Instant::now();
            call.await.map(|_| start.elapsed())
        }
    }
    pub fn pipe(&self) -> impl Future<Output = Result<PipeWriter, PipeError>> + Send + use<> {
        self.node.open_pipe(b"a large file")
    }
    pub async fn quality(&self) -> Option<(Quality, Stats)> {
        let (quality, stats) = (self.node.server_quality(), self.node.server_stats());
        Some((quality.await?, stats.await?))
    }
    /// The time that `Track::at` wants.
    pub fn now(&self) -> Duration {
        self.start.elapsed()
    }
    pub async fn leave(self) {
        self.node.close().await;
    }
}

/// The big file, in bytes.
pub const FILE: usize = 20_000_000;
const CHUNK: usize = 64 * 1024;

/// How the big file is doing.
#[derive(Clone, Copy, Debug)]
pub struct Transfer {
    pub start: Instant,
    pub sent: usize,
    /// How long it took, or why it failed.
    pub end: Option<Result<Duration, PipeError>>,
}

/// Send the big file through what `Player::pipe` gave. This runs beside the game, which
/// should not notice it.
pub async fn send_file(
    pipe: impl Future<Output = Result<PipeWriter, PipeError>>,
    tell: watch::Sender<Option<Transfer>>,
) {
    let start = Instant::now();
    let mut sent = 0;
    let result = async {
        let mut pipe = pipe.await?;
        let chunk = vec![0x5a; CHUNK];
        while sent < FILE {
            let n = CHUNK.min(FILE - sent);
            // Waits while the network is slower.
            pipe.write(&chunk[..n]).await?;
            sent += n;
            let end = None;
            tell.send_replace(Some(Transfer { start, sent, end }));
        }
        // The server has read all of it.
        pipe.finish().await
    };
    let end = Some(result.await.map(|()| start.elapsed()));
    tell.send_replace(Some(Transfer { start, sent, end }));
}
