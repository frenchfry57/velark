//! The arena for somebody with a keyboard.
use crate::{
    Failure,
    arena::{MAX_CHAT, Spot, clean},
    keys::{self, Key},
    line::{Line, Weather},
    player::{News, Player, STEP},
    screen::{ALARM, FAINT, Shown, TEXT, View, player_color},
};
use std::{
    collections::VecDeque,
    io::{Write, stdout},
    time::{Duration, Instant},
};
use tokio::{
    sync::{mpsc, watch},
    time::{MissedTickBehavior, interval},
};
use velark_kit::{CallError, Error, Grade, MemberId, PipeError, PipeWriter};
use velark_sys::terminal;

/// Cells a second.
const SPEED: f32 = 14.0;
const FILE: usize = 20_000_000;
const CHUNK: usize = 64 * 1024;
const LINES: usize = 50;

/// How the big file is doing.
#[derive(Clone, Copy)]
struct Transfer {
    start: Instant,
    sent: usize,
    /// How long it took, or why it failed.
    end: Option<Result<Duration, PipeError>>,
}

/// Send the file. This runs beside the game, which should not notice it.
async fn send_file(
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

struct Game {
    player: Player,
    name: String,
    /// If there is one, `b` switches between its two kinds of weather.
    line: Option<Line>,
    weathers: [Weather; 2],
    heading: (f32, f32),
    chat: VecDeque<(u8, String)>,
    typing: Option<String>,
    down: bool,
    link: String,
    repair: String,
    worst: Duration,
    typical: Duration,
    call: Option<Result<Duration, CallError>>,
    calls: mpsc::UnboundedSender<Result<Duration, CallError>>,
    file: watch::Sender<Option<Transfer>>,
}

/// Play until the player leaves or the server is gone for good. `bad` is what `b` turns on,
/// if there is a line that can be bad.
pub async fn play(
    player: Player,
    name: &str,
    line: Option<Line>,
    bad: Weather,
) -> Result<(), Failure> {
    // A panic must not leave a terminal that shows nothing of what one types. It can happen
    // in any thread, so waiting for `screen` to be dropped is not enough.
    let before = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        terminal::give_back();
        before(info);
    }));
    let screen = terminal::Screen::take()?;
    let mut keys = keys::read();
    let (calls, mut answers) = mpsc::unbounded_channel();
    let good = Weather {
        rate: bad.rate,
        ..Weather::default()
    };
    let mut game = Game {
        player,
        name: name.to_owned(),
        line,
        weathers: [good, bad],
        heading: (0.0, 0.0),
        chat: VecDeque::new(),
        typing: None,
        down: false,
        link: "...".into(),
        repair: "...".into(),
        worst: Duration::ZERO,
        typical: Duration::ZERO,
        call: None,
        calls,
        file: watch::channel(None).0,
    };
    let mut shown = Shown::default();
    let mut beat = interval(STEP);
    beat.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut second = interval(Duration::from_secs(1));
    let mut last = Instant::now();
    let ended = loop {
        // Only what comes after the arrows may be more than waiting. The rest of a branch
        // that has begun always runs to its end.
        tokio::select! {
            key = keys.recv() => {
                if !game.press(key.unwrap_or(Key::Quit)).await {
                    break Ok(());
                }
            }
            event = game.player.event() => match event {
                Ok(event) => {
                    if let Some(news) = game.player.take(event).await {
                        game.hear(news);
                    }
                }
                Err(error) => break Err(error),
            },
            Some(call) = answers.recv() => game.call = Some(call),
            _ = second.tick() => game.measure().await,
            _ = beat.tick() => {
                let passed = last.elapsed().as_secs_f32().min(0.2);
                last = Instant::now();
                let Spot { x, y } = game.player.at;
                let (dx, dy) = game.heading;
                let to = Spot { x: x + dx * passed * SPEED, y: y + dy * passed * SPEED };
                game.player.walk(to).await;
                let (columns, rows) = terminal::size().unwrap_or((80, 24));
                let view = game.view().draw(columns.into(), rows.into());
                let mut out = stdout().lock();
                out.write_all(shown.update(&view).as_bytes())?;
                out.flush()?;
            }
        }
    };
    drop(screen);
    game.player.leave().await;
    match ended {
        Err(Error::Ended(reason)) => Err(format!("the server is gone: {reason:?}").into()),
        other => Ok(other?),
    }
}

impl Game {
    fn note(&mut self, color: u8, text: String) {
        self.chat.push_back((color, text));
        if self.chat.len() > LINES {
            self.chat.pop_front();
        }
    }
    fn hear(&mut self, news: News) {
        match news {
            News::Said(None, text) => self.note(FAINT, text),
            News::Said(Some(who), text) => {
                let name = self.player.facts.players.get(&who);
                let name = name.map_or("somebody", |(name, _)| name);
                let line = format!("{name}: {text}");
                self.note(player_color(who.get()), line);
            }
            News::Down(reason) => {
                self.down = true;
                self.note(
                    ALARM,
                    format!("connection lost ({reason:?}), dialing again"),
                );
            }
            News::Back => {
                self.down = false;
                self.note(FAINT, "back in the arena".into());
            }
        }
    }
    /// False if this was the end.
    async fn press(&mut self, key: Key) -> bool {
        if key == Key::Quit {
            return false;
        }
        if let Some(text) = &mut self.typing {
            match key {
                Key::Char(char) if text.chars().count() < MAX_CHAT => text.push(char),
                Key::Back => drop(text.pop()),
                Key::Escape => self.typing = None,
                Key::Enter => {
                    let text = clean(&self.typing.take().unwrap_or_default(), MAX_CHAT);
                    if text.is_empty() {
                        return true;
                    }
                    match self.player.say(&text).await {
                        Ok(()) => {
                            let line = format!("{}: {text}", self.name);
                            self.note(player_color(self.player.me.get()), line);
                        }
                        // The line stays, to try again.
                        Err(error) => {
                            self.note(ALARM, format!("not sent: {error}"));
                            self.typing = Some(text);
                        }
                    }
                }
                _ => {}
            }
            return true;
        }
        match key {
            Key::Up | Key::Char('w') => self.heading = (0.0, -1.0),
            Key::Down | Key::Char('s') => self.heading = (0.0, 1.0),
            Key::Left | Key::Char('a') => self.heading = (-1.0, 0.0),
            Key::Right | Key::Char('d') => self.heading = (1.0, 0.0),
            Key::Char(' ') => self.heading = (0.0, 0.0),
            Key::Enter | Key::Char('t') => self.typing = Some(String::new()),
            Key::Char('r') => self.call(self.player.roll()),
            Key::Char('f') => {
                let running = |t: &Transfer| t.end.is_none();
                if !self.file.borrow().as_ref().is_some_and(running) {
                    let (start, sent, end) = (Instant::now(), 0, None);
                    self.file.send_replace(Some(Transfer { start, sent, end }));
                    tokio::spawn(send_file(self.player.pipe(), self.file.clone()));
                }
            }
            Key::Char('b') => match &self.line {
                Some(line) => {
                    let [good, bad] = self.weathers;
                    line.change(if line.weather() == good { bad } else { good });
                }
                None => self.note(FAINT, "for a bad line, join with --loss 20".into()),
            },
            Key::Char('q') => return false,
            _ => {}
        }
        true
    }
    /// The answer comes back through a channel, so nothing waits for it.
    fn call(&self, call: impl Future<Output = Result<Duration, CallError>> + Send + 'static) {
        let calls = self.calls.clone();
        tokio::spawn(async move {
            // The game may be over.
            let _ = calls.send(call.await);
        });
    }
    async fn measure(&mut self) {
        self.call(self.player.ping());
        if let Some((quality, stats)) = self.player.quality().await {
            self.link = format!(
                "{} ms round trip, {:.1} % lost, {}",
                quality.round_trip.as_millis(),
                f64::from(quality.loss) / 10.0,
                match quality.grade {
                    Grade::Good => "good",
                    Grade::Fair => "fair",
                    Grade::Poor => "poor",
                }
            );
            let rebuilt = stats.packets_rebuilt + stats.messages_rebuilt;
            self.repair = format!("{rebuilt} losses undone without asking");
        }
        let mut delays = std::mem::take(&mut self.player.delays);
        delays.sort_unstable();
        self.typical = delays.get(delays.len() / 2).copied().unwrap_or_default();
        self.worst = delays.last().copied().unwrap_or_default();
    }

    fn view(&mut self) -> View {
        let now = self.player.now();
        let mut players = vec![];
        for (&id, (name, score)) in &self.player.facts.players {
            if id != self.player.me {
                let track = self.player.tracks.get_mut(&id);
                let at = track.and_then(|t| t.at(now));
                players.push((player_color(id.get()), name.clone(), *score, at));
            }
        }
        let me: MemberId = self.player.me;
        let score = self.player.facts.players.get(&me).map_or(0, |p| p.1);
        players.push((TEXT, self.name.clone(), score, Some(self.player.at)));
        View {
            title: format!("Velark demo, {} here", players.len()),
            alarm: self.alarm(),
            coins: self.player.facts.coins.values().copied().collect(),
            players,
            meters: vec![
                ("line", self.link.clone()),
                ("fixed", self.repair.clone()),
                ("feel", self.feel()),
                ("file", self.progress()),
            ],
            chat: self.chat.clone(),
            typing: self.typing.clone(),
        }
    }
    fn alarm(&self) -> String {
        if self.down {
            return "NO CONNECTION".into();
        }
        match self.line.as_ref().map(Line::weather) {
            Some(w) if w.loss > 0.0 || !w.delay.is_zero() || !w.jitter.is_zero() => {
                let (delay, jitter) = (w.delay.as_millis(), w.jitter.as_millis());
                format!("BAD LINE {}% +{delay}-{} ms", w.loss, delay + jitter)
            }
            _ => String::new(),
        }
    }
    fn feel(&self) -> String {
        let call = match self.call {
            Some(Ok(time)) => format!("call {} ms", time.as_millis()),
            Some(Err(_)) => "call failed".into(),
            None => "...".into(),
        };
        let (typical, worst) = (self.typical.as_millis(), self.worst.as_millis());
        format!("moves +{typical} ms (worst +{worst}), {call}")
    }
    fn progress(&self) -> String {
        let mb = |bytes: usize| bytes as f64 / 1e6;
        match *self.file.borrow() {
            None => format!("press f to send {:.0} MB", mb(FILE)),
            Some(Transfer {
                end: Some(Err(e)), ..
            }) => format!("failed: {e}"),
            Some(Transfer { start, sent, end }) => {
                let time = match end {
                    Some(Ok(time)) => time,
                    _ => start.elapsed(),
                };
                let speed = 8.0 * mb(sent) / time.as_secs_f64().max(0.1);
                let word = if end.is_some() { "sent" } else { "of" };
                match end {
                    Some(_) => format!("{:.0} MB {word}, {speed:.1} Mbit/s", mb(sent)),
                    None => format!(
                        "{:.1} {word} {:.0} MB, {speed:.1} Mbit/s",
                        mb(sent),
                        mb(FILE)
                    ),
                }
            }
        }
    }
}
