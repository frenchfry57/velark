//! Players without a keyboard, for company, for load and for the tests.
use crate::{
    Failure,
    arena::{Invite, Spot},
    host::below,
    line::{Line, Weather},
    player::{Facts, News, Player, STEP},
};
use std::{
    collections::BTreeMap,
    fmt,
    time::{Duration, Instant},
};
use tokio::{
    sync::watch,
    task::JoinSet,
    time::{MissedTickBehavior, interval, sleep},
};
use velark_kit::MemberId;

const NAMES: [&str; 8] = ["Ada", "Ben", "Cleo", "Dan", "Eve", "Finn", "Gwen", "Hugo"];
const LINES: [&str; 6] = [
    "that coin was mine",
    "nice weather today",
    "who rolls a six?",
    "over here!",
    "I can see all of you",
    "try the big file",
];
/// Cells a second.
const SPEED: f32 = 9.0;
/// How long the last messages and changes may take to reach everybody.
const PATIENCE: Duration = Duration::from_secs(20);

#[derive(Clone, Copy, Debug)]
pub struct Plan {
    pub bots: usize,
    /// How long they play. `None` is until the future is dropped.
    pub time: Option<Duration>,
    /// Each says something this often. The dice is rolled and a ping sent as often.
    pub talk: Duration,
    /// Each bot gets a line of its own with this weather.
    pub weather: Option<Weather>,
}

/// What one bot did and what it knows of the others.
#[derive(Clone, Debug, Default)]
pub struct Report {
    pub me: Option<MemberId>,
    pub at: Spot,
    pub facts: Facts,
    /// Where it saw the others last.
    pub seen: BTreeMap<MemberId, Spot>,
    /// Lines that it said, and the numbers of those it heard, in the order that they came.
    pub said: u32,
    pub heard: BTreeMap<MemberId, Vec<u32>>,
    /// Lines of the server, such as what the dice show.
    pub told: Vec<String>,
    pub won: u32,
    pub unsure: u32,
    /// Positions of others that came, and that did not.
    pub arrived: u64,
    pub missing: u64,
    pub delays: Vec<Duration>,
    pub calls: Vec<Duration>,
    pub failed_calls: u32,
    /// Sessions that were lost.
    pub losses: u32,
}

/// All bots at the end.
#[derive(Debug)]
pub struct Reports {
    pub bots: Vec<Report>,
    /// Nobody missed anything that must arrive, and all agree on the state. If not, time
    /// ran out before that.
    pub agreed: bool,
}

/// Let them play. At the end they stand still and are silent until everything has arrived.
pub async fn run(invite: Invite, plan: Plan) -> Result<Reports, Failure> {
    let end = plan.time.map(|time| Instant::now() + time);
    let mut tasks = JoinSet::new();
    let mut reports = vec![];
    for i in 0..plan.bots {
        let line = match plan.weather {
            Some(weather) => Some(Line::start(invite.addr, weather).await?),
            None => None,
        };
        let name = match i / NAMES.len() {
            0 => NAMES[i].to_owned(),
            more => format!("{}{}", NAMES[i % NAMES.len()], more + 1),
        };
        // One after the other, because a server takes only so many handshakes a second.
        let player = Player::join(invite, line.as_ref().map(|l| l.addr), &name).await?;
        let (tell, report) = watch::channel(Report::default());
        reports.push(report);
        tasks.spawn(async move {
            // The line lasts as long as its bot.
            let _line = line;
            play(player, plan, i, end, tell).await
        });
    }
    let deadline = end.map(|end| end + PATIENCE);
    loop {
        tokio::select! {
            // They only end by themselves if something is wrong.
            Some(ended) = tasks.join_next() => {
                ended??;
                return Err("a bot stopped".into());
            }
            () = sleep(Duration::from_millis(100)) => {}
        }
        if end.is_none_or(|end| Instant::now() < end) {
            continue;
        }
        let bots: Vec<_> = reports.iter().map(|r| r.borrow().clone()).collect();
        let agreed = agree(&bots);
        if agreed || deadline.is_some_and(|at| at <= Instant::now()) {
            return Ok(Reports { bots, agreed });
        }
    }
}

/// Whether everybody knows the same, has heard all and sees all others where they stand.
fn agree(bots: &[Report]) -> bool {
    let all = |of: &dyn Fn(&Report, &Report) -> bool| {
        bots.iter().all(|a| {
            let mut others = bots.iter().filter(|b| b.me != a.me);
            others.all(|b| of(a, b))
        })
    };
    all(&|a, b| {
        let Some(them) = b.me else { return false };
        let heard = a
            .heard
            .get(&them)
            .map_or(0, |lines| lines.last().map_or(0, |n| n + 1));
        // On the wire a place is rounded.
        let near = |s: &Spot| (s.x - b.at.x).abs() < 0.01 && (s.y - b.at.y).abs() < 0.01;
        a.facts == b.facts && heard == b.said && a.seen.get(&them).is_some_and(near)
    })
}

async fn play(
    mut player: Player,
    plan: Plan,
    number: usize,
    end: Option<Instant>,
    tell: watch::Sender<Report>,
) -> Result<(), Failure> {
    let mut report = Report::default();
    let mut beat = interval(STEP);
    beat.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut calls = JoinSet::new();
    // Not all at the same moment.
    let mut talks = Instant::now() + plan.talk.mul_f64((number + 1) as f64 / plan.bots as f64);
    let mut at = Spot {
        x: below(40).into(),
        y: below(26).into(),
    };
    let mut goal = at;
    loop {
        tokio::select! {
            event = player.event() => match player.take(event?).await {
                Some(News::Said(Some(who), text)) => {
                    // People may be there as well, whose lines have no number.
                    let number = text.strip_prefix('#').and_then(|t| t.split(' ').next());
                    if let Some(n) = number.and_then(|n| n.parse().ok()) {
                        report.heard.entry(who).or_default().push(n);
                    }
                }
                Some(News::Said(None, text)) => report.told.push(text),
                Some(News::Down(_)) => report.losses += 1,
                Some(News::Back) | None => {}
            },
            _ = beat.tick() => {
                let playing = end.is_none_or(|end| Instant::now() < end);
                if playing {
                    (at, goal) = step(at, goal, &player);
                    if talks <= Instant::now() {
                        talks += plan.talk;
                        let line = LINES[(report.said as usize + number) % LINES.len()];
                        // It fails while the connection is lost.
                        let said = player.say(&format!("#{} {line}", report.said)).await;
                        report.said += u32::from(said.is_ok());
                        calls.spawn(player.ping());
                        if report.said % 4 == 1 {
                            calls.spawn(player.roll());
                        }
                    }
                    player.walk(at).await;
                } else {
                    // Standing still, and not taking a coin that happens to appear here.
                    player.stand();
                    player.settle().await;
                }
                while let Some(done) = calls.try_join_next() {
                    match done? {
                        Ok(time) => report.calls.push(time),
                        Err(_) => report.failed_calls += 1,
                    }
                }
                if end.is_some() && !playing {
                    publish(&mut report, &mut player, calls.is_empty(), &tell);
                }
            }
        }
        if plan.time.is_none() {
            // Nobody will ask what happened.
            report.heard.clear();
            report.told.clear();
            report.calls.clear();
            player.delays.clear();
        }
    }
}

/// Towards the nearest coin, but not always, or all would run to the same one.
fn step(at: Spot, goal: Spot, player: &Player) -> (Spot, Spot) {
    let (x, y) = (goal.x - at.x, goal.y - at.y);
    let far = x.hypot(y);
    let step = SPEED * STEP.as_secs_f32();
    if far > step && below(60) > 0 {
        let to = Spot {
            x: at.x + x / far * step,
            y: at.y + y / far * step,
        };
        return (to.inside(), goal);
    }
    let coins = player.facts.coins.values();
    let goal = match coins.cloned().nth(below(6).into()) {
        Some((x, y)) => (x, y),
        None => (below(42), below(28)),
    };
    let goal = Spot {
        x: f32::from(goal.0) + 0.5,
        y: f32::from(goal.1) + 0.5,
    };
    (at, goal)
}

fn publish(report: &mut Report, player: &mut Player, idle: bool, tell: &watch::Sender<Report>) {
    // Before every call is over, its effect may still come.
    if !idle || player.busy() {
        return;
    }
    report.me = Some(player.me);
    report.at = player.at;
    report.facts = player.facts.clone();
    let last = |(id, track): (&MemberId, &crate::track::Track)| Some((*id, track.last()?));
    report.seen = player.tracks.iter().filter_map(last).collect();
    report.arrived = player.tracks.values().map(|t| t.arrived).sum();
    report.missing = player.tracks.values().map(|t| t.missing).sum();
    report.delays.append(&mut player.delays);
    (report.won, report.unsure) = (player.won, player.unsure);
    tell.send_replace(report.clone());
}

/// The value below which `percent` of them lie, in milliseconds.
fn percentile(sorted: &[Duration], percent: usize) -> String {
    let at = sorted.len().saturating_sub(1) * percent / 100;
    let value = sorted.get(at);
    value.map_or("-".into(), |v| {
        format!("{:.1} ms", v.as_secs_f64() * 1000.0)
    })
}

impl fmt::Display for Reports {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let sum = |of: fn(&Report) -> u64| self.bots.iter().map(of).sum::<u64>();
        let sorted = |of: fn(&Report) -> &Vec<Duration>| {
            let mut all: Vec<_> = self.bots.iter().flat_map(of).copied().collect();
            all.sort_unstable();
            all
        };
        let (arrived, missing) = (sum(|b| b.arrived), sum(|b| b.missing));
        let share = 100.0 * arrived as f64 / (arrived + missing).max(1) as f64;
        let late = sorted(|b| &b.delays);
        let calls = sorted(|b| &b.calls);
        writeln!(
            f,
            "positions  {arrived} of {} arrived ({share:.1} %)",
            arrived + missing
        )?;
        writeln!(
            f,
            "           later than the fastest by {} (half), {} (99 of 100)",
            percentile(&late, 50),
            percentile(&late, 99)
        )?;
        let heard = sum(|b| b.heard.values().map(|lines| lines.len() as u64).sum());
        let said = sum(|b| b.said.into());
        writeln!(
            f,
            "chat       {said} lines said, {heard} heard by the others"
        )?;
        writeln!(
            f,
            "calls      {} answered, {} not, in {} (half), {} (99 of 100)",
            calls.len(),
            sum(|b| b.failed_calls.into()),
            percentile(&calls, 50),
            percentile(&calls, 99)
        )?;
        writeln!(
            f,
            "coins      {} taken, {} calls without an answer",
            sum(|b| b.won.into()),
            sum(|b| b.unsure.into())
        )?;
        writeln!(f, "sessions   {} lost", sum(|b| b.losses.into()))?;
        f.write_str(match self.agreed {
            true => "at the end all heard everything and agree on the state",
            false => "AT THE END SOMETHING WAS STILL MISSING",
        })
    }
}
