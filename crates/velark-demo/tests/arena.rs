//! A host and several bots over real sockets, on a good and on a bad line.
use std::time::Duration;
use velark_demo::{
    arena::COINS,
    bots::{Plan, Reports, run},
    host::Host,
    line::Weather,
};
use velark_kit::Identity;

async fn play(bots: usize, weather: Option<Weather>) -> Reports {
    let here = "127.0.0.1:0".parse().unwrap();
    let identity = Identity::generate().unwrap();
    let host = Host::start(here, identity, |_| {}).await.unwrap();
    let plan = Plan {
        bots,
        time: Some(Duration::from_secs(6)),
        talk: Duration::from_millis(250),
        weather,
        file: false,
    };
    let reports = run(host.invite, plan).await.unwrap();
    host.stop().await.unwrap();
    println!("{reports}");
    reports
}

/// What must hold on any line.
fn check(all: &Reports) {
    // Includes that everybody sees everybody where they really are.
    assert!(all.agreed, "{all:#?}");
    let one = &all.bots[0];
    assert_eq!(one.facts.players.len(), all.bots.len());
    assert_eq!(one.facts.coins.len(), COINS as usize);
    for bot in &all.bots {
        assert_eq!(bot.losses, 0, "a lost session");
        assert_eq!(bot.facts, one.facts);
        assert!(bot.said > 5, "said only {}", bot.said);
        for other in all.bots.iter().filter(|other| other.me != bot.me) {
            // Each line once and in order, from the first to the last.
            let all_of_it: Vec<u32> = (0..other.said).collect();
            assert_eq!(bot.heard[&other.me.unwrap()], all_of_it);
        }
    }
    // A call runs once: every coin that a bot was given is one point, and no other is. Of a
    // call without an answer nobody knows.
    let points: u32 = one.facts.players.values().map(|(_, score)| score).sum();
    let won: u32 = all.bots.iter().map(|b| b.won).sum();
    let unsure: u32 = all.bots.iter().map(|b| b.unsure).sum();
    assert!((won..=won + unsure).contains(&points), "{points} of {won}");
    assert!(won > 0, "nobody took a coin");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_good_line() {
    check(&play(6, None).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bad_line() {
    let reports = play(5, Some(Weather::BAD)).await;
    check(&reports);
    // It was bad: a call takes at least the way there and back.
    let calls = reports.bots.iter().flat_map(|b| &b.calls);
    assert!(calls.min().unwrap() >= &Duration::from_millis(80));
}
