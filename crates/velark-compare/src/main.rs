//! Sends the same game traffic over several transports at once, each behind its own
//! relay with the same delay and the same sequence of losses.
//!
//! `velark-compare [seconds] [runs] [paths]`, defaults `30 5` and all paths, or those whose
//! name contains the third argument. Runs differ in their losses.
mod load;
mod relay;
mod transport;

use load::{Ages, DEADLINE, KINDS, Kind, Log};
use relay::{Path, Relay};
use std::{
    sync::{Arc, atomic::Ordering::Relaxed, mpsc},
    time::Duration,
};
use transport::{ALL, Error, Job, Transport};

const DRAIN: Duration = Duration::from_secs(3);

struct Outcome {
    voice: Ages,
    event: Ages,
    /// Bytes on the wire in both directions, headers included.
    bytes: u64,
    payload: f64,
}

fn measure(kind: Transport, path: Path, length: Duration, seed: u64) -> Result<Outcome, Error> {
    let log = Arc::new(Log::default());
    let (tell, to) = mpsc::channel();
    let (lossy, control) = mpsc::channel::<Arc<relay::Control>>();
    let job = Job {
        to,
        connected: Box::new(move || {
            if let Ok(c) = control.recv() {
                c.lossy.store(true, Relaxed);
            }
        }),
        length,
        drain: DRAIN,
    };
    let (server, client) = transport::start(kind, job, log.clone())?;
    let relay = Relay::start(server, path, seed)?;
    lossy.send(relay.control.clone())?;
    tell.send(relay.addr)?;
    client.join().map_err(|_| "client panicked")??;
    let [voice, event] = KINDS.map(|k| log.ages(k, length));
    let payload: f64 = KINDS
        .iter()
        .map(|k| k.len() as f64 * length.as_secs_f64() / k.every().as_secs_f64())
        .sum();
    Ok(Outcome {
        voice,
        event,
        bytes: relay.control.bytes.load(Relaxed),
        payload,
    })
}

fn ms(d: Duration) -> String {
    if d == Duration::MAX {
        "lost".into()
    } else {
        format!("{:.1}", d.as_secs_f64() * 1e3)
    }
}

/// The middle and the largest of a figure over all runs. A stall in one run of a busy
/// machine would dominate a mean or a pooled percentile.
fn spread<T: PartialOrd + Copy>(runs: &[Outcome], figure: impl Fn(&Outcome) -> T) -> (T, T) {
    let mut all: Vec<T> = runs.iter().map(figure).collect();
    all.sort_by(|a, b| a.partial_cmp(b).expect("comparable"));
    (all[all.len() / 2], all[all.len() - 1])
}

fn main() -> Result<(), Error> {
    let mut args = std::env::args().skip(1);
    let seconds = args.next().map_or(Ok(30), |a| a.parse())?;
    let seeds: u64 = args.next().map_or(Ok(5), |a| a.parse())?;
    let wanted = args.next().unwrap_or_default();
    if seconds == 0 || seeds == 0 {
        return Err("seconds and runs must be positive".into());
    }
    let length = Duration::from_secs(seconds);
    let path = |rtt, loss| Path {
        one_way: Duration::from_millis(rtt) / 2,
        loss,
        outage: None,
    };
    let outages = Path {
        outage: Some(Duration::from_millis(80)),
        ..path(100, 10.0)
    };
    println!(
        "{seeds} runs of {seconds} s: median, and the worst run in brackets. Voice: {} B every {} ms, useless after {} ms. Events: {} B every {} ms, reliable and ordered.\n",
        Kind::Voice.len(),
        Kind::Voice.every().as_millis(),
        DEADLINE.as_millis(),
        Kind::Event.len(),
        Kind::Event.every().as_millis(),
    );
    println!(
        "| Transport | Voice missed % | Voice p99 ms | Event p50 ms | Event p99 ms | Event p99.5 ms | Events lost | Wire / payload |"
    );
    println!("|---|--:|--:|--:|--:|--:|--:|--:|");
    for (name, path) in [
        ("no loss, 10 ms RTT", path(10, 0.0)),
        ("1 % loss, 10 ms RTT", path(10, 1.0)),
        ("5 % loss, 10 ms RTT", path(10, 5.0)),
        ("no loss, 40 ms RTT", path(40, 0.0)),
        ("5 % loss, 40 ms RTT", path(40, 5.0)),
        ("5 % loss, 100 ms RTT", path(100, 5.0)),
        ("20 % loss, 100 ms RTT", path(100, 20.0)),
        ("10 % loss in outages of 80 ms, 100 ms RTT", outages),
    ] {
        if !name.contains(&wanted) {
            continue;
        }
        println!("| **{name}** | | | | | | | |");
        // All at once, so that background load falls on every transport alike.
        let runs = ALL.map(|kind| {
            let run = |seed| std::thread::spawn(move || measure(kind, path, length, seed * 1000));
            (kind, (1..=seeds).map(run).collect::<Vec<_>>())
        });
        for (kind, handles) in runs {
            let mut runs = Vec::new();
            for handle in handles {
                let run = handle.join().map_err(|_| "run panicked")?;
                runs.push(run.map_err(|e| format!("{name}, {}: {e}", kind.name()))?);
            }
            let missed = spread(&runs, |o| o.voice.missed(DEADLINE));
            let voice = spread(&runs, |o| o.voice.percentile(0.99));
            let usual = spread(&runs, |o| o.event.percentile(0.5));
            let event = spread(&runs, |o| o.event.percentile(0.99));
            let slowest = spread(&runs, |o| o.event.percentile(0.995));
            println!(
                "| {} | {:.2} ({:.2}) | {} ({}) | {} ({}) | {} ({}) | {} ({}) | {} | {:.2} |",
                kind.name(),
                missed.0,
                missed.1,
                ms(voice.0),
                ms(voice.1),
                ms(usual.0),
                ms(usual.1),
                ms(event.0),
                ms(event.1),
                ms(slowest.0),
                ms(slowest.1),
                runs.iter().map(|o| o.event.lost()).sum::<usize>(),
                spread(&runs, |o| o.bytes as f64 / o.payload).0,
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Judged by delivery, not by time, so a busy machine does not matter.
    #[test]
    fn every_transport_does_what_its_row_claims() {
        let length = Duration::from_secs(4);
        let run = |loss| {
            let path = Path {
                one_way: Duration::from_millis(10),
                loss,
                outage: None,
            };
            ALL.map(|kind| {
                std::thread::spawn(move || (kind, measure(kind, path, length, 5).unwrap()))
            })
            .map(|r| r.join().unwrap())
        };
        for (kind, o) in run(0.0) {
            assert_eq!((o.voice.lost(), o.event.lost()), (0, 0), "{kind:?}");
            assert!(o.bytes as f64 > o.payload, "{kind:?} bypassed the relay");
        }
        for (kind, o) in run(15.0) {
            if kind == Transport::UdpRepeating {
                // It promises nothing, but should repair most.
                assert!(o.voice.missed(Duration::from_secs(60)) < 5.0);
                continue;
            }
            let repairs = kind != Transport::Udp;
            assert_eq!(o.event.lost() == 0, repairs, "{kind:?}");
            let plain = matches!(
                kind,
                Transport::Udp | Transport::QuinnDatagrams | Transport::EnetUnreliable
            );
            assert_eq!(
                o.voice.missed(Duration::from_secs(60)) > 5.0,
                plain,
                "{kind:?}"
            );
        }
    }
}
