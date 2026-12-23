//! Sustained synthetic overload on one authenticated IPv4 loopback connection.
mod support;
use std::time::{Duration, Instant};
use velark::{
    metrics::Latencies,
    profile::{Map, Profile},
    queue::{Admission, Pacer, Policy, Queue},
    session::{Event, Message, Receiver, Sender, split},
    tls::Error,
};

const TICKS: usize = 1000;
const ORDER: [usize; 8] = [1, 2, 2, 2, 2, 2, 2, 0];
const TOTAL: usize = TICKS * ORDER.len();
const CLASSES: [(&str, u8, Profile, usize); 3] = [
    ("cursor", 2, Profile::CURSOR, 32),
    ("voice", 3, Profile::VOICE, 192),
    ("video", 4, Profile::VIDEO, 960),
];

#[derive(Default)]
struct Observation {
    captured: Option<Instant>,
    transmitted: bool,
    arrived: Option<Instant>,
}

fn class(id: usize) -> usize {
    ORDER[id % ORDER.len()]
}

async fn produce(mut tx: Sender) -> Result<Vec<Observation>, Error> {
    let mut records: Vec<_> = (0..TOTAL).map(|_| Observation::default()).collect();
    let mut queue = Queue::new(6, 4096);
    assert!(queue.reserve_interactive(2, 256));
    let mut pacer = Pacer::for_datagrams(280_000, 4096, Instant::now()).ok_or("pacer")?;
    let mut interval = tokio::time::interval(Duration::from_millis(10));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    for tick in 0..TICKS {
        interval.tick().await;
        for (slot, &index) in ORDER.iter().enumerate() {
            let id = tick * ORDER.len() + slot;
            let (_, channel, profile, size) = CLASSES[index];
            let mut payload = [channel; 960];
            payload[..4].copy_from_slice(&(id as u32).to_be_bytes());
            let start = Instant::now();
            records[id].captured = Some(start);
            let packet = profile
                .packet(channel, &payload[..size], start)
                .ok_or("bad packet")?;
            if queue.push(packet, start) == Admission::Expired {
                return Err("nonpositive lifetime".into());
            }
        }
        while let Ok(Some(packet)) = queue.take(Instant::now(), Policy::Priority, Some(&mut pacer))
        {
            let id = u32::from_be_bytes(packet.payload()[..4].try_into()?) as usize;
            records[id].transmitted = tx.send_pending(packet).await?.is_some();
        }
    }
    // Anything still queued is a local drop at end of trace.
    Ok(records)
}

fn record(data: Message, now: Instant, arrivals: &mut [Option<Instant>]) -> Result<(), Error> {
    let bytes = &data.payload;
    let id = u32::from_be_bytes(bytes.get(..4).ok_or("short ID")?.try_into()?) as usize;
    let slot = arrivals.get_mut(id).ok_or("out of range ID")?;
    let (_, channel, profile, size) = CLASSES[class(id)];
    if slot.is_some()
        || data.header.channel != channel
        || data.header.mode != profile.mode
        || bytes.len() != size
        || bytes[4..].iter().any(|b| *b != channel)
    {
        return Err("mismatched or duplicate delivery".into());
    }
    *slot = Some(now);
    Ok(())
}

async fn collect(mut rx: Receiver, arrivals: &mut [Option<Instant>]) -> Result<(), Error> {
    let mut map = Map::default();
    for (_, ch, p, _) in CLASSES {
        map.set(ch, Some(p))
    }
    loop {
        match rx.recv_checked(&map).await? {
            Event::Data(m) => record(m, Instant::now(), arrivals)?,
            Event::Stale => continue,
            _ => return Err("invalid benchmark frame".into()),
        }
    }
}

#[derive(Default, Debug)]
struct Totals {
    offered: usize,
    local: usize,
    missing: usize,
    late: usize,
    useful: usize,
    p99_us: Option<u128>,
}
fn summarize(records: &[Observation], index: usize) -> Result<Totals, Error> {
    let mut out = Totals::default();
    let mut latencies = Latencies::new(records.len());
    for (id, r) in records
        .iter()
        .enumerate()
        .filter(|(id, _)| class(*id) == index)
    {
        let start = r.captured.ok_or("incomplete trace")?;
        out.offered += 1;
        match (r.transmitted, r.arrived) {
            (false, None) => out.local += 1,
            (true, None) => out.missing += 1,
            (false, Some(_)) => return Err("unexpected delivery".into()),
            (true, Some(at)) => {
                let delay = at.checked_duration_since(start).ok_or("clock mismatch")?;
                latencies.record(delay);
                if delay < CLASSES[class(id)].2.lifetime {
                    out.useful += 1
                } else {
                    out.late += 1
                }
            }
        }
    }
    out.p99_us = latencies.report().map(|p| p.p99.as_micros());
    Ok(out)
}

async fn run() -> Result<(), Error> {
    let (a, b) = support::pair().await?;
    // Hold the connection open for the receiver's bounded drain interval.
    let (tx, _) = split(a.clone());
    let (_, rx) = split(b);
    let mut arrivals = vec![None; TOTAL];
    let mut records = {
        let receive = collect(rx, &mut arrivals);
        tokio::pin!(receive);
        let records = tokio::select! {
            r=produce(tx)=>r?,
            result=&mut receive=>return result,
        };
        if let Ok(result) = tokio::time::timeout(Duration::from_millis(250), receive).await {
            return result;
        }
        records
    };
    drop(a);
    for (r, arrival) in records.iter_mut().zip(arrivals) {
        r.arrived = arrival
    }
    println!("class,offered,local_drop,missing,late,useful,delivered_p99_us");
    for (index, (name, _, _, _)) in CLASSES.iter().enumerate() {
        let s = summarize(&records, index)?;
        let tail = s.p99_us.map(|n| n.to_string()).unwrap_or_default();
        println!(
            "{name},{},{},{},{},{},{tail}",
            s.offered, s.local, s.missing, s.late, s.useful
        );
        if s.useful + s.late == 0 {
            return Err("no delivery for traffic class".into());
        }
    }
    Ok(())
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    tokio::time::timeout(Duration::from_secs(45), run()).await?
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn missing_and_late_stay_in_denominator() {
        let now = Instant::now();
        let mut records: Vec<_> = (0..ORDER.len())
            .map(|_| Observation {
                captured: Some(now),
                ..Default::default()
            })
            .collect();
        records[1].transmitted = true;
        records[2].transmitted = true;
        records[2].arrived = Some(now + Profile::VIDEO.lifetime);
        records[3].transmitted = true;
        records[3].arrived = Some(now + Duration::from_millis(1));
        let t = summarize(&records, 2).unwrap();
        assert_eq!(
            (t.offered, t.local, t.missing, t.late, t.useful),
            (6, 3, 1, 1, 1)
        );
        assert_eq!(t.p99_us, Some(80000));
    }
    #[test]
    fn invalid_identifiers_are_rejected_before_indexing() {
        let mut out = [None];
        for v in [vec![], vec![255; 4], vec![0; 4]] {
            let message = Message {
                header: velark::wire::Header {
                    mode: Profile::VOICE.mode,
                    channel: 3,
                    sequence: 0,
                },
                payload: v.into(),
            };
            assert!(record(message, Instant::now(), &mut out).is_err());
            assert!(out[0].is_none());
        }
    }
}
