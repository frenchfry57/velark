//! CPU time of a session with bulk on a simulated line, without system calls. Both ends count.
//! Arguments: Mbit/s, RTT ms, small messages a second, simulated seconds.
use std::{
    collections::VecDeque,
    net::SocketAddr,
    time::{Duration, Instant},
};
use velark_native::{ChannelConfig, Config, Endpoint, Event, Identity, MAX_DATAGRAM, Sent};

/// On the processor, in ns.
fn cpu() -> u64 {
    let s = std::fs::read_to_string("/proc/self/schedstat").expect("schedstat");
    s.split(' ')
        .next()
        .and_then(|n| n.parse().ok())
        .expect("a number")
}
type Line = VecDeque<(Instant, usize, [u8; MAX_DATAGRAM])>;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<f64> = std::env::args()
        .skip(1)
        .map(|a| a.parse().expect("number"))
        .collect();
    let (rate, delay) = (args[0] / 8.0 * 1e6, Duration::from_secs_f64(args[1] / 2e3));
    let every = (args[2] > 0.0).then(|| Duration::from_secs_f64(1.0 / args[2]));
    let (c, s) = (Identity::generate()?, Identity::generate()?);
    let channels = vec![
        ChannelConfig::reliable(1).window(2048).queue_bytes(4 << 20),
        ChannelConfig::reliable(2).priority(0),
    ];
    let start = Instant::now();
    let (key, allow) = (s.public(), c.public());
    let mut client = Endpoint::new(start, Config::new(c, channels.clone()))?;
    let mut server = Endpoint::new(start, Config::new(s, channels).allow(allow))?;
    let to_a = SocketAddr::from(([127, 0, 0, 1], 1));
    let to_b = SocketAddr::from(([127, 0, 0, 1], 2));
    let id = client.connect(start, to_b, key).ok_or("connect")?;
    let (mut there, mut back): (Line, Line) = Default::default();
    let end = start + Duration::from_secs_f64(args[3]);
    let (mut now, mut free, mut small_at) = (start, start, start);
    let (mut up, mut bulk, mut small, mut packets, mut full) = (false, 0u64, 0u64, 0u64, 0u64);
    let (mut out, mut reply) = ([0; MAX_DATAGRAM], [0; MAX_DATAGRAM]);
    let payload = [7; 1100];
    let before = cpu();
    while now < end {
        // The line drops what would wait for more than 300 ms.
        macro_rules! launch {
            ($buf:expr, $n:expr) => {{
                packets += 1;
                let begin = free.max(now);
                if begin - now < Duration::from_millis(300) {
                    free = begin + Duration::from_secs_f64(($n + 28) as f64 / rate);
                    there.push_back((free + delay, $n, $buf));
                }
            }};
        }
        if up {
            if let Some(every) = every.filter(|_| small_at <= now) {
                small_at += every;
                if let Ok((Sent::Datagram(n), _)) =
                    client.send(now, id, 2, &payload[..40], &mut out)
                {
                    launch!(out, n);
                }
            }
            loop {
                match client.send(now, id, 1, &payload, &mut out) {
                    Ok((Sent::Datagram(n), _)) => launch!(out, n),
                    Ok(_) => {}
                    Err(_) => break,
                }
            }
        }
        while let Some((n, _)) = client.poll_transmit(now, &mut out) {
            launch!(out, n);
        }
        full += 1;
        while let Some((n, _)) = server.poll_transmit(now, &mut out) {
            back.push_back((now + delay, n, out));
        }
        let mut next = end;
        for at in [there.front().map(|p| p.0), back.front().map(|p| p.0)] {
            next = next.min(at.unwrap_or(end));
        }
        for at in [client.next_timeout(), server.next_timeout()] {
            next = next.min(at.unwrap_or(end));
        }
        if up && every.is_some() {
            next = next.min(small_at);
        }
        now = now.max(next);
        if there.front().is_some_and(|p| p.0 <= now) {
            let (_, n, mut buf) = there.pop_front().ok_or("packet")?;
            let answer = server.receive(now, to_a, &mut buf[..n], &mut reply, |e| {
                if let Event::Message { channel, .. } = e {
                    match channel {
                        1 => bulk += 1,
                        _ => small += 1,
                    }
                }
            });
            if let Some(n) = answer {
                back.push_back((now + delay, n, reply));
            }
        }
        if back.front().is_some_and(|p| p.0 <= now) {
            let (_, n, mut buf) = back.pop_front().ok_or("packet")?;
            let answer = client.receive(now, to_b, &mut buf[..n], &mut reply, |e| {
                up |= matches!(e, Event::Connected { .. });
            });
            if let Some(n) = answer {
                launch!(reply, n);
            }
        }
        if client.next_timeout().is_some_and(|t| t <= now) {
            client.on_timeout(now, |_| {});
        }
        if server.next_timeout().is_some_and(|t| t <= now) {
            server.on_timeout(now, |_| {});
        }
    }
    let spent = (cpu() - before) as f64;
    assert!(bulk > 100, "no bulk");
    println!(
        "{:.1} {bulk} {small} {packets} {full}",
        spent / (bulk + small) as f64
    );
    Ok(())
}
