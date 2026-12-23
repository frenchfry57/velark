//! Where the time goes: CPU cost of protocol steps next to the system calls they add to.
//!
//! Prints the median batch average, in nanoseconds per operation.
use std::{
    hint::black_box,
    net::{SocketAddr, UdpSocket},
    time::{Duration, Instant},
};
use velark_native::{
    ChannelConfig, Config, Endpoint, Event, Identity, MAX_DATAGRAM, Sent, net::Socket,
};

type Error = Box<dyn std::error::Error>;
const WAIT: Duration = Duration::from_millis(100);

fn time(name: &str, mut f: impl FnMut()) {
    const BATCH: u32 = 200;
    let mut all: Vec<Duration> = (0..200)
        .map(|_| {
            let t = Instant::now();
            (0..BATCH).for_each(|_| f());
            t.elapsed() / BATCH
        })
        .collect();
    all.sort_unstable();
    println!("{name:<44} {:>7}", all[100].as_nanos());
}

fn main() -> Result<(), Error> {
    time("clock read", || {
        black_box(Instant::now());
    });
    let any = SocketAddr::from(([127, 0, 0, 1], 0));
    let (a, b) = (UdpSocket::bind(any)?, UdpSocket::bind(any)?);
    let (to_a, to_b) = (a.local_addr()?, b.local_addr()?);
    let mut buf = [0; 1500];
    for size in [256, 256 + 49] {
        time(&format!("UDP send_to + recv_from, {size} B"), || {
            a.send_to(&[7; 1500][..size], to_b).expect("send");
            b.recv_from(&mut buf).expect("receive");
        });
    }
    a.connect(to_b)?;
    b.connect(to_a)?;
    time("UDP send + recv connected, 256 B", || {
        a.send(&[7; 256]).expect("send");
        b.recv(&mut buf).expect("receive");
    });
    b.set_read_timeout(Some(Duration::from_millis(4)))?;
    time("the same with a receive timeout", || {
        a.send(&[7; 256]).expect("send");
        b.recv(&mut buf).expect("receive");
    });

    let sizes = [0, 64, 256, 1100].map(|size| (size, 1));
    for (size, sessions) in sizes.into_iter().chain([(100, 100), (100, 1000)]) {
        let (c, s) = (Identity::generate()?, Identity::generate()?);
        let channels = vec![ChannelConfig::latest(1)];
        let now = Instant::now();
        let allow = c.public();
        let key = s.public();
        let mut client = Endpoint::new(now, Config::new(c, channels.clone()))?;
        let mut config = Config::new(s, channels).allow(allow);
        config.max_sessions_per_peer = sessions;
        config.handshakes_per_second = u32::MAX;
        let mut server = Endpoint::new(now, config)?;
        let (mut out, mut reply) = ([0; MAX_DATAGRAM], [0; MAX_DATAGRAM]);
        let mut pairs = vec![];
        while pairs.len() < sessions {
            let id = client.connect(now, to_b, key).ok_or("connect")?;
            let mut peer = None;
            while peer.is_none() {
                while let Some((n, _)) = client.poll_transmit(now, &mut out) {
                    if let Some(n) = server.receive(now, to_a, &mut out[..n], &mut reply, |e| {
                        if let Event::Connected { conn, .. } = e {
                            peer = Some(conn);
                        }
                    }) {
                        client.receive(now, to_b, &mut reply[..n], &mut out, |_| {});
                    }
                }
            }
            pairs.push((id, peer.ok_or("connected")?));
        }
        let data = [7; MAX_DATAGRAM];
        let mut trip = |from: &mut Endpoint, id, to: &mut Endpoint, addr, back| {
            let now = Instant::now();
            let n = match from.send(now, id, 1, &data[..size], &mut out) {
                Ok((Sent::Datagram(n), _)) => n,
                // A preempted batch inflates the RTT, and pacing then applies.
                Ok(_) => loop {
                    let now = Instant::now();
                    from.on_timeout(now, |_| {});
                    if let Some((n, _)) = from.poll_transmit(now, &mut out) {
                        break n;
                    }
                },
                Err(e) => panic!("{e}"),
            };
            let mut got = 0;
            to.receive(now, addr, &mut out[..n], &mut reply, |e| {
                if let Event::Message { payload, .. } = e {
                    got = payload.len();
                }
            });
            assert_eq!(got, size);
            while let Some((n, _)) = from.poll_transmit(now, &mut out) {
                to.receive(now, addr, &mut out[..n], &mut reply, |_| {});
            }
            while let Some((n, _)) = to.poll_transmit(now, &mut out) {
                from.receive(now, back, &mut out[..n], &mut reply, |_| {});
            }
        };
        let mut turns = (0..sessions).cycle();
        time(
            &format!("protocol echo, {sessions} sessions, {size} B"),
            || {
                let (id, peer) = pairs[turns.next().unwrap_or(0)];
                trip(&mut client, id, &mut server, to_a, to_b);
                trip(&mut server, peer, &mut client, to_b, to_a);
            },
        );
    }

    for busy in [false, true] {
        let (c, s) = (Identity::generate()?, Identity::generate()?);
        let channels = vec![ChannelConfig::latest(1)];
        let (key, config) = (s.public(), Config::new(c.clone(), channels.clone()));
        let mut server = Socket::listen(any, Config::new(s, channels).allow(c.public()))?;
        let to = server.local_addr()?;
        let dial = std::thread::spawn(move || Socket::connect(any, to, key, config));
        let mut peer = None;
        while peer.is_none() {
            server.poll(WAIT, |e| {
                if let Event::Connected { conn, .. } = e {
                    peer = Some(conn);
                }
            })?;
        }
        let peer = peer.ok_or("connected")?;
        let (mut client, id) = dial.join().map_err(|_| "dial")??;
        client.set_busy_poll(busy)?;
        server.set_busy_poll(busy)?;
        let wait = |s: &mut Socket| {
            let mut got = false;
            while !got {
                s.poll(WAIT, |e| got |= matches!(e, Event::Message { .. }))
                    .expect("poll");
            }
        };
        let before = client.endpoint().stats(id).ok_or("stats")?.packets_sent;
        let mut echoes = 0;
        time(
            &format!("protocol echo over UDP, 256 B, busy {busy}"),
            || {
                client.send(id, 1, &[7; 256]).expect("send");
                wait(&mut server);
                server.send(peer, 1, &[7; 256]).expect("send");
                wait(&mut client);
                echoes += 1;
            },
        );
        let sent = client.endpoint().stats(id).ok_or("stats")?.packets_sent - before;
        println!(
            "  client packets per echo: {:.3}",
            sent as f64 / f64::from(echoes)
        );
    }
    Ok(())
}
