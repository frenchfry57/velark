//! Authenticated sessions over real UDP sockets on loopback.
use std::{
    net::SocketAddr,
    thread,
    time::{Duration, Instant},
};
use velark_native::{
    ChannelConfig, CloseReason, Config, ConnId, Event, Identity,
    net::{AsyncSocket, Socket},
};

const WAIT: Duration = Duration::from_millis(100);

fn any() -> SocketAddr {
    ([127, 0, 0, 1], 0).into()
}
fn channels() -> Vec<ChannelConfig> {
    vec![
        ChannelConfig::latest(1),
        ChannelConfig::reliable(2).queue_bytes(1 << 20),
        ChannelConfig::unordered(3),
    ]
}
fn configs() -> (Config, Config) {
    let (c, s) = (Identity::generate().unwrap(), Identity::generate().unwrap());
    let server = Config::new(s, channels()).allow(c.public());
    (Config::new(c, channels()), server)
}

/// Echo every message until the peer closes.
fn echo(mut server: Socket) {
    let mut open = true;
    while open {
        let mut replies: Vec<(ConnId, u8, Vec<u8>)> = vec![];
        server
            .poll(WAIT, |e| match e {
                Event::Message {
                    conn,
                    channel,
                    payload,
                } => replies.push((conn, channel, payload.to_vec())),
                Event::Closed { reason, .. } => {
                    assert_eq!(reason, CloseReason::Peer(3));
                    open = false;
                }
                Event::Connected { .. } => {}
            })
            .unwrap();
        for (conn, channel, data) in replies {
            server.send(conn, channel, &data).unwrap();
        }
    }
}

#[test]
fn blocking_sockets_echo_every_mode() {
    let (c, s) = configs();
    let key = s.identity.public();
    let server = Socket::listen(any(), s).unwrap();
    let to = server.local_addr().unwrap();
    let thread = thread::spawn(|| echo(server));
    let (mut client, id) = Socket::connect(any(), to, key, c).unwrap();
    for (channel, len) in [(1, 0), (1, 256), (2, 60_000), (3, 5000), (1, 40_000)] {
        let data: Vec<u8> = (0..len).map(|i| i as u8).collect();
        client.send(id, channel, &data).unwrap();
        let mut back = None;
        while back.is_none() {
            client
                .poll(WAIT, |e| match e {
                    Event::Message {
                        channel, payload, ..
                    } => back = Some((channel, payload.to_vec())),
                    e => panic!("{e:?}"),
                })
                .unwrap();
        }
        assert_eq!(back, Some((channel, data)));
    }
    client.close(id, 3).unwrap();
    thread.join().unwrap();
}

/// An application that queues, sleeps and queues again, like a game with its ticks.
#[tokio::test]
async fn queued_messages_do_not_make_the_path_look_slow() {
    let any = "127.0.0.1:0".parse().unwrap();
    let (c, s) = (Identity::generate().unwrap(), Identity::generate().unwrap());
    let channels = || vec![ChannelConfig::reliable(1)];
    let config = Config::new(s.clone(), channels()).allow(c.public());
    let mut server = AsyncSocket::listen(any, config).await.unwrap();
    let at = server.local_addr().unwrap();
    tokio::spawn(async move { while server.recv(|_| {}).await.is_ok() {} });
    let config = Config::new(c, channels());
    let connecting = AsyncSocket::connect(any, at, s.public(), config);
    let (mut client, id) = connecting.await.unwrap();
    for _ in 0..10 {
        client.flush().await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        client.queue(id, 1, b"tick").unwrap();
        while client.endpoint().stats(id).unwrap().queued_bytes > 0 {
            client.recv(|_| {}).await.unwrap();
        }
    }
    let rtt = client.endpoint().stats(id).unwrap().smoothed_rtt.unwrap();
    assert!(rtt < Duration::from_millis(40), "{rtt:?}");
}

#[tokio::test]
async fn tokio_sockets_move_bulk_and_interactive_data() {
    let (c, s) = configs();
    let key = s.identity.public();
    let mut server = AsyncSocket::listen(any(), s).await.unwrap();
    let to = server.local_addr().unwrap();
    let total = 2_000_000;
    let receiver = tokio::spawn(async move {
        let (mut bulk, mut states, mut open) = (0, 0, true);
        while open {
            server
                .recv(|e| match e {
                    Event::Message {
                        channel: 2,
                        payload,
                        ..
                    } => {
                        assert!(payload.iter().all(|b| *b == (bulk / payload.len()) as u8));
                        bulk += payload.len();
                    }
                    Event::Message { .. } => states += 1,
                    Event::Closed { .. } => open = false,
                    Event::Connected { .. } => {}
                })
                .await
                .unwrap();
        }
        (bulk, states)
    });
    let (mut client, id) = AsyncSocket::connect(any(), to, key, c).await.unwrap();
    let mut sent = 0;
    while sent < total {
        let block = [(sent / 20_000) as u8; 20_000];
        match client.send(id, 2, &block).await {
            Ok(()) => sent += block.len(),
            Err(e) => assert_eq!(e.kind(), std::io::ErrorKind::WouldBlock),
        }
        client.send(id, 1, b"state").await.unwrap();
        // Work and polling share one task, as a real application would.
        let _ = tokio::time::timeout(Duration::from_micros(50), client.recv(|_| {})).await;
    }
    while client.endpoint().stats(id).unwrap().bytes_in_flight > 0 {
        client.recv(|_| {}).await.unwrap();
    }
    client.close(id, 0).await.unwrap();
    let (bulk, states) = receiver.await.unwrap();
    assert_eq!(bulk, total);
    assert!(states > 0);
}
#[tokio::test]
async fn an_unlisted_client_cannot_connect() {
    let (_, s) = configs();
    let key = s.identity.public();
    let mut server = AsyncSocket::listen(any(), s).await.unwrap();
    let to = server.local_addr().unwrap();
    let stranger = Config::new(Identity::generate().unwrap(), channels());
    let attempt = AsyncSocket::connect(any(), to, key, stranger);
    let serve = async {
        loop {
            server
                .recv(|e| panic!("unexpected {e:?}"))
                .await
                .expect("socket works");
        }
    };
    tokio::select! {
        r = attempt => {
            let e = r.err().expect("refused");
            assert_eq!(e.kind(), std::io::ErrorKind::ConnectionRefused);
        }
        () = serve => unreachable!(),
    }
}
/// The Tokio driver takes several datagrams per system call, some of them joined by
/// the kernel. Garbage among them must not disturb a session.
#[tokio::test]
async fn garbage_between_batched_datagrams_is_ignored() {
    let (c, s) = configs();
    let key = s.identity.public();
    let mut server = AsyncSocket::listen(any(), s).await.unwrap();
    let to = server.local_addr().unwrap();
    let flood = std::net::UdpSocket::bind(any()).unwrap();
    let noise = move || {
        for len in [0, 1, 8, 1200, 1200, 1201, 9000, 60_000] {
            for first in [0x01, 0x40, 0xff] {
                // The kernel may refuse the largest ones.
                let _ = flood.send_to(&vec![first; len], to);
            }
        }
    };
    let receiver = tokio::spawn(async move {
        let (mut got, mut open) = (0, true);
        while open {
            server
                .recv(|e| match e {
                    Event::Message { payload, .. } => {
                        assert!(payload.iter().all(|b| *b == payload[0]));
                        got += payload.len();
                    }
                    Event::Closed { .. } => open = false,
                    Event::Connected { .. } => {}
                })
                .await
                .unwrap();
        }
        got
    });
    let (mut client, id) = AsyncSocket::connect(any(), to, key, c).await.unwrap();
    for i in 0..50 {
        noise();
        client.send(id, 2, &[i; 10_000]).await.unwrap();
        let _ = tokio::time::timeout(Duration::from_millis(1), client.recv(|_| {})).await;
    }
    while client.endpoint().stats(id).unwrap().bytes_in_flight > 0 {
        client.recv(|_| {}).await.unwrap();
    }
    client.close(id, 0).await.unwrap();
    assert_eq!(receiver.await.unwrap(), 500_000);
}

/// The system answers from a specific address where the wildcard was dialed. Windows
/// refuses to dial it.
#[cfg(not(windows))]
#[tokio::test]
async fn a_server_dialed_by_wildcard_address_is_recognized() {
    let (c, s) = configs();
    let key = s.identity.public();
    let mut server = AsyncSocket::listen(any(), s).await.unwrap();
    let port = server.local_addr().unwrap().port();
    let wildcard = SocketAddr::from(([0, 0, 0, 0], port));
    let serve = async { while server.recv(|_| {}).await.is_ok() {} };
    let dial = AsyncSocket::connect(any(), wildcard, key, c);
    tokio::select! {
        client = tokio::time::timeout(Duration::from_secs(2), dial) => {
            client.expect("connects in time").unwrap();
        }
        () = serve => panic!("server stopped"),
    }
}

/// Both drivers dial with a message, and again with the token from the first session.
#[tokio::test]
async fn drivers_send_with_the_handshake() {
    let (c, s) = configs();
    let early = |mut config: Config| {
        config.channels = vec![ChannelConfig::reliable(2).early(true)];
        config
    };
    let (c, s) = (early(c), early(s));
    let key = s.identity.public();
    let server = Socket::listen(any(), s).unwrap();
    let to = server.local_addr().unwrap();
    let thread = thread::spawn(|| echo(server));
    let hello = Some((2, &b"hello"[..]));

    let (mut client, id) = Socket::connect_early(any(), to, key, c.clone(), None, hello).unwrap();
    let mut back = vec![];
    while back.is_empty() {
        client
            .poll(WAIT, |e| {
                if let Event::Message { payload, .. } = e {
                    back = payload.to_vec();
                }
            })
            .unwrap();
    }
    assert_eq!(back, b"hello");
    let token = client.endpoint().resume_token(id);
    assert!(token.is_some());

    let (mut client, id) = AsyncSocket::connect_early(any(), to, key, c, token, hello)
        .await
        .unwrap();
    back.clear();
    while back.is_empty() {
        let copy = |e: Event<'_>| {
            if let Event::Message { payload, .. } = e {
                back = payload.to_vec();
            }
        };
        client.recv(copy).await.unwrap();
    }
    assert_eq!(back, b"hello");
    client.close(id, 3).await.unwrap();
    thread.join().unwrap();
}

/// Bulk data finds the largest datagram, also again on a new socket.
/// The end of each message goes out in a datagram that is mostly empty, so the average is less
/// than the largest, but more than the next smaller size could give.
#[tokio::test]
async fn bulk_grows_its_datagrams() {
    for (largest, average) in [(1200, 1000), (1452, 1200), (8952, 4000)] {
        let (mut c, s) = configs();
        c.max_datagram = largest;
        let key = s.identity.public();
        let mut server = AsyncSocket::listen(any(), s).await.unwrap();
        let to = server.local_addr().unwrap();
        let receiver = tokio::spawn(async move {
            let (mut got, mut open) = (0, true);
            while open {
                let count = |e: Event<'_>| match e {
                    Event::Message { payload, .. } => {
                        assert_eq!(payload[0], got as u8);
                        got += 1;
                    }
                    Event::Closed { .. } => open = false,
                    Event::Connected { .. } => {}
                };
                server.recv(count).await.unwrap();
            }
            got
        });
        let (mut client, id) = AsyncSocket::connect(any(), to, key, c).await.unwrap();
        // A busy machine loses some, which says nothing about their size.
        let arrived = |client: &mut AsyncSocket| {
            let stats = client.endpoint().stats(id).unwrap();
            stats.packets_sent - stats.packets_lost
        };
        let mut sent = 0;
        for _ in 0..2 {
            // How long the search takes depends on what else the machine does. What counts is
            // that it ends with the largest, and that this one is used.
            let started = std::time::Instant::now();
            let (mut before, mut counted) = (None, 0);
            while counted < 200 {
                if client.send(id, 2, &[sent as u8; 20_000]).await.is_ok() {
                    sent += 1;
                    counted += usize::from(before.is_some());
                }
                let _ = tokio::time::timeout(Duration::from_micros(50), client.recv(|_| {})).await;
                let size = client.endpoint().stats(id).unwrap().datagram_size;
                if before.is_none() && size == largest {
                    while client.endpoint().stats(id).unwrap().bytes_in_flight > 0 {
                        client.recv(|_| {}).await.unwrap();
                    }
                    before = Some(arrived(&mut client));
                }
                assert!(started.elapsed().as_secs() < 20, "still {size}");
            }
            let before = before.unwrap();
            while client.endpoint().stats(id).unwrap().bytes_in_flight > 0 {
                client.recv(|_| {}).await.unwrap();
            }
            let packets = arrived(&mut client) - before;
            let each = 200 * 20_000 / packets;
            assert!(
                each > average && each <= largest as u64,
                "{each} of {largest}"
            );
            // Loopback loses next to nothing. More means that late timers made delivered
            // packets look lost, which used to take a quarter of the large ones on Windows.
            let stats = client.endpoint().stats(id).unwrap();
            assert!(
                stats.packets_lost * 10 < stats.packets_sent,
                "{} of {} packets of up to {largest} bytes lost",
                stats.packets_lost,
                stats.packets_sent
            );
            client.rebind(any()).await.unwrap();
        }
        client.close(id, 0).await.unwrap();
        assert_eq!(receiver.await.unwrap(), sent);
    }
}

#[tokio::test]
async fn the_end_of_a_session_does_not_wait_for_the_network() {
    let (c, s) = configs();
    let key = s.identity.public();
    let mut server = AsyncSocket::listen(any(), s).await.unwrap();
    let to = server.local_addr().unwrap();
    let serve = tokio::spawn(async move {
        loop {
            server.recv(|_| {}).await.unwrap();
        }
    });
    let (mut client, id) = AsyncSocket::connect(any(), to, key, c).await.unwrap();
    client.close(id, 3).await.unwrap();
    // Let the timers of the session expire. Without it none is left to end the wait.
    tokio::time::sleep(Duration::from_secs(6)).await;
    let mut ended = None;
    let wait = client.recv(|e| match e {
        Event::Closed { reason, .. } => ended = Some(reason),
        e => panic!("{e:?}"),
    });
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("told, but still waiting")
        .unwrap();
    assert_eq!(ended, Some(CloseReason::Local));
    serve.abort();
}

#[tokio::test]
async fn queued_messages_share_a_datagram_and_waiting_ones_are_taken_without_sending() {
    let (c, s) = configs();
    let key = s.identity.public();
    let mut server = AsyncSocket::listen(any(), s).await.unwrap();
    let to = server.local_addr().unwrap();
    let serve = tokio::spawn(async move {
        let mut peer = None;
        while peer.is_none() {
            let connected = |e: Event<'_>| {
                if let Event::Connected { conn, .. } = e {
                    peer = Some(conn);
                }
            };
            server.recv(connected).await.unwrap();
        }
        (server, peer.unwrap())
    });
    let (mut client, id) = AsyncSocket::connect(any(), to, key, c).await.unwrap();
    client.send(id, 3, b"hello").await.unwrap();
    let (mut server, peer) = serve.await.unwrap();
    // Take what the handshake and the greeting left behind.
    while tokio::time::timeout(WAIT, server.recv(|_| {}))
        .await
        .is_ok()
    {}
    while tokio::time::timeout(WAIT, client.recv(|_| {}))
        .await
        .is_ok()
    {}

    let before = server.endpoint().stats(peer).unwrap().packets_sent;
    for i in 0..5u8 {
        server.queue(peer, 3, &[i; 50]).unwrap();
    }
    assert_eq!(server.endpoint().stats(peer).unwrap().packets_sent, before);
    server.flush().await.unwrap();
    assert_eq!(
        server.endpoint().stats(peer).unwrap().packets_sent,
        before + 1
    );

    // They arrive as separate messages, in one take and without the client sending.
    let sent = client.endpoint().stats(id).unwrap().packets_sent;
    let mut got = vec![];
    for _ in 0..100 {
        let more = client
            .try_recv(|e| {
                if let Event::Message { payload, .. } = e {
                    got.push(payload[0]);
                }
            })
            .unwrap();
        if !more {
            if got.len() == 5 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    assert_eq!(got, [0, 1, 2, 3, 4]);
    assert_eq!(client.endpoint().stats(id).unwrap().packets_sent, sent);
}

/// A connected pair. The server has taken the first message and nothing is left over.
async fn pair() -> (AsyncSocket, ConnId, AsyncSocket) {
    let (c, s) = configs();
    let key = s.identity.public();
    let mut server = AsyncSocket::listen(any(), s).await.unwrap();
    let to = server.local_addr().unwrap();
    let serve = tokio::spawn(async move {
        let mut greeted = false;
        while !greeted {
            let got = |e: Event<'_>| greeted |= matches!(e, Event::Message { .. });
            server.recv(got).await.unwrap();
        }
        server
    });
    let (mut client, id) = AsyncSocket::connect(any(), to, key, c).await.unwrap();
    client.send(id, 3, b"hello").await.unwrap();
    (client, id, serve.await.unwrap())
}

#[tokio::test]
async fn what_was_queued_leaves_before_a_close() {
    let (mut client, id, mut server) = pair().await;
    client.queue(id, 2, b"last words").unwrap();
    client.close(id, 3).await.unwrap();
    let (mut said, mut ended) = (vec![], false);
    while !ended {
        let hear = server.recv(|e| match e {
            Event::Message { payload, .. } => said.push(payload.to_vec()),
            Event::Closed { .. } => ended = true,
            Event::Connected { .. } => {}
        });
        tokio::time::timeout(Duration::from_secs(5), hear)
            .await
            .expect("not told")
            .unwrap();
    }
    assert_eq!(said, [b"last words"]);
}

#[tokio::test]
async fn queued_and_direct_messages_keep_their_order_whatever_is_flushed_when() {
    let (mut client, id, mut server) = pair().await;
    let (mut seed, mut sent, mut next) = (7u64, 0u32, 0u32);
    let done = async {
        while next < 400 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            // Some larger than a datagram.
            let size = [4, 100, 1100, 5000][(seed >> 8) as usize % 4];
            let mut data = vec![0; size];
            data[..4].copy_from_slice(&sent.to_be_bytes());
            let taken = match seed % 8 {
                0..=2 if sent < 400 => Some(client.queue(id, 2, &data)),
                3 if sent < 400 => Some(client.send(id, 2, &data).await),
                4 => {
                    client.flush().await.unwrap();
                    None
                }
                // Nothing flushes what the last round queued but this.
                _ => {
                    client.flush().await.unwrap();
                    let hear = |e: Event<'_>| {
                        if let Event::Message {
                            channel: 2,
                            payload,
                            ..
                        } = e
                        {
                            assert_eq!(payload[..4], next.to_be_bytes());
                            next += 1;
                        }
                    };
                    if seed & 64 == 0 {
                        let _ = server.try_recv(hear).unwrap();
                        server.flush().await.unwrap();
                    } else {
                        let _ =
                            tokio::time::timeout(Duration::from_millis(2), server.recv(hear)).await;
                    }
                    let _ =
                        tokio::time::timeout(Duration::from_millis(1), client.recv(|_| {})).await;
                    None
                }
            };
            // A full queue refuses, and then it does not count.
            if taken.is_some_and(|result| result.is_ok()) {
                sent += 1;
            }
        }
    };
    let done = tokio::time::timeout(Duration::from_secs(60), done).await;
    assert!(done.is_ok(), "{next} of {sent} arrived");
}

/// One call to the system may carry messages for several peers, cut and uncut ones mixed.
#[tokio::test]
async fn what_leaves_together_reaches_the_right_peers() {
    const PEERS: usize = 20;
    let (c, mut s) = configs();
    s.max_sessions_per_peer = PEERS;
    let key = s.identity.public();
    let mut server = AsyncSocket::listen(any(), s).await.unwrap();
    let to = server.local_addr().unwrap();
    let (mut clients, mut ids) = (vec![], vec![]);
    for i in 0..PEERS {
        let dial = AsyncSocket::connect(any(), to, key, c.clone());
        let serve = async {
            while ids.len() == i {
                let up = |e: Event<'_>| {
                    if let Event::Connected { conn, .. } = e {
                        ids.push(conn);
                    }
                };
                server.recv(up).await?;
            }
            Ok(())
        };
        clients.push(tokio::try_join!(dial, serve).unwrap().0.0);
    }
    let len = |round: usize, i: usize| match (round + i) % 5 {
        0 => 9000 + i,
        k => k * 100 + i,
    };
    for round in 0..30 {
        for (i, id) in ids.iter().enumerate() {
            let data = vec![i as u8; len(round, i)];
            server.queue(*id, 2, &data).unwrap();
        }
        server.flush().await.unwrap();
        let mut left = PEERS;
        let receive = async {
            for (i, client) in clients.iter_mut().enumerate() {
                let mut got = false;
                while !got {
                    let take = |e: Event<'_>| match e {
                        Event::Message { payload, .. } => {
                            assert_eq!(payload, vec![i as u8; len(round, i)]);
                            got = true;
                        }
                        e => panic!("{e:?}"),
                    };
                    client.recv(take).await.unwrap();
                }
                left -= 1;
            }
        };
        // The server goes on, for the rest of a long message may wait for acknowledgements.
        let serve = async {
            loop {
                server.recv(|_| {}).await.unwrap();
            }
        };
        tokio::select! {
            () = receive => {}
            () = serve => {}
            () = tokio::time::sleep(Duration::from_secs(20)) => panic!("too slow"),
        }
        assert_eq!(left, 0);
    }
}

/// Both ends in one thread that never waits, as in a game that hosts and plays.
#[test]
fn a_loop_of_its_own_drives_both_ends() {
    const EACH: u32 = 500;
    let (c, s) = configs();
    let key = s.identity.public();
    let mut server = Socket::listen(any(), s).unwrap();
    let to = server.local_addr().unwrap();
    let (mut client, id) = Socket::dial(any(), to, key, c).unwrap();
    let (mut up, mut echoed) = (false, 0);
    let start = Instant::now();
    while echoed < EACH {
        assert!(start.elapsed() < Duration::from_secs(20), "{up} {echoed}");
        let mut heard = vec![];
        while server
            .poll_ready(|e| {
                if let Event::Message { conn, payload, .. } = e {
                    heard.push((conn, payload.to_vec()));
                }
            })
            .unwrap()
        {}
        for (conn, data) in heard {
            server.send(conn, 2, &data).unwrap();
        }
        let before = up;
        while client
            .poll_ready(|e| match e {
                Event::Connected { conn, .. } => {
                    assert_eq!(conn, id);
                    up = true;
                }
                Event::Message { payload, .. } => {
                    assert_eq!(payload, echoed.to_be_bytes());
                    echoed += 1;
                }
                Event::Closed { reason, .. } => panic!("{reason:?}"),
            })
            .unwrap()
        {}
        if up && !before {
            for n in 0..EACH {
                client.send(id, 2, &n.to_be_bytes()).unwrap();
            }
        }
        thread::sleep(Duration::from_millis(1));
    }
    // It can go back to waiting.
    let start = Instant::now();
    loop {
        // What was still on its way ends a wait early.
        let asked = Instant::now();
        client.poll(Duration::from_millis(20), |_| {}).unwrap();
        if asked.elapsed() > Duration::from_millis(2) {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(5), "never waited");
    }
}

#[test]
fn asking_an_idle_socket_does_not_wait() {
    let (_, s) = configs();
    let mut server = Socket::listen(any(), s).unwrap();
    let start = Instant::now();
    for _ in 0..1000 {
        assert!(!server.poll_ready(|_| {}).unwrap());
    }
    // A single wait takes a millisecond at least.
    assert!(start.elapsed() < Duration::from_millis(500));
}

#[test]
fn a_dial_to_nobody_ends_with_an_event() {
    let (c, s) = configs();
    // Bound, but silent.
    let nobody = std::net::UdpSocket::bind(any()).unwrap();
    let to = nobody.local_addr().unwrap();
    let (mut client, id) = Socket::dial(any(), to, s.identity.public(), c).unwrap();
    let start = Instant::now();
    let mut ended = None;
    while ended.is_none() {
        assert!(start.elapsed() < Duration::from_secs(30));
        client
            .poll(WAIT, |e| match e {
                Event::Closed { conn, reason } => ended = Some((conn, reason)),
                other => panic!("{other:?}"),
            })
            .unwrap();
    }
    assert_eq!(ended, Some((id, CloseReason::HandshakeTimeout)));
}

#[test]
fn a_session_survives_the_way_through_a_number() {
    let (c, s) = configs();
    let key = s.identity.public();
    let mut server = Socket::listen(any(), s).unwrap();
    let to = server.local_addr().unwrap();
    let (mut client, id) = Socket::dial(any(), to, key, c).unwrap();
    let number = u32::from(id);
    assert_eq!(ConnId::from(number), id);
    // Numbers of no session.
    for wrong in [0, 1, number ^ 1, number.wrapping_add(1 << 16), u32::MAX] {
        if wrong != number {
            let wrong = ConnId::from(wrong);
            assert!(client.send(wrong, 2, b"x").is_err());
            assert!(client.endpoint().stats(wrong).is_none());
            client.close(wrong, 1).unwrap();
        }
    }
    server.poll(WAIT, |_| {}).unwrap();
    client.close(id, 0).unwrap();
}

#[tokio::test]
async fn a_shared_socket_is_waited_for_without_holding_it() {
    let (c, s) = configs();
    let key = s.identity.public();
    let mut server = AsyncSocket::listen(any(), s).await.unwrap();
    let to = server.local_addr().unwrap();
    let echo = tokio::spawn(async move {
        loop {
            let mut heard = vec![];
            server
                .recv(|e| {
                    if let Event::Message {
                        conn,
                        channel,
                        payload,
                    } = e
                    {
                        heard.push((conn, channel, payload.to_vec()));
                    }
                })
                .await
                .unwrap();
            for (conn, channel, data) in heard {
                server.send(conn, channel, &data).await.unwrap();
            }
        }
    });
    let socket = std::net::UdpSocket::bind(any()).unwrap();
    let mut client = AsyncSocket::from_std(socket, c).unwrap();
    // The dial itself is something to send, so there must be nothing to wait for.
    let id = client.endpoint().connect(Instant::now(), to, key).unwrap();
    assert!(client.wait().until().is_none());
    let (mut sent, mut back) = (0..200u32, vec![]);
    let mut open = false;
    let talk = async {
        while back.len() < 200 {
            let wait = client.wait();
            // It borrows nothing, so others may use the socket meanwhile.
            client.endpoint();
            let until = wait.until().unwrap_or_else(Instant::now);
            tokio::select! {
                ready = wait.readable() => ready.unwrap(),
                () = tokio::time::sleep_until(until.into()) => {}
            }
            let sink = |e: Event<'_>| match e {
                Event::Connected { .. } => open = true,
                Event::Message { payload, .. } => back.push(payload.to_vec()),
                Event::Closed { reason, .. } => panic!("{reason:?}"),
            };
            client.recv_now(sink).await.unwrap();
            if open && let Some(n) = sent.next() {
                let mut data = n.to_be_bytes().to_vec();
                data.resize(4 + n as usize * 20, 1);
                if !client.try_send(id, 2, &data).unwrap() {
                    client.flush().await.unwrap();
                }
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(20), talk)
        .await
        .unwrap();
    let numbers = back
        .iter()
        .map(|d| u32::from_be_bytes([d[0], d[1], d[2], d[3]]));
    assert!(numbers.eq(0..200), "lost or out of order");
    echo.abort();
}
