//! Authenticated sessions over real UDP sockets on loopback.
use std::{net::SocketAddr, thread, time::Duration};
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
#[tokio::test]
async fn bulk_grows_its_datagrams() {
    for (largest, average) in [(1200, 1000), (1452, 1300), (8952, 4000)] {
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
        for round in 1..=2 {
            let before = arrived(&mut client);
            while sent < round * 200 {
                if client.send(id, 2, &[sent as u8; 20_000]).await.is_ok() {
                    sent += 1;
                }
                let _ = tokio::time::timeout(Duration::from_micros(50), client.recv(|_| {})).await;
            }
            while client.endpoint().stats(id).unwrap().bytes_in_flight > 0 {
                client.recv(|_| {}).await.unwrap();
            }
            let packets = arrived(&mut client) - before;
            let each = 200 * 20_000 / packets;
            assert!(
                each > average && each <= largest as u64,
                "{each} of {largest}"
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
