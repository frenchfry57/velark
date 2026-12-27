//! A server that decides: it hears what every client presses, and tells each what follows from
//! it, over real sockets.
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};
use tokio::time::{MissedTickBehavior, interval, timeout};
use velark_kit::{Event, Hear, Identity, Limits, MemberId, Node, StreamKind};

const CLIENTS: u32 = 60;
const PRESSES: u32 = 100;
const TICK: Duration = Duration::from_millis(20);
const LONG: Duration = Duration::from_secs(60);

/// Every tick, each client is sent the sum of what it has pressed, which only it may know.
async fn serve(mut node: Node) {
    let mut players = HashMap::new();
    let mut tick = interval(TICK);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let start = Instant::now();
    loop {
        tokio::select! {
            event = node.next() => match event.unwrap() {
                Event::JoinRequest(ask) => {
                    let room = ask.accept().await.unwrap();
                    room.hear(StreamKind::Data, Hear::Alone).await.unwrap();
                }
                Event::MemberJoined { room, member, .. } => {
                    let own = room.open_stream_to(member, StreamKind::Data).await.unwrap();
                    players.insert(member, (own, 0u32, 0u32));
                }
                Event::Stream { from, frame, .. } => {
                    let (_, sum, count) = players.get_mut(&from).unwrap();
                    *sum += u32::from_be_bytes(frame.data[..].try_into().unwrap());
                    *count += 1;
                }
                Event::MemberLeft { member, .. } => drop(players.remove(&member)),
                _ => {}
            },
            _ = tick.tick() => {
                for (member, (own, sum, count)) in &players {
                    let world = [member.get(), *sum, *count].map(u32::to_be_bytes).concat();
                    // It fails for one that has just left.
                    let _ = own.push_wait(start.elapsed(), &world).await;
                }
            }
        }
    }
}

/// Presses its own number over and over. Returns how many presses the server says it heard.
async fn play(mut node: Node, number: u32) -> u32 {
    let room = node.join("arena", b"").await.unwrap();
    let input = room.open_stream(StreamKind::Data).await.unwrap();
    let mut tick = interval(TICK);
    let (mut pressed, mut heard) = (0, 0);
    let end = Instant::now() + LONG;
    while heard < PRESSES && Instant::now() < end {
        tokio::select! {
            event = node.next() => match event.unwrap() {
                Event::Stream { from, frame, .. } => {
                    assert_eq!(from, MemberId::SERVER, "heard somebody else");
                    let said: Vec<_> = (frame.data.chunks(4))
                        .map(|n| u32::from_be_bytes(n.try_into().unwrap()))
                        .collect();
                    assert_eq!(said[0], room.me().await.unwrap().get());
                    assert_eq!(said[1], said[2] * number);
                    heard = heard.max(said[2]);
                }
                Event::StreamOpened { from, .. } => assert_eq!(from, MemberId::SERVER),
                Event::Disconnected { reason, .. } => panic!("{reason:?}"),
                _ => {}
            },
            _ = tick.tick(), if pressed < PRESSES => {
                input.push(Duration::ZERO, &number.to_be_bytes()).unwrap();
                pressed += 1;
            }
        }
    }
    heard
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_hears_everybody_and_tells_each_something_else() {
    let me = Identity::generate().unwrap();
    let key = me.public();
    let ids: Vec<_> = (0..CLIENTS)
        .map(|_| Identity::generate().unwrap())
        .collect();
    let keys: Vec<_> = ids.iter().map(Identity::public).collect();
    let limits = Limits::default();
    let at = "127.0.0.1:0".parse().unwrap();
    let node = Node::listen(at, me, keys, limits).await.unwrap();
    let addr = node.local_addr();
    let server = tokio::spawn(serve(node));
    let mut clients = vec![];
    for (i, id) in ids.into_iter().enumerate() {
        let node = Node::connect(addr, key, id, limits).await.unwrap();
        clients.push(tokio::spawn(play(node, i as u32 + 1)));
    }
    for client in clients {
        let heard = timeout(LONG * 2, client).await.unwrap().unwrap();
        // The kernel may drop some on a busy machine, and nearly all of them come again.
        assert!(heard >= PRESSES * 9 / 10, "{heard}");
    }
    server.abort();
}
