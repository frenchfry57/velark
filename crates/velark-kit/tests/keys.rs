//! Taking a key away and replacing one while a server runs, over real sockets.
use std::{
    collections::HashMap,
    future::Future,
    time::{Duration, Instant},
};
use tokio::{
    sync::mpsc,
    task::JoinHandle,
    time::{interval, sleep, timeout},
};
use velark_kit::{Error, Event, Identity, Limits, Node, PublicKey, Reason};

#[track_caller]
fn soon<T>(f: impl Future<Output = T>) -> impl Future<Output = T> {
    let at = std::panic::Location::caller();
    async move {
        let result = timeout(Duration::from_secs(20), f).await;
        result.unwrap_or_else(|_| panic!("stuck at {at}"))
    }
}
fn identity() -> (Identity, PublicKey) {
    let me = Identity::generate().unwrap();
    let key = me.public();
    (me, key)
}

/// What a server or a member noticed, in order.
#[derive(Debug, PartialEq)]
enum Seen {
    Came(PublicKey),
    Gone(PublicKey, Reason),
    Said(u8, u32),
    Over(Reason),
}
type Log = mpsc::UnboundedReceiver<Seen>;

/// Lets everybody into the room who connects, and passes on what they say.
struct Server {
    key: PublicKey,
    at: std::net::SocketAddr,
    orders: mpsc::UnboundedSender<(PublicKey, Option<u8>)>,
    log: Log,
}
fn serve(mut node: Node, key: PublicKey) -> Server {
    let (orders, mut ordered) = mpsc::unbounded_channel::<(PublicKey, Option<u8>)>();
    let (tell, log) = mpsc::unbounded_channel();
    let at = node.local_addr();
    tokio::spawn(async move {
        let mut keys = HashMap::new();
        loop {
            let event = tokio::select! {
                event = node.next() => event.unwrap(),
                order = ordered.recv() => match order {
                    Some((key, Some(code))) => { node.revoke(key, code).await.unwrap(); continue }
                    Some((key, None)) => { node.allow(key).await.unwrap(); continue }
                    None => return,
                },
            };
            let seen = match event {
                Event::Connected { peer, key } => {
                    keys.insert(peer, key);
                    Seen::Came(key)
                }
                Event::Disconnected { peer, reason, .. } => Seen::Gone(keys[&peer], reason),
                Event::Message { room, from, body } => {
                    // Who said it may be gone by now.
                    let _ = room.send_to_others(from, &body).await;
                    said(&body)
                }
                Event::JoinRequest(ask) => {
                    // It may be gone by now.
                    let _ = ask.accept().await;
                    continue;
                }
                _ => continue,
            };
            let _ = tell.send(seen);
        }
    });
    Server {
        key,
        at,
        orders,
        log,
    }
}
fn said(body: &[u8]) -> Seen {
    Seen::Said(body[0], u32::from_be_bytes(body[1..5].try_into().unwrap()))
}

/// Joins the room and says something every 2 ms under this name, until its session is over.
async fn member(server: &Server, me: Identity, name: u8) -> (Log, JoinHandle<()>) {
    let node = Node::connect(server.at, server.key, me, Limits::default());
    let mut node = soon(node).await.unwrap();
    let (tell, log) = mpsc::unbounded_channel();
    let talk = tokio::spawn(async move {
        let room = node.join("room", b"").await.unwrap();
        let mut pace = interval(Duration::from_millis(2));
        let mut n = 0u32;
        loop {
            tokio::select! {
                _ = pace.tick() => {
                    let mut body = vec![name];
                    body.extend(n.to_be_bytes());
                    n += u32::from(room.send(&body).await.is_ok());
                }
                event = node.next() => match event {
                    Ok(Event::Message { body, .. }) => { let _ = tell.send(said(&body)); }
                    Ok(_) => {}
                    Err(Error::Ended(reason)) => { let _ = tell.send(Seen::Over(reason)); return }
                    Err(e) => panic!("{e}"),
                },
            }
        }
    });
    (log, talk)
}
/// Waits for the first of these that is wanted, and returns what came before it.
async fn until(log: &mut Log, mut wanted: impl FnMut(&Seen) -> bool) -> Vec<Seen> {
    let mut before = Vec::new();
    loop {
        let seen = soon(log.recv()).await.expect("still running");
        if wanted(&seen) {
            return before;
        }
        before.push(seen);
    }
}
fn drain(log: &mut Log) -> Vec<Seen> {
    std::iter::from_fn(|| log.try_recv().ok()).collect()
}
/// The numbers that `name` said, which must have no gap.
fn heard(seen: &[Seen], name: u8) -> usize {
    let of = |s: &Seen| match s {
        Seen::Said(who, n) if *who == name => Some(*n),
        _ => None,
    };
    let numbers: Vec<u32> = seen.iter().filter_map(of).collect();
    assert!(numbers.is_sorted_by(|a, b| a + 1 == *b), "{numbers:?}");
    numbers.len()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_revoked_key_is_out_at_once_and_nobody_else_notices() {
    let ((host, host_key), (ann, ann_key), (ben, ben_key)) = (identity(), identity(), identity());
    // The same key on two devices.
    let (eve, eve_key) = identity();
    let private = *eve.private();
    let again = || Identity::from_private(private);
    let local = "127.0.0.1:0".parse().unwrap();
    let node = Node::listen(local, host, [ann_key, ben_key, eve_key], Limits::default());
    let mut server = serve(soon(node).await.unwrap(), host_key);
    let (mut to_ann, _a) = member(&server, ann, b'a').await;
    let (_to_ben, _b) = member(&server, ben, b'b').await;
    let (mut to_eve, _e) = member(&server, eve, b'e').await;
    let (mut to_eve_too, _f) = member(&server, again(), b'f').await;
    for who in *b"bef" {
        until(&mut to_ann, |s| matches!(s, Seen::Said(w, _) if *w == who)).await;
    }
    drain(&mut server.log);

    let from = Instant::now();
    server.orders.send((eve_key, Some(7))).unwrap();
    let over = |s: &Seen| matches!(s, Seen::Over(_));
    for log in [&mut to_eve, &mut to_eve_too] {
        let mut last = None;
        while last.as_ref().is_none_or(|s| !over(s)) {
            last = Some(soon(log.recv()).await.unwrap());
        }
        // Told on purpose, so it does not dial again.
        assert_eq!(last, Some(Seen::Over(Reason::Remote(7))));
    }
    let took = from.elapsed();
    assert!(took < Duration::from_secs(2), "{took:?}");
    for _ in 0..2 {
        until(&mut server.log, |s| {
            *s == Seen::Gone(eve_key, Reason::Local)
        })
        .await;
    }

    // Nothing of hers is heard any more, and the others go on without a gap.
    let back = Node::connect(server.at, server.key, again(), Limits::default()).await;
    assert!(matches!(back, Err(Error::Io(_))), "let in again");
    let host_heard = drain(&mut server.log);
    // What the server had passed on before may have reached Ann after that.
    drain(&mut to_ann);
    // Counted and not timed, since a busy machine says less in the same time.
    let mut more = 0;
    let enough = |s: &Seen| {
        more += u32::from(matches!(s, Seen::Said(b'b', _)));
        more > 100
    };
    let ann_heard = until(&mut to_ann, enough).await;
    for who in *b"ef" {
        assert_eq!(heard(&host_heard, who), 0, "the server heard her");
        assert_eq!(heard(&ann_heard, who), 0, "Ann heard her");
    }
    assert!(heard(&ann_heard, b'b') >= 100);
    assert!(heard(&host_heard, b'a') > 100 && heard(&host_heard, b'b') > 100);
    assert!(
        !host_heard
            .iter()
            .any(|s| matches!(s, Seen::Gone(..) | Seen::Came(_)))
    );

    // Until the server changes its mind.
    server.orders.send((eve_key, None)).unwrap();
    let (mut to_eve, _e) = member(&server, again(), b'e').await;
    until(&mut to_eve, |s| matches!(s, Seen::Said(b'a', _))).await;
}

/// The new key is admitted before the old one is taken away, so somebody is always there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_is_replaced_without_a_gap() {
    let ((host, host_key), (ann, ann_key), (old, old_key), (new, new_key)) =
        (identity(), identity(), identity(), identity());
    let local = "127.0.0.1:0".parse().unwrap();
    let node = Node::listen(local, host, [ann_key, old_key], Limits::default());
    let mut server = serve(soon(node).await.unwrap(), host_key);
    let (mut to_ann, _a) = member(&server, ann, b'a').await;
    let (mut to_old, _o) = member(&server, old, b'o').await;
    until(&mut to_ann, |s| matches!(s, Seen::Said(b'o', _))).await;

    server.orders.send((new_key, None)).unwrap();
    let (mut to_new, _n) = member(&server, new, b'n').await;
    until(&mut to_ann, |s| matches!(s, Seen::Said(b'n', _))).await;
    // The old one still talks after the new one began.
    until(&mut to_ann, |s| matches!(s, Seen::Said(b'o', _))).await;
    server.orders.send((old_key, Some(1))).unwrap();
    until(&mut to_old, |s| *s == Seen::Over(Reason::Remote(1))).await;
    until(&mut server.log, |s| {
        *s == Seen::Gone(old_key, Reason::Local)
    })
    .await;
    // What the server had passed on before that may still arrive.
    sleep(Duration::from_millis(200)).await;
    drain(&mut to_ann);
    sleep(Duration::from_millis(300)).await;
    assert_eq!(heard(&drain(&mut server.log), b'o'), 0);
    let after = drain(&mut to_ann);
    assert_eq!(heard(&after, b'o'), 0);
    assert!(heard(&after, b'n') > 50);
    assert!(
        !drain(&mut to_new)
            .iter()
            .any(|s| matches!(s, Seen::Over(_)))
    );
}
