//! Real authenticated loopback sessions, including a relay that can lose the path.
mod common;
use common::identity;
use std::{
    net::SocketAddr,
    num::{NonZeroU32, NonZeroUsize},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::{
    net::UdpSocket,
    time::{Instant, sleep, timeout},
};
use velark::{
    control::{Reader, Writer},
    profile::Profile,
    queue::{Admission, Pacer, Policy},
    recovery::{Backoff, Failure, Host, Session, Supervisor, is_transient},
    session::Event,
    tls::Identity,
    transport::{Client, Listener, PeerAllowlist},
    wire::Mode,
};

const SYNC: u8 = 200;
const LIMIT: usize = 64;

fn copy(id: &Identity) -> Identity {
    Identity {
        chain: id.chain.clone(),
        key: id.key.clone_key(),
    }
}
fn any() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}
fn soon() -> Instant {
    Instant::now() + Duration::from_secs(5)
}
fn quick(attempts: u32) -> Backoff {
    Backoff {
        attempts: NonZeroU32::new(attempts).unwrap(),
        first_delay: Duration::from_millis(10),
        max_delay: Duration::from_millis(40),
        attempt_timeout: Duration::from_secs(3),
        total_timeout: Duration::from_secs(10),
        stable_after: Duration::from_secs(60),
    }
}
fn client(id: &Identity, server: &Identity) -> Client {
    let leaf = server.chain.clone();
    Client::bind_pinned(any(), copy(id), leaf.clone(), PeerAllowlist::new(leaf)).unwrap()
}
fn listener(id: &Identity, clients: &[&Identity]) -> Listener {
    let leaves: Vec<_> = clients.iter().map(|c| c.chain[0].clone()).collect();
    Listener::bind_pinned(any(), copy(id), leaves.clone(), PeerAllowlist::new(leaves)).unwrap()
}
fn supervisor(client: Client, addr: SocketAddr, backoff: Backoff) -> Supervisor {
    Supervisor::new(client, addr, "localhost", SYNC, LIMIT, backoff).unwrap()
}
fn host(capacity: usize) -> Host {
    Host::new(NonZeroUsize::new(capacity).unwrap(), SYNC, LIMIT).unwrap()
}
/// One client, one server and a host.
fn world(backoff: Backoff) -> (Supervisor, Listener, Host) {
    let (c, s) = (identity(), identity());
    let l = listener(&s, &[&c]);
    let sup = supervisor(client(&c, &s), l.local_addr().unwrap(), backoff);
    (sup, l, host(4))
}
async fn join(sup: &mut Supervisor, l: &Listener, h: &Host) -> (Session, Session) {
    let (a, b) = tokio::join!(sup.establish(|| b"client".to_vec()), async {
        let back = h.accept(l.accept().await.unwrap(), soon()).await.unwrap();
        assert_eq!(back.state(), b"client");
        back.resume(b"server").await.unwrap()
    });
    let (a, state) = a.unwrap();
    assert_eq!(state, b"server");
    (a, b)
}

/// Serves the next session that completes, as a real host would. An attempt that the
/// client gave up on is no reason to stop.
async fn serve(l: &Listener, h: &Host, state: &[u8]) -> Session {
    loop {
        let Ok(conn) = l.accept().await else { continue };
        let Ok(back) = h.accept(conn, soon()).await else {
            continue;
        };
        if let Ok(session) = back.resume(state).await {
            return session;
        }
    }
}

#[tokio::test]
async fn replacement_has_fresh_state_and_drops_queued_input() {
    let (mut sup, l, h) = world(quick(4));
    let (mut a1, mut b1) = join(&mut sup, &l, &h).await;
    let (mut out, _) = a1.split(8, 4096).unwrap();
    let (_, mut old_rx) = b1.split(8, 4096).unwrap();
    assert!(a1.split(8, 4096).is_none());
    for _ in 0..3 {
        out.sender().send(1, Mode::Latest, b"before").unwrap();
    }
    assert!(matches!(old_rx.recv().await.unwrap(), Event::Data(_)));

    let now = std::time::Instant::now();
    let stale = Profile {
        lifetime: Duration::from_secs(60),
        ..Profile::GAME_STATE
    };
    let item = stale.packet(1, b"stale", now).unwrap();
    assert_eq!(out.push(item, now), Admission::Queued);

    let (mut a2, mut b2) = join(&mut sup, &l, &h).await;
    assert!(a2.generation() > a1.generation() && b2.generation() > b1.generation());
    let mut pacer = Pacer::for_datagrams(1 << 20, 1 << 16, now).unwrap();
    assert!(out.flush(Policy::Priority, &mut pacer, 8).await.is_err());

    let (mut out, _) = a2.split(8, 4096).unwrap();
    let (_, mut rx) = b2.split(8, 4096).unwrap();
    assert_eq!(out.queue().depth(), 0);
    let header = out.sender().send(1, Mode::Latest, b"fresh").unwrap();
    assert_eq!(header.sequence, 0);
    let Event::Data(message) = timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap()
    else {
        panic!("fresh sequence history must accept the first update");
    };
    assert_eq!(&message.payload[..], b"fresh");
}

#[tokio::test]
async fn data_buffered_by_a_superseded_session_never_surfaces() {
    let c = identity();
    let s = identity();
    let l = listener(&s, &[&c]);
    let addr = l.local_addr().unwrap();
    let h = host(4);
    // Two clients with one identity: the first never closes its own connection.
    let mut first = supervisor(client(&c, &s), addr, quick(4));
    let mut second = supervisor(client(&c, &s), addr, quick(4));
    let (mut a1, mut b1) = join(&mut first, &l, &h).await;
    let (_, mut old_rx) = b1.split(8, 4096).unwrap();
    let mut writer = Writer::open(a1.connection(), 9).await.unwrap();
    writer.send(b"one").await.unwrap();
    let mut old_commands = Reader::accept(b1.connection()).await.unwrap();
    assert_eq!(old_commands.recv().await.unwrap().unwrap(), b"one");
    writer.send(b"fire").await.unwrap();
    let (mut out, _) = a1.split(8, 4096).unwrap();
    out.sender().send(1, Mode::Unordered, b"input").unwrap();
    let received = || b1.connection().stats().frame_rx;
    timeout(Duration::from_secs(2), async {
        while received().datagram < 1 || received().stream < 3 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("both items must be buffered at the host");
    let fence = b1.fence();
    assert!(fence.is_live());

    let (_a2, b2) = join(&mut second, &l, &h).await;
    assert!(!fence.is_live() && b2.fence().is_live());
    assert!(old_rx.recv().await.is_err());
    assert!(old_commands.recv().await.is_err());
    let reason = timeout(Duration::from_secs(2), a1.closed()).await.unwrap();
    assert!(
        !is_transient(&reason),
        "displaced peers must not fight back"
    );
}

#[tokio::test]
async fn a_final_datagram_still_arrives_when_the_peer_closes() {
    let (mut sup, l, h) = world(quick(1));
    let (mut a, mut b) = join(&mut sup, &l, &h).await;
    let (mut out, _) = a.split(8, 4096).unwrap();
    let (_, mut rx) = b.split(8, 4096).unwrap();
    out.sender().send(1, Mode::Unordered, b"bye").unwrap();
    timeout(Duration::from_secs(2), async {
        while b.connection().stats().frame_rx.datagram < 1 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    drop(a);
    assert!(is_transient(&b.closed().await));
    assert!(matches!(rx.recv().await, Ok(Event::Data(_))));
    assert!(rx.recv().await.is_err());
}

/// Forward datagrams between one client and the server unless the path is down.
async fn relay(server: SocketAddr, up: Arc<AtomicBool>) -> SocketAddr {
    let front = UdpSocket::bind(any()).await.unwrap();
    let back = UdpSocket::bind(any()).await.unwrap();
    let addr = front.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut x, mut y) = ([0; 2048], [0; 2048]);
        let mut peer = None;
        loop {
            tokio::select! {
                Ok((n, from)) = front.recv_from(&mut x) => {
                    peer = Some(from);
                    if up.load(SeqCst) { let _ = back.send_to(&x[..n], server).await; }
                }
                Ok((n, _)) = back.recv_from(&mut y) => {
                    if let (true, Some(to)) = (up.load(SeqCst), peer) {
                        let _ = front.send_to(&y[..n], to).await;
                    }
                }
            }
        }
    });
    addr
}

#[tokio::test]
async fn recovers_when_a_lost_path_returns() {
    let (c, s) = (identity(), identity());
    let l = listener(&s, &[&c]);
    let up = Arc::new(AtomicBool::new(true));
    let addr = relay(l.local_addr().unwrap(), up.clone()).await;
    let backoff = Backoff {
        // Plenty for a busy machine, yet one attempt has to fail while the path is down.
        attempt_timeout: Duration::from_secs(2),
        total_timeout: Duration::from_secs(60),
        ..quick(20)
    };
    let mut sup = supervisor(client(&c, &s), addr, backoff);
    let h = host(4);
    let (a1, b1) = tokio::join!(sup.establish(Vec::new), serve(&l, &h, b"state"));
    let (a1, _) = a1.unwrap();

    up.store(false, SeqCst);
    let restore = async {
        sleep(Duration::from_millis(2500)).await;
        // The host still believes in the old session because no close arrived.
        assert!(b1.fence().is_live());
        up.store(true, SeqCst);
    };
    let mut snapshots = 0;
    let (client, session, ()) = tokio::join!(
        sup.establish(|| {
            snapshots += 1;
            vec![]
        }),
        serve(&l, &h, b"state"),
        restore
    );
    let (a2, state) = client.unwrap();
    assert_eq!(state, b"state");
    let attempts = a2.generation() - a1.generation();
    assert!(attempts > 1, "at least one attempt must have failed");
    assert!(snapshots >= 1);
    assert!(!b1.fence().is_live() && session.fence().is_live());
}

#[tokio::test]
async fn unpinned_clients_and_invalid_limits_are_refused() {
    let (c, s) = (identity(), identity());
    let open = Client::bind(any(), copy(&c), s.chain.clone()).unwrap();
    assert!(Supervisor::new(open, any(), "localhost", SYNC, LIMIT, quick(1)).is_err());
    let zero = Duration::ZERO;
    for bad in [
        Backoff {
            first_delay: zero,
            ..quick(1)
        },
        Backoff {
            max_delay: Duration::from_millis(1),
            ..quick(1)
        },
        Backoff {
            attempt_timeout: zero,
            ..quick(1)
        },
        Backoff {
            total_timeout: zero,
            ..quick(1)
        },
        Backoff {
            stable_after: zero,
            ..quick(1)
        },
    ] {
        assert!(Supervisor::new(client(&c, &s), any(), "localhost", SYNC, LIMIT, bad).is_err());
    }
    let one = NonZeroUsize::new(1).unwrap();
    assert!(Supervisor::new(client(&c, &s), any(), "localhost", SYNC, 16385, quick(1)).is_err());
    assert!(Host::new(one, SYNC, 16385).is_none());
}

#[tokio::test]
async fn an_unexpected_server_identity_stops_recovery() {
    let (c, s, other) = (identity(), identity(), identity());
    let l = listener(&other, &[&c]);
    let addr = l.local_addr().unwrap();
    let seen = Arc::new(AtomicUsize::new(0));
    let count = seen.clone();
    tokio::spawn(async move {
        loop {
            let _ = l.accept().await;
            count.fetch_add(1, SeqCst);
        }
    });
    // An untrusted chain fails in TLS. A trusted chain with the wrong leaf fails the pin.
    let both = vec![s.chain[0].clone(), other.chain[0].clone()];
    let pin = PeerAllowlist::new(s.chain.clone());
    let trusted = Client::bind_pinned(any(), copy(&c), both, pin).unwrap();
    for client in [client(&c, &s), trusted] {
        let before = seen.load(SeqCst);
        let mut sup = supervisor(client, addr, quick(5));
        let result = sup
            .establish(|| panic!("no state for an unverified server"))
            .await;
        assert!(matches!(result, Err(Failure::Rejected(_))));
        sleep(Duration::from_millis(200)).await;
        assert_eq!(
            seen.load(SeqCst) - before,
            1,
            "no retry after a trust failure"
        );
    }
}

#[tokio::test]
async fn refused_clients_do_not_retry() {
    // Refused by the listener allowlist after the client finished its own handshake.
    let (c, s, listed) = (identity(), identity(), identity());
    let roots = vec![c.chain[0].clone(), listed.chain[0].clone()];
    let pin = PeerAllowlist::new(listed.chain.clone());
    let l = Listener::bind_pinned(any(), copy(&s), roots, pin).unwrap();
    let mut sup = supervisor(client(&c, &s), l.local_addr().unwrap(), quick(5));
    let (a, b) = tokio::join!(sup.establish(Vec::new), l.accept());
    assert!(b.is_err());
    assert!(matches!(a, Err(Failure::Rejected(_))));

    // Refused by the application after reading the snapshot.
    let (mut sup, l, h) = world(quick(5));
    let (a, ()) = tokio::join!(sup.establish(Vec::new), async {
        let conn = l.accept().await.unwrap();
        h.accept(conn, soon()).await.unwrap().reject();
    });
    assert!(matches!(a, Err(Failure::Rejected(_))));
}

#[tokio::test]
async fn attempts_stay_bounded_without_a_stable_session() {
    let (mut sup, l, h) = world(quick(3));
    for _ in 0..2 {
        join(&mut sup, &l, &h).await;
    }
    // The host abandons the third attempt, which spends the rest of the budget.
    let (a, ()) = tokio::join!(sup.establish(Vec::new), async {
        drop(h.accept(l.accept().await.unwrap(), soon()).await.unwrap());
    });
    assert!(matches!(a, Err(Failure::Exhausted { last: Some(_) })));
    let again = sup.establish(|| panic!("must not connect")).await;
    assert!(matches!(again, Err(Failure::Exhausted { last: None })));
    sup.reset();
    join(&mut sup, &l, &h).await;
}

#[tokio::test]
async fn a_stable_session_restores_the_budget() {
    let backoff = Backoff {
        stable_after: Duration::from_millis(50),
        ..quick(1)
    };
    let (mut sup, l, h) = world(backoff);
    for _ in 0..3 {
        let _sessions = join(&mut sup, &l, &h).await;
        sleep(Duration::from_millis(60)).await;
    }
}

#[tokio::test]
async fn silence_ends_at_the_total_deadline() {
    let hole = UdpSocket::bind(any()).await.unwrap();
    let (c, s) = (identity(), identity());
    let backoff = Backoff {
        attempt_timeout: Duration::from_millis(100),
        total_timeout: Duration::from_millis(350),
        ..quick(1000)
    };
    let mut sup = supervisor(client(&c, &s), hole.local_addr().unwrap(), backoff);
    let start = Instant::now();
    let result = sup.establish(Vec::new).await;
    assert!(matches!(result, Err(Failure::Deadline { last: Some(_) })));
    assert!(start.elapsed() < Duration::from_secs(2));
}

#[tokio::test]
async fn cancellation_closes_the_attempt_and_keeps_it_spent() {
    let (mut sup, l, h) = world(quick(2));
    let conn = tokio::select! {
        _ = sup.establish(Vec::new) => panic!("host never replied"),
        conn = async {
            let conn = l.accept().await.unwrap();
            conn.accept_uni().await.unwrap();
            conn
        } => conn,
    };
    timeout(Duration::from_secs(2), conn.closed())
        .await
        .unwrap();
    join(&mut sup, &l, &h).await;
    let spent = sup.establish(Vec::new).await;
    assert!(matches!(spent, Err(Failure::Exhausted { .. })));
}

#[tokio::test]
async fn invalid_snapshots_leave_the_live_session_alone() {
    let (c, s) = (identity(), identity());
    let l = listener(&s, &[&c]);
    let h = host(4);
    let addr = l.local_addr().unwrap();
    let mut sup = supervisor(client(&c, &s), addr, quick(1));
    let (_a, live) = join(&mut sup, &l, &h).await;
    let raw = client(&c, &s);
    let oversized = vec![0; LIMIT + 1];
    let cases: [(u8, Vec<&[u8]>); 4] = [
        (SYNC - 1, vec![b"x"]),
        (SYNC, vec![&oversized]),
        (SYNC, vec![b"x", b"y"]),
        (SYNC, vec![]),
    ];
    for (channel, records) in cases {
        let (a, b) = tokio::join!(raw.connect(addr, "localhost"), l.accept());
        let a = a.unwrap();
        let mut writer = Writer::open(&a, channel).await.unwrap();
        for record in records {
            writer.send(record).await.unwrap();
        }
        writer.finish().unwrap();
        assert!(h.accept(b.unwrap(), soon()).await.is_err());
        let reason = timeout(Duration::from_secs(2), a.closed()).await.unwrap();
        assert!(!is_transient(&reason));
        assert!(live.fence().is_live());
    }
    // Silence fails at the deadline and stays retryable.
    let (a, b) = tokio::join!(raw.connect(addr, "localhost"), l.accept());
    let a = a.unwrap();
    let end = Instant::now() + Duration::from_millis(100);
    assert!(h.accept(b.unwrap(), end).await.is_err());
    assert!(is_transient(&a.closed().await));
    assert!(live.fence().is_live());
}

#[tokio::test]
async fn a_delayed_attempt_cannot_displace_a_newer_session() {
    let (c, s) = (identity(), identity());
    let l = listener(&s, &[&c]);
    let h = host(4);
    let addr = l.local_addr().unwrap();
    let raw = client(&c, &s);
    let (slow, conn) = tokio::join!(raw.connect(addr, "localhost"), l.accept());
    let slow = slow.unwrap();
    let hc = h.clone();
    let delayed = tokio::spawn(async move { hc.accept(conn.unwrap(), soon()).await.map(|_| ()) });
    tokio::task::yield_now().await;
    let mut sup = supervisor(client(&c, &s), addr, quick(1));
    let (_a, live) = join(&mut sup, &l, &h).await;
    let mut writer = Writer::open(&slow, SYNC).await.unwrap();
    writer.send(b"late").await.unwrap();
    writer.finish().unwrap();
    assert!(delayed.await.unwrap().is_err());
    assert!(live.fence().is_live());
}

#[tokio::test]
async fn host_capacity_is_bounded_and_recovers() {
    let (c1, c2, s) = (identity(), identity(), identity());
    let l = listener(&s, &[&c1, &c2]);
    let h = host(1);
    let addr = l.local_addr().unwrap();
    let mut one = supervisor(client(&c1, &s), addr, quick(4));
    let mut two = supervisor(client(&c2, &s), addr, quick(1));
    let (_a, held) = join(&mut one, &l, &h).await;
    let (a, b) = tokio::join!(two.establish(Vec::new), async {
        h.accept(l.accept().await.unwrap(), soon())
            .await
            .map(|_| ())
    });
    assert!(b.is_err());
    assert!(
        matches!(a, Err(Failure::Exhausted { .. })),
        "full is retryable"
    );
    assert!(held.fence().is_live(), "one peer cannot displace another");
    // The same peer can still replace itself while the host is full.
    let (_a, replaced) = join(&mut one, &l, &h).await;
    drop(replaced);
    two.reset();
    join(&mut two, &l, &h).await;
}
