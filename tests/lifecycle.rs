mod common;
use common::identity;
use std::{
    net::{SocketAddr, UdpSocket},
    sync::{Arc, mpsc},
};
use tokio::time::{Duration, Instant, sleep, timeout};
use velark::{
    tls::{Error, Identity},
    transport::{
        CLOSE_REJECTED, CLOSE_REVOKED, CLOSE_SHUTDOWN, Client, CloseKind, Listener, PeerAllowlist,
        ShutDown, close_kind,
    },
};

type Leaf = quinn::rustls::pki_types::CertificateDer<'static>;

fn local() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}
fn end() -> Instant {
    Instant::now() + Duration::from_secs(8)
}

/// A revocable listener and two revocable clients with distinct leaves.
struct Net {
    server: Arc<Listener>,
    server_leaf: Leaf,
    a: Client,
    b: Client,
    a_leaf: Leaf,
    b_leaf: Leaf,
}
fn net(allowed: fn(&Leaf, &Leaf) -> Vec<Leaf>) -> Net {
    let (a, b, s) = (identity(), identity(), identity());
    let (a_leaf, b_leaf, server_leaf) =
        (a.chain[0].clone(), b.chain[0].clone(), s.chain[0].clone());
    let client = |id: Identity| {
        let peers = PeerAllowlist::new(vec![server_leaf.clone()]);
        Client::bind_revocable(local(), id, vec![server_leaf.clone()], peers).unwrap()
    };
    let (a, b) = (client(a), client(b));
    let roots = vec![a_leaf.clone(), b_leaf.clone()];
    let peers = PeerAllowlist::new(allowed(&a_leaf, &b_leaf));
    let server = Arc::new(Listener::bind_revocable(local(), s, roots, peers).unwrap());
    Net {
        server,
        server_leaf,
        a,
        b,
        a_leaf,
        b_leaf,
    }
}
fn both(a: &Leaf, b: &Leaf) -> Vec<Leaf> {
    vec![a.clone(), b.clone()]
}

async fn dial(
    client: &Client,
    server: &Listener,
) -> (
    Result<quinn::Connection, Error>,
    Result<quinn::Connection, Error>,
) {
    timeout(Duration::from_secs(8), async {
        tokio::join!(
            client.connect(server.local_addr().unwrap(), "localhost"),
            server.accept()
        )
    })
    .await
    .unwrap()
}
async fn pair(client: &Client, server: &Listener) -> (quinn::Connection, quinn::Connection) {
    let (a, b) = dial(client, server).await;
    (a.unwrap(), b.unwrap())
}
async fn closed(conn: &quinn::Connection) -> quinn::ConnectionError {
    timeout(Duration::from_secs(8), conn.closed())
        .await
        .unwrap()
}
async fn until(condition: impl Fn() -> bool) {
    timeout(Duration::from_secs(8), async {
        while !condition() {
            sleep(Duration::from_millis(5)).await
        }
    })
    .await
    .unwrap()
}
async fn alive(from: &quinn::Connection, to: &quinn::Connection) {
    from.send_datagram(b"ping".to_vec().into()).unwrap();
    let got = timeout(Duration::from_secs(5), to.read_datagram()).await;
    assert_eq!(&got.unwrap().unwrap()[..], b"ping");
}
/// A rejected client may finish its handshake first and learn of it afterwards.
async fn assert_refused(client: &Client, server: &Listener) {
    let (a, b) = dial(client, server).await;
    assert_eq!(b.unwrap_err().to_string(), "session rejected");
    if let Ok(a) = a {
        assert_eq!(close_kind(&closed(&a).await), CloseKind::Rejected);
    }
}

#[tokio::test]
async fn revoke_closes_one_peer_only() {
    let n = net(both);
    let (a1, s1) = pair(&n.a, &n.server).await;
    let (a2, s2) = pair(&n.a, &n.server).await;
    let (b, sb) = pair(&n.b, &n.server).await;
    assert_eq!(n.server.tracked_sessions(), 3);

    assert_eq!(n.server.revoke(&n.a_leaf).unwrap(), 2);
    assert!(s1.close_reason().is_some() && s2.close_reason().is_some());
    assert_eq!(n.server.tracked_sessions(), 1);
    for conn in [&a1, &a2] {
        let error = closed(conn).await;
        assert_eq!(close_kind(&error), CloseKind::Revoked);
        assert!(matches!(
            error,
            quinn::ConnectionError::ApplicationClosed(c) if c.error_code == CLOSE_REVOKED
        ));
    }
    assert_refused(&n.a, &n.server).await;
    alive(&b, &sb).await;
    alive(&sb, &b).await;
    pair(&n.b, &n.server).await;
    // Revoking an absent leaf closes nothing.
    assert_eq!(n.server.revoke(&n.a_leaf).unwrap(), 0);
    assert_eq!(n.server.tracked_sessions(), 2);
}

#[tokio::test]
async fn empty_list_denies_until_a_leaf_is_allowed() {
    let n = net(|_, _| vec![]);
    assert_refused(&n.a, &n.server).await;
    assert_eq!(n.server.tracked_sessions(), 0);
    n.server.allow(n.a_leaf.clone()).unwrap();
    n.server.allow(n.a_leaf.clone()).unwrap();
    let (a, s) = pair(&n.a, &n.server).await;
    alive(&a, &s).await;
    assert_refused(&n.b, &n.server).await;
    // A leaf that was added twice is removed by one revocation.
    assert_eq!(n.server.revoke(&n.a_leaf).unwrap(), 1);
    assert_refused(&n.a, &n.server).await;
    n.server.allow(n.a_leaf.clone()).unwrap();
    pair(&n.a, &n.server).await;
}

#[tokio::test]
async fn replacing_the_list_closes_omitted_peers() {
    let n = net(both);
    let (a, _sa) = pair(&n.a, &n.server).await;
    let (b, sb) = pair(&n.b, &n.server).await;
    let keep_b = PeerAllowlist::new(vec![n.b_leaf.clone()]);
    assert_eq!(n.server.set_peers(keep_b).unwrap(), 1);
    assert_eq!(close_kind(&closed(&a).await), CloseKind::Revoked);
    alive(&b, &sb).await;
    assert_refused(&n.a, &n.server).await;
    assert_eq!(n.server.set_peers(PeerAllowlist::default()).unwrap(), 1);
    assert_eq!(close_kind(&closed(&b).await), CloseKind::Revoked);
    assert_refused(&n.b, &n.server).await;
}

#[tokio::test]
async fn client_can_revoke_a_server() {
    let n = net(both);
    let (a, s) = pair(&n.a, &n.server).await;
    assert_eq!(n.a.tracked_sessions(), 1);
    assert_eq!(n.a.revoke(&n.server_leaf).unwrap(), 1);
    assert!(a.close_reason().is_some());
    assert_eq!(n.a.tracked_sessions(), 0);
    assert_eq!(close_kind(&closed(&s).await), CloseKind::Revoked);
    let (again, _) = dial(&n.a, &n.server).await;
    assert_eq!(again.unwrap_err().to_string(), "session rejected");
    n.a.allow(n.server_leaf.clone()).unwrap();
    pair(&n.a, &n.server).await;
}

#[tokio::test]
async fn tracked_sessions_shrink_however_they_end() {
    let n = net(both);
    let (a1, s1) = pair(&n.a, &n.server).await;
    let (a2, s2) = pair(&n.a, &n.server).await;
    assert_eq!(n.server.tracked_sessions(), 2);
    s1.close(0u32.into(), b"local");
    until(|| n.server.tracked_sessions() == 1).await;
    a2.close(0u32.into(), b"remote");
    until(|| n.server.tracked_sessions() == 0).await;
    closed(&a1).await;
    closed(&s2).await;
    // Closed sessions release their capacity even though they were tracked.
    drop((a1, a2, s1, s2));
    until(|| n.server.open_connections() == 0).await;
}

#[tokio::test]
async fn client_tracking_is_bounded() {
    let mut n = net(both);
    n.a = n.a.with_tracked_limit(1.try_into().unwrap());
    let (first, _s) = pair(&n.a, &n.server).await;
    let (refused, _other) = dial(&n.a, &n.server).await;
    assert_eq!(
        refused.unwrap_err().to_string(),
        "session tracking limit reached"
    );
    assert_eq!(n.a.tracked_sessions(), 1);
    first.close(0u32.into(), b"done");
    pair(&n.a, &n.server).await;
}

#[tokio::test]
async fn dropped_handles_stay_open_until_the_endpoint_is_dropped() {
    let n = net(both);
    let (a, s) = pair(&n.a, &n.server).await;
    drop(s);
    sleep(Duration::from_millis(100)).await;
    assert!(a.close_reason().is_none());
    assert_eq!(n.server.tracked_sessions(), 1);
    drop(n.server);
    // With the registry gone, the last handle is released and Quinn closes.
    assert!(matches!(
        closed(&a).await,
        quinn::ConnectionError::ApplicationClosed(c) if c.error_code == 0u32.into()
    ));
}
#[tokio::test]
async fn fixed_lists_keep_their_behavior() {
    let (a, b) = (identity(), identity());
    let (ac, bc) = (a.chain.clone(), b.chain.clone());
    let shared = PeerAllowlist::new(ac.clone());
    let c = Client::bind_pinned(local(), a, bc.clone(), PeerAllowlist::new(bc.clone())).unwrap();
    let s = Listener::bind_pinned(local(), b, ac.clone(), shared.clone()).unwrap();
    let other = identity();
    let revocable = Listener::bind_revocable(local(), other, ac.clone(), shared.clone()).unwrap();
    // Updating one endpoint leaves clones of its list untouched.
    revocable.revoke(&ac[0]).unwrap();

    let error = "endpoint is not revocable";
    assert_eq!(s.revoke(&ac[0]).unwrap_err().to_string(), error);
    assert_eq!(s.allow(ac[0].clone()).unwrap_err().to_string(), error);
    assert_eq!(s.set_peers(shared).unwrap_err().to_string(), error);
    assert_eq!(c.revoke(&bc[0]).unwrap_err().to_string(), error);

    let (x, y) = pair(&c, &s).await;
    assert_eq!(s.tracked_sessions(), 0);
    // Dropping the last handle still closes a session that is not revocable.
    drop(y);
    assert!(matches!(
        closed(&x).await,
        quinn::ConnectionError::ApplicationClosed(c) if c.error_code == 0u32.into()
    ));
}

/// Revocation runs on its own thread while handshakes complete on the runtime.
#[tokio::test]
async fn no_session_survives_a_racing_revoke() {
    const DIALS: usize = 8;
    let (mut admitted, mut refused) = (0, 0);
    for round in 0..24 {
        let n = Arc::new(net(both));
        let to = n.server.local_addr().unwrap();
        let (signal, accepted) = mpsc::channel();
        let accepts: Vec<_> = (0..DIALS)
            .map(|_| {
                let (server, signal) = (n.server.clone(), signal.clone());
                tokio::spawn(async move {
                    let result = server.accept().await;
                    let _ = signal.send(());
                    result
                })
            })
            .collect();
        let dials: Vec<_> = (0..DIALS)
            .map(|_| {
                let n = n.clone();
                tokio::spawn(async move { n.a.connect(to, "localhost").await })
            })
            .collect();
        // Wait for a different number of hand-outs each round, then vary the
        // offset so the revocation lands at different points of a handshake.
        let revoker = {
            let n = n.clone();
            std::thread::spawn(move || {
                for _ in 0..round % DIALS {
                    accepted.recv().unwrap();
                }
                std::thread::sleep(std::time::Duration::from_micros(round as u64 * 97 % 900));
                n.server.revoke(&n.a_leaf).unwrap();
            })
        };
        timeout(Duration::from_secs(20), async {
            let mut sessions = Vec::new();
            for task in accepts {
                match task.await.unwrap() {
                    Ok(conn) => sessions.push(conn),
                    Err(error) => {
                        assert_eq!(error.to_string(), "session rejected");
                        refused += 1;
                    }
                }
            }
            revoker.join().unwrap();
            admitted += sessions.len();
            for session in &sessions {
                assert!(
                    session.close_reason().is_some(),
                    "survivor in round {round}"
                );
            }
            assert_eq!(n.server.tracked_sessions(), 0);
            for dial in dials {
                if let Ok(conn) = dial.await.unwrap() {
                    let kind = close_kind(&conn.closed().await);
                    assert!(matches!(kind, CloseKind::Revoked | CloseKind::Rejected));
                }
            }
        })
        .await
        .unwrap();
    }
    // Both sides of the race must have been exercised.
    assert!(admitted > 0 && refused > 0, "{admitted} {refused}");
}

#[tokio::test]
async fn shutdown_wakes_accepts_and_closes_sessions() {
    for revocable in [false, true] {
        let (c, s) = (identity(), identity());
        let (cr, sr) = (c.chain.clone(), s.chain.clone());
        let client = Client::bind(local(), c, sr).unwrap();
        let server = Arc::new(if revocable {
            let peers = PeerAllowlist::new(cr.clone());
            Listener::bind_revocable(local(), s, cr, peers).unwrap()
        } else {
            Listener::bind(local(), s, cr).unwrap()
        });
        let (a, s) = pair(&client, &server).await;
        let waiting: Vec<_> = (0..3)
            .map(|i| {
                let server = server.clone();
                tokio::spawn(async move {
                    if i == 0 {
                        server.accept_until(end()).await
                    } else {
                        server.accept().await
                    }
                })
            })
            .collect();
        sleep(Duration::from_millis(20)).await;
        assert!(waiting.iter().all(|task| !task.is_finished()));
        assert!(server.shutdown(end()).await);
        for task in waiting {
            let result = timeout(Duration::from_secs(2), task).await.unwrap();
            assert!(result.unwrap().unwrap_err().is::<ShutDown>());
        }
        assert!(s.close_reason().is_some());
        assert_eq!(server.tracked_sessions(), 0);
        assert_eq!(close_kind(&closed(&a).await), CloseKind::ShutDown);
        assert!(server.accept().await.unwrap_err().is::<ShutDown>());
        let elapsed = server.accept_until(Instant::now()).await;
        assert!(elapsed.unwrap_err().is::<ShutDown>());
        assert!(server.shutdown(end()).await);
        assert!(server.shutdown(Instant::now()).await);
    }
}

#[tokio::test]
async fn ordinary_endpoints_shut_down() {
    let (c, s) = (identity(), identity());
    let (cr, sr) = (c.chain.clone(), s.chain.clone());
    let client = Client::bind(local(), c, sr).unwrap();
    let server = Listener::bind(local(), s, cr).unwrap();
    let to = server.local_addr().unwrap();
    let (a, b) = pair(&client, &server).await;
    assert!(client.shutdown(end()).await);
    assert_eq!(close_kind(&closed(&b).await), CloseKind::ShutDown);
    assert!(closed(&a).await == quinn::ConnectionError::LocallyClosed);
    let error = client.connect(to, "localhost").await.unwrap_err();
    assert!(error.is::<ShutDown>());

    let (c, s2) = (identity(), identity());
    let other = Client::bind(local(), c, s2.chain.clone()).unwrap();
    assert!(server.shutdown(end()).await);
    // A dial to a shut down listener cannot produce a session.
    let late = timeout(Duration::from_secs(8), other.connect(to, "localhost")).await;
    assert!(late.unwrap().is_err());
}

#[tokio::test]
async fn shutdown_meets_its_deadline_with_a_silent_peer() {
    let silent = UdpSocket::bind("127.0.0.1:0").unwrap();
    let to = silent.local_addr().unwrap();
    let id = identity();
    let client = Arc::new(Client::bind(local(), identity(), id.chain.clone()).unwrap());
    let pending = {
        let client = client.clone();
        tokio::spawn(async move { client.connect(to, "localhost").await })
    };
    sleep(Duration::from_millis(20)).await;
    let start = Instant::now();
    assert!(!client.shutdown(start + Duration::from_millis(100)).await);
    assert!(start.elapsed() >= Duration::from_millis(100));
    assert!(start.elapsed() < Duration::from_secs(2));
    let result = timeout(Duration::from_secs(2), pending).await.unwrap();
    assert!(result.unwrap().unwrap_err().is::<ShutDown>());
    // The transport finishes draining on its own timer.
    assert!(
        client
            .shutdown(Instant::now() + Duration::from_secs(20))
            .await
    );
}

#[test]
fn close_codes_classify() {
    let closed = |code| {
        quinn::ConnectionError::ApplicationClosed(quinn::ApplicationClose {
            error_code: code,
            reason: Default::default(),
        })
    };
    assert_eq!(CLOSE_REJECTED, 1u32.into());
    assert_eq!(close_kind(&closed(CLOSE_REJECTED)), CloseKind::Rejected);
    assert_eq!(close_kind(&closed(CLOSE_REVOKED)), CloseKind::Revoked);
    assert_eq!(close_kind(&closed(CLOSE_SHUTDOWN)), CloseKind::ShutDown);
    assert_eq!(close_kind(&closed(0u32.into())), CloseKind::Other);
    assert_eq!(close_kind(&closed(4u32.into())), CloseKind::Other);
    for error in [
        quinn::ConnectionError::LocallyClosed,
        quinn::ConnectionError::TimedOut,
    ] {
        assert_eq!(close_kind(&error), CloseKind::Other);
    }
}

/// The documented limit: revocation cannot take back what already arrived.
#[tokio::test]
async fn data_received_before_revocation_stays_readable() {
    let n = net(both);
    let (a, s) = pair(&n.a, &n.server).await;
    a.send_datagram(b"early".to_vec().into()).unwrap();
    until(|| s.stats().frame_rx.datagram == 1).await;
    n.server.revoke(&n.a_leaf).unwrap();
    assert_eq!(&s.read_datagram().await.unwrap()[..], b"early");
    assert!(s.read_datagram().await.is_err());
}

#[test]
fn reconnecting_stops_after_revocation_but_not_after_shutdown() {
    let closed = |code| {
        quinn::ConnectionError::ApplicationClosed(quinn::ApplicationClose {
            error_code: code,
            reason: Default::default(),
        })
    };
    use velark::recovery::is_transient;
    assert!(!is_transient(&closed(CLOSE_REJECTED)));
    assert!(!is_transient(&closed(CLOSE_REVOKED)));
    assert!(is_transient(&closed(CLOSE_SHUTDOWN)));
}

/// `recovery::Supervisor` refuses clients without an allowlist.
#[tokio::test]
async fn fixed_and_revocable_clients_count_as_pinned() {
    let n = net(both);
    assert!(n.a.is_pinned());
    let (roots, peers) = (vec![n.server_leaf.clone()], PeerAllowlist::default());
    let fixed = Client::bind_pinned(local(), identity(), roots.clone(), peers).unwrap();
    assert!(fixed.is_pinned());
    let open = Client::bind(local(), identity(), roots).unwrap();
    assert!(!open.is_pinned());
}
