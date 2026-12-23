//! Moving real sockets, including a NAT that stops forwarding.
use std::{
    collections::HashMap,
    net::{SocketAddr, UdpSocket},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering::SeqCst},
    },
    thread,
    time::{Duration, Instant},
};
use velark_native::{
    ChannelConfig, Config, ConnId, Event, Identity,
    net::{AsyncSocket, Socket},
};

const WAIT: Duration = Duration::from_millis(5);
const LIMIT: Duration = Duration::from_secs(10);

fn any() -> SocketAddr {
    ([127, 0, 0, 1], 0).into()
}
/// Another loopback address where the system has one. Linux and Windows own all of
/// 127.0.0.0/8, and Apple systems only 127.0.0.1, where a move just changes the port.
fn elsewhere(host: u8) -> SocketAddr {
    let host = if cfg!(target_vendor = "apple") {
        1
    } else {
        host
    };
    ([127, 0, 0, host], 0).into()
}
fn channels() -> Vec<ChannelConfig> {
    vec![ChannelConfig::reliable(1)]
}

/// Echoes until `stop`, then reports how often the session moved.
struct Server {
    addr: SocketAddr,
    key: [u8; 32],
    stop: Arc<AtomicBool>,
    connected: Arc<AtomicU64>,
    thread: thread::JoinHandle<u64>,
}
fn server() -> (Server, Config) {
    let (c, s) = (Identity::generate().unwrap(), Identity::generate().unwrap());
    let key = s.public();
    let config = Config::new(s, channels()).allow(c.public());
    let mut socket = Socket::listen(any(), config).unwrap();
    let addr = socket.local_addr().unwrap();
    let (stop, connected) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicU64::new(0)),
    );
    let (stopped, count) = (stop.clone(), connected.clone());
    let thread = thread::spawn(move || {
        let mut session: Option<ConnId> = None;
        while !stopped.load(SeqCst) {
            let mut echo = vec![];
            socket
                .poll(WAIT, |e| match e {
                    Event::Connected { conn, .. } => {
                        count.fetch_add(1, SeqCst);
                        session = Some(conn);
                    }
                    Event::Message { payload, .. } => echo.push(payload.to_vec()),
                    Event::Closed { reason, .. } => panic!("closed: {reason:?}"),
                })
                .unwrap();
            for m in echo {
                socket.send(session.unwrap(), 1, &m).unwrap();
            }
        }
        socket
            .endpoint()
            .stats(session.unwrap())
            .unwrap()
            .migrations
    });
    let server = Server {
        addr,
        key,
        stop,
        connected,
        thread,
    };
    (server, Config::new(c, channels()))
}
impl Server {
    /// Returns the number of migrations after checking for a single session.
    fn finish(self) -> u64 {
        self.stop.store(true, SeqCst);
        assert_eq!(self.connected.load(SeqCst), 1, "no reconnect");
        self.thread.join().unwrap()
    }
}

fn echo(client: &mut Socket, id: ConnId, data: &[u8]) -> Duration {
    let start = Instant::now();
    client.send(id, 1, data).unwrap();
    let mut done = false;
    while !done {
        assert!(start.elapsed() < LIMIT, "no echo");
        client
            .poll(WAIT, |e| match e {
                Event::Message { payload, .. } => done = payload == data,
                e => panic!("{e:?}"),
            })
            .unwrap();
    }
    start.elapsed()
}

/// Forward each client port through its own upstream port, like a NAT.
/// Ports listed at the time `cut` is raised stop working for good.
fn nat(server: SocketAddr, cut: Arc<AtomicBool>, stop: Arc<AtomicBool>) -> SocketAddr {
    let front = UdpSocket::bind(any()).unwrap();
    front.set_nonblocking(true).unwrap();
    let addr = front.local_addr().unwrap();
    thread::spawn(move || {
        let mut flows: HashMap<SocketAddr, (UdpSocket, bool)> = HashMap::new();
        let mut buf = [0; 2048];
        while !stop.load(SeqCst) {
            if cut.swap(false, SeqCst) {
                flows.values_mut().for_each(|f| f.1 = false);
            }
            while let Ok((n, from)) = front.recv_from(&mut buf) {
                let (up, alive) = flows.entry(from).or_insert_with(|| {
                    let up = UdpSocket::bind(any()).unwrap();
                    up.set_nonblocking(true).unwrap();
                    (up, true)
                });
                if *alive {
                    let _ = up.send_to(&buf[..n], server);
                }
            }
            for (client, (up, alive)) in &flows {
                while let Ok(n) = up.recv(&mut buf) {
                    if *alive {
                        let _ = front.send_to(&buf[..n], client);
                    }
                }
            }
            thread::sleep(Duration::from_micros(200));
        }
    });
    addr
}

#[test]
fn a_blocking_client_moves_on_request() {
    let (server, config) = server();
    let (mut client, id) = Socket::connect(any(), server.addr, server.key, config).unwrap();
    echo(&mut client, id, b"before");
    let old = client.local_addr().unwrap();
    client.rebind(elsewhere(2)).unwrap();
    assert_ne!(client.local_addr().unwrap(), old);
    echo(&mut client, id, b"after");
    assert!(client.rebind(([192, 0, 2, 1], 0).into()).is_err());
    echo(&mut client, id, b"still here");
    assert_eq!(server.finish(), 1);
}

#[tokio::test]
async fn a_tokio_client_moves_on_request() {
    let (server, config) = server();
    let (mut client, id) = AsyncSocket::connect(any(), server.addr, server.key, config)
        .await
        .unwrap();
    for (i, host) in [2, 3].into_iter().enumerate() {
        client.rebind(elsewhere(host)).await.unwrap();
        client.send(id, 1, &[i as u8]).await.unwrap();
        let mut done = false;
        let wait = async {
            while !done {
                client
                    .recv(|e| match e {
                        Event::Message { payload, .. } => done = payload == [i as u8],
                        e => panic!("{e:?}"),
                    })
                    .await
                    .unwrap();
            }
        };
        tokio::time::timeout(LIMIT, wait).await.unwrap();
    }
    assert_eq!(server.finish(), 2);
}

#[test]
fn a_silent_path_is_replaced_automatically() {
    let (server, config) = server();
    let (cut, stop) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let via = nat(server.addr, cut.clone(), stop.clone());
    let (mut client, id) = Socket::connect(any(), via, server.key, config).unwrap();
    client.set_auto_rebind(Some(Duration::from_millis(300)));
    echo(&mut client, id, b"before");
    let old = client.local_addr().unwrap();
    cut.store(true, SeqCst);
    thread::sleep(Duration::from_millis(20));
    let gap = echo(&mut client, id, b"during");
    assert!(gap >= Duration::from_millis(280), "{gap:?}");
    assert_ne!(client.local_addr().unwrap(), old);
    echo(&mut client, id, b"after");
    eprintln!("recovered after {gap:?}");
    stop.store(true, SeqCst);
    assert!(server.finish() >= 1);
}

#[test]
fn a_fixed_port_is_kept_unless_told_otherwise() {
    let port = UdpSocket::bind(any()).unwrap().local_addr().unwrap();
    let (server, config) = server();
    let (mut client, id) = Socket::connect(port, server.addr, server.key, config).unwrap();
    echo(&mut client, id, b"x");
    server.stop.store(true, SeqCst);
    thread::sleep(Duration::from_millis(50));
    client.send(id, 1, b"nobody listens").unwrap();
    let start = Instant::now();
    while start.elapsed() < Duration::from_millis(1300) {
        client.poll(WAIT, |_| {}).unwrap();
    }
    assert_eq!(client.local_addr().unwrap(), port);
    server.thread.join().unwrap();
}
