//! Extreme but accepted settings must not panic later.
use std::time::{Duration, Instant};
use velark_native::{ChannelConfig, Config, Endpoint, Event, Identity, MAX_DATAGRAM, Sent};

#[test]
fn unrepresentable_durations_are_refused_or_mean_forever() {
    let now = Instant::now();
    let (c, s) = (Identity::generate().unwrap(), Identity::generate().unwrap());
    let channels = vec![ChannelConfig::unordered(1).max_age(Duration::MAX)];

    let mut bad = Config::new(c.clone(), channels.clone());
    bad.keepalive = Some(Duration::MAX);
    assert!(Endpoint::new(now, bad).is_err());

    let mut a = Endpoint::new(now, Config::new(c.clone(), channels.clone())).unwrap();
    let mut b = Endpoint::new(now, Config::new(s.clone(), channels).allow(c.public())).unwrap();
    let (at, bt) = (
        "192.0.2.1:1".parse().unwrap(),
        "192.0.2.2:2".parse().unwrap(),
    );
    let id = a.connect(now, bt, s.public()).unwrap();
    let mut connected = false;
    let (mut buf, mut reply) = ([0; MAX_DATAGRAM], [0; MAX_DATAGRAM]);
    for _ in 0..8 {
        while let Some((n, _)) = a.poll_transmit(now, &mut buf) {
            if let Some(n) = b.receive(now, at, &mut buf[..n], &mut reply, |_| {}) {
                a.receive(now, bt, &mut reply[..n], &mut buf, |e| {
                    connected |= matches!(e, Event::Connected { .. });
                });
            }
        }
    }
    assert!(connected);
    // Larger than one fragment, so it has to be queued with an expiry.
    let sent = a.send(now, id, 1, &[7; 3000], &mut buf).unwrap().0;
    assert_eq!(sent, Sent::Queued);
    assert!(a.poll_transmit(now, &mut buf).is_some());
}

/// Anyone can spoof UDP source port 0, and the kernel refuses to send there.
/// Failed sends must look like loss instead of ending the server's loop.
#[test]
fn a_destination_the_kernel_refuses_does_not_stop_the_driver() {
    let refused = "127.0.0.1:0".parse().unwrap();
    let any = "127.0.0.1:0".parse().unwrap();
    let raw = std::net::UdpSocket::bind(any).unwrap();
    // Others take it and drop it silently.
    let refuses = cfg!(any(target_os = "linux", target_os = "android"));
    assert!(!refuses || raw.send_to(b"x", refused).is_err());

    let config = || {
        Config::new(
            Identity::generate().unwrap(),
            vec![ChannelConfig::latest(1)],
        )
    };
    let peer = Identity::generate().unwrap().public();
    let mut server = velark_native::net::Socket::listen(any, config()).unwrap();
    let now = Instant::now();
    server.endpoint().connect(now, refused, peer).unwrap();
    server.poll(Duration::from_millis(1), |_| {}).unwrap();
}

#[test]
fn packets_from_port_zero_get_no_reply() {
    let now = Instant::now();
    let (c, s) = (Identity::generate().unwrap(), Identity::generate().unwrap());
    let mut a = Endpoint::new(now, Config::new(c.clone(), vec![])).unwrap();
    let mut b = Endpoint::new(now, Config::new(s.clone(), vec![]).allow(c.public())).unwrap();
    a.connect(now, "192.0.2.2:2".parse().unwrap(), s.public())
        .unwrap();
    let (mut init, mut out) = ([0; MAX_DATAGRAM], [0; MAX_DATAGRAM]);
    let (n, _) = a.poll_transmit(now, &mut init).unwrap();
    for (from, replies) in [("192.0.2.1:0", false), ("192.0.2.1:1", true)] {
        let reply = b.receive(now, from.parse().unwrap(), &mut init[..n], &mut out, |_| {});
        assert_eq!(reply.is_some(), replies);
    }
}

/// Some systems report a datagram longer than the buffer as an error. Anyone can send one.
#[test]
fn oversize_datagrams_do_not_stop_the_driver() {
    let any = "127.0.0.1:0".parse().unwrap();
    let config = Config::new(
        Identity::generate().unwrap(),
        vec![ChannelConfig::latest(1)],
    );
    let mut server = velark_native::net::Socket::listen(any, config).unwrap();
    let raw = std::net::UdpSocket::bind(any).unwrap();
    let to = server.local_addr().unwrap();
    for len in [MAX_DATAGRAM, MAX_DATAGRAM + 1, MAX_DATAGRAM + 2, 20_000] {
        // The system may refuse the largest one.
        let _ = raw.send_to(&vec![0x40; len], to);
        server.poll(Duration::from_millis(20), |_| {}).unwrap();
    }
}
