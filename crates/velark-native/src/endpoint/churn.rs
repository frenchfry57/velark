//! One server through thousands of sessions that come, talk, move, vanish and leave, on a
//! lossy network in simulated time. Afterwards nothing of them may be left.
use super::*;
use crate::sim::net::Rng;
use std::collections::BTreeMap;

const SLOTS: usize = 40;
const SESSIONS: usize = 2000;
const TICK: time::Duration = time::Duration::from_millis(20);
const LOSS: f64 = 10.0;

struct Client {
    end: Endpoint,
    key: usize,
    addr: SocketAddr,
    id: ConnId,
    /// Ticks until it leaves.
    left: u32,
}
/// Datagrams under way, by arrival tick and order: whether to the server, the address of
/// the client side, and the bytes.
type Wire = BTreeMap<(u64, u64), (bool, SocketAddr, Vec<u8>)>;

#[derive(Default)]
struct World {
    rng: Option<Rng>,
    wire: Wire,
    tick: u64,
    order: u64,
    /// Sessions that the server reported and has not reported closed.
    open: HashSet<ConnId>,
    opened: usize,
    reasons: HashMap<String, usize>,
    moves: usize,
}
impl World {
    fn rng(&mut self) -> &mut Rng {
        self.rng.get_or_insert(Rng(17))
    }
    fn below(&mut self, n: u64) -> u64 {
        (self.rng().next() >> 8) % n
    }
    fn launch(&mut self, to_server: bool, addr: SocketAddr, data: &[u8]) {
        if self.rng().chance(LOSS) {
            return;
        }
        let at = self.tick + 1 + self.below(3);
        self.order += 1;
        self.wire
            .insert((at, self.order), (to_server, addr, data.to_vec()));
    }
    fn event(&mut self, e: Event<'_>) {
        match e {
            Event::Connected { conn, .. } => {
                assert!(self.open.insert(conn), "connected twice");
                self.opened += 1;
            }
            Event::Closed { conn, reason } => {
                assert!(self.open.remove(&conn), "closed unannounced: {reason:?}");
                *self.reasons.entry(format!("{reason:?}")).or_default() += 1;
            }
            Event::Message { conn, .. } => assert!(self.open.contains(&conn)),
        }
    }
    fn drain_server(&mut self, server: &mut Endpoint, now: time::Instant) {
        let mut out = [0; MAX_DATAGRAM];
        while let Some((n, to)) = server.poll_transmit(now, &mut out) {
            self.launch(false, to, &out[..n]);
        }
    }
    fn drain_client(&mut self, c: &mut Client, now: time::Instant) {
        let mut out = [0; MAX_DATAGRAM];
        while let Some((n, _)) = c.end.poll_transmit(now, &mut out) {
            self.launch(true, c.addr, &out[..n]);
        }
    }
    fn send(&mut self, c: &mut Client, now: time::Instant) {
        let mut out = [0; MAX_DATAGRAM];
        let (channel, len) = (1 + self.below(2) as u8, self.below(2000) as usize);
        match c.end.send(now, c.id, channel, &[7; 2000][..len], &mut out) {
            Ok((Sent::Datagram(n), _)) => self.launch(true, c.addr, &out[..n]),
            _ => self.drain_client(c, now),
        }
    }
    fn address(&mut self) -> SocketAddr {
        let host = 1 + self.below(30) as u8;
        (
            [10, 0, self.below(3) as u8, host],
            1 + self.below(60_000) as u16,
        )
            .into()
    }
}

#[test]
fn thousands_of_sessions_leave_nothing_behind() {
    let start = time::Instant::now();
    let channels = vec![
        ChannelConfig::reliable(1).early(true),
        ChannelConfig::latest(2),
    ];
    let identity = Identity::generate().unwrap();
    let key = identity.public();
    let keys: Vec<_> = (0..30).map(|_| Identity::generate().unwrap()).collect();
    let mut config = Config::new(identity, channels.clone());
    config.allowed_peers = keys.iter().map(Identity::public).collect();
    config.max_sessions = 160;
    config.max_half_open = 24;
    config.max_sessions_per_peer = 2;
    config.handshakes_per_second = 200;
    config.quick_handshakes_per_second = 40;
    config.idle_timeout = time::Duration::from_secs(2);
    config.keepalive = Some(time::Duration::from_millis(500));
    let mut server = Endpoint::new(start, config).unwrap();
    let mut client_config: Vec<_> = keys
        .into_iter()
        .map(|k| Config::new(k, channels.clone()))
        .collect();
    for c in &mut client_config {
        c.idle_timeout = time::Duration::from_secs(2);
    }

    let mut world = World::default();
    let mut tokens: Vec<Option<ResumeToken>> = vec![None; client_config.len()];
    let mut clients: Vec<Option<Client>> = (0..SLOTS).map(|_| None).collect();
    let mut recorded: Vec<Vec<u8>> = vec![];
    let mut now = start;
    let mut migrated = false;
    let mut reply = [0; MAX_DATAGRAM];
    while world.opened < SESSIONS {
        world.tick += 1;
        assert!(world.tick < 20_000, "stuck at {} sessions", world.opened);
        now += TICK;
        for slot in &mut clients {
            if slot.is_none() {
                if world.below(4) > 0 {
                    continue;
                }
                let key_at = world.below(client_config.len() as u64) as usize;
                let addr = world.address();
                let mut end = Endpoint::new(now, client_config[key_at].clone()).unwrap();
                let id = match world.below(3) {
                    0 => end.connect(now, addr, key).unwrap(),
                    1 => end
                        .connect_early(now, addr, key, tokens[key_at], None)
                        .unwrap(),
                    _ => end
                        .connect_early(now, addr, key, tokens[key_at], Some((1, b"early")))
                        .unwrap(),
                };
                let left = 2 + world.below(60) as u32;
                let mut c = Client {
                    end,
                    key: key_at,
                    addr,
                    id,
                    left,
                };
                let mut out = [0; MAX_DATAGRAM];
                while let Some((n, _)) = c.end.poll_transmit(now, &mut out) {
                    if recorded.len() < 64 {
                        recorded.push(out[..n].to_vec());
                    } else if world.below(8) == 0 {
                        recorded[world.below(64) as usize] = out[..n].to_vec();
                    }
                    world.launch(true, c.addr, &out[..n]);
                }
                *slot = Some(c);
                continue;
            }
            let Some(c) = slot else {
                continue;
            };
            c.left -= 1;
            c.end.on_timeout(now, |_| {});
            if let Some(token) = c.end.resume_token(c.id) {
                tokens[c.key] = Some(token);
            }
            if world.below(3) == 0 {
                world.send(c, now);
            }
            if world.below(40) == 0 {
                c.addr = world.address();
                c.end.path_changed(now, c.id);
                world.moves += 1;
            }
            world.drain_client(c, now);
            if c.left == 0 {
                match world.below(4) {
                    // Gone without a word.
                    0 | 1 => {}
                    2 => {
                        c.end.close(c.id, 1);
                        world.drain_client(c, now);
                    }
                    // The server says goodbye first.
                    _ => {
                        let any = world.below(world.open.len().max(1) as u64) as usize;
                        if let Some(&conn) = world.open.iter().min_by_key(|c| c.0 ^ any as u32) {
                            server.close(conn, 2);
                        }
                    }
                }
                *slot = None;
            }
        }
        // Old handshakes replayed from addresses that never answer.
        if !recorded.is_empty() && world.below(3) == 0 {
            let copy = recorded[world.below(recorded.len() as u64) as usize].clone();
            let from = world.address();
            world.launch(true, from, &copy);
        }
        while world
            .wire
            .first_key_value()
            .is_some_and(|((at, _), _)| *at <= world.tick)
        {
            let (_, (to_server, addr, mut data)) = world.wire.pop_first().unwrap();
            if to_server {
                if let Some(n) =
                    server.receive(now, addr, &mut data, &mut reply, |e| world.event(e))
                {
                    world.launch(false, addr, &reply[..n]);
                }
                world.drain_server(&mut server, now);
            } else if let Some(c) = clients.iter_mut().flatten().find(|c| c.addr == addr) {
                let server_addr = c.end.address(c.id).unwrap_or(addr);
                c.end
                    .receive(now, server_addr, &mut data, &mut reply, |_| {});
                world.drain_client(c, now);
            }
        }
        server.on_timeout(now, |e| world.event(e));
        world.drain_server(&mut server, now);
        migrated = migrated
            || (world.open.iter()).any(|c| server.stats(*c).is_some_and(|s| s.migrations > 0));
        assert!(server.attempts.len() <= 24 && server.sessions() <= 160);
    }
    // Everyone vanishes at once.
    drop(clients);
    for _ in 0..1000 {
        now += TICK;
        server.on_timeout(now, |e| world.event(e));
        world.drain_server(&mut server, now);
    }
    eprintln!(
        "{} sessions, {} moves, {:?}",
        world.opened, world.moves, world.reasons
    );
    // Every way for a session to move and to end happened.
    assert!(migrated);
    for reason in ["Idle", "Local", "Peer(1)", "Superseded", "HandshakeTimeout"] {
        assert!(world.reasons.contains_key(reason), "{reason}");
    }
    assert!(world.open.is_empty(), "{:?}", world.open);
    assert_eq!(server.sessions(), 0);
    assert!(server.entries.iter().all(Option::is_none));
    assert_eq!(server.free.len(), server.entries.len());
    assert_eq!(server.due.len(), server.entries.len());
    assert!(server.entries.len() <= 160);
    assert!(server.attempts.is_empty());
    assert!(server.active.is_empty() && server.closed.is_empty());
    assert_eq!(server.next_timeout(), None);

    // Used tokens, delivered dials and handshake credit are forgotten lazily, when the next
    // handshake asks for room. Do what it would do, once all of them have expired.
    assert!(server.decided.len() > 0 && server.tokens.spent.len() > 0);
    let later = server.clock.read(now + time::Duration::from_secs(2 * 3600));
    server.decided.room(later);
    server.tokens.spent.room(later);
    server.forget_hosts(later);
    assert_eq!(server.decided.len(), 0);
    assert_eq!(server.tokens.spent.len(), 0);
}
