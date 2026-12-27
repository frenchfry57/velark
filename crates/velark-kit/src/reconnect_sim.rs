//! Lost sessions over the simulated network. A child of `rooms`, to play the applications
//! through what they are made of.
use super::*;
use crate::{
    calls::{CallError, MAX_CALL_BODY},
    event::Reason,
    hub::{Hub, Parts},
    sim::{Link, World},
    wire::Channel,
};
use std::{
    pin::pin,
    task::{Context, Waker},
    time::Duration,
};

const NAMES: [&str; 3] = ["a", "b", "c"];
const KEYS: u32 = 6;
/// The keys that the chaos changes. They come after the ballast, so that a snapshot sends
/// them in its last part, and they can change while it is on its way.
const FIRST_KEY: u32 = 1000;
/// Enough that a snapshot does not fit the window of parts that may be on the way.
const BALLAST: u32 = 150;

/// A room as the application of a client knows it.
#[derive(Debug)]
struct Known {
    name: &'static str,
    id: RoomId,
    era: u32,
    /// From before a lost session, and not yet joined again.
    old: bool,
    /// `Rejoined` came and `Resynced` did not yet.
    syncing: bool,
    /// Values were thrown away, so some may be told twice.
    deaf: bool,
    values: BTreeMap<u32, Vec<u8>>,
}

#[derive(Default)]
struct App {
    rooms: Vec<Known>,
    joining: Vec<(&'static str, Answer)>,
    calls: Vec<(u32, crate::calls::Answer)>,
    /// The latest session, and since when.
    server: Option<(PeerId, Instant)>,
    /// Too slow in this session.
    deaf: bool,
}

#[derive(Default)]
struct Seen {
    lost: usize,
    rejoined: usize,
    failed: usize,
    resynced: usize,
    removed: usize,
    overrun: usize,
    answered: usize,
    unknown: usize,
}

struct Game {
    w: World,
    apps: Vec<App>,
    /// The ids of the calls that reached the application of the server.
    ran: Vec<u32>,
    next_call: u32,
    /// The application of the server refuses one join in this many.
    refuses: u64,
    /// Room "a" is made large.
    ballast: bool,
    /// Numbers the values that the server sets, so that none ever returns, and when each
    /// was replaced.
    last_value: u32,
    replaced: BTreeMap<u32, Instant>,
    dice: u64,
    seen: Seen,
}

impl Game {
    fn new(seed: u64, clients: usize, link: Link, limits: Limits) -> Self {
        let mut w = World::new(seed, clients, Link::good());
        for (i, node) in w.nodes.iter_mut().enumerate() {
            let role = if i == 0 { Role::Server } else { Role::Client };
            node.hub = Hub::new(role, &limits);
        }
        for i in 1..=clients {
            w.dial(i);
        }
        let met = |w: &mut World| {
            w.nodes[0].events.len() >= clients && w.nodes[1..].iter().all(|n| !n.events.is_empty())
        };
        assert!(w.run(Duration::from_secs(30), met), "seed {seed}");
        w.link = link;
        Self {
            w,
            apps: (0..=clients).map(|_| App::default()).collect(),
            ran: vec![],
            next_call: 0,
            refuses: 0,
            ballast: false,
            last_value: 0,
            replaced: BTreeMap::new(),
            dice: seed.wrapping_mul(0x2545_f491_4f6c_dd1d) | 1,
            seen: Seen::default(),
        }
    }
    fn roll(&mut self, below: u64) -> u64 {
        self.dice ^= self.dice << 13;
        self.dice ^= self.dice >> 7;
        self.dice ^= self.dice << 17;
        (self.dice >> 8) % below
    }
    fn with<T>(&mut self, node: usize, f: impl FnOnce(&mut Parts, Instant, &mut Out) -> T) -> T {
        let now = self.w.now;
        self.w.nodes[node].hub.with(now, f)
    }

    // ---- what the applications do with what happens ----

    fn step(&mut self, time: Duration) {
        self.w.run(time, |_| false);
        self.serve();
        for i in 1..self.apps.len() {
            self.listen(i);
        }
    }
    fn run(&mut self, time: Duration) {
        let end = self.w.now + time;
        while self.w.now < end {
            self.step(Duration::from_millis(20));
        }
    }

    fn serve(&mut self) {
        for event in std::mem::take(&mut self.w.nodes[0].events) {
            match event {
                Event::JoinRequest(ask) => {
                    let (peer, serial) = (ask.0.peer, ask.0.serial);
                    let refuse = self.refuses > 0 && self.roll(self.refuses) == 0;
                    // It may be gone, and a room may be full of ghosts.
                    let ballast = self.ballast && ask.room() == "a";
                    let accepted = self.with(0, |p, _, out| match refuse {
                        true => p.rooms.refuse(peer, serial, 9, out).map(|()| None),
                        false => p.rooms.accept(peer, serial, out).map(Some),
                    });
                    // In a step of its own, after the room has its state. Setting what is
                    // there already changes nothing.
                    if let Ok(Some(room)) = accepted
                        && ballast
                    {
                        self.with(0, |p, _, _| {
                            for key in 0..BALLAST {
                                p.state.set(room, key, &[7; 1000]).unwrap();
                            }
                        });
                    }
                }
                Event::Call(mut call) => {
                    self.ran
                        .push(u32::from_be_bytes(call.body().try_into().unwrap()));
                    // Answer as an application would, and be the task of the node.
                    let (handle, mut commands) = Handle::new();
                    call.attach(&handle);
                    let answer = pin!(call.answer(b"done"));
                    let _ = answer.poll(&mut Context::from_waker(Waker::noop()));
                    if let Ok(command) = commands.try_recv() {
                        command(&mut self.w.nodes[0].hub);
                    }
                }
                _ => {}
            }
        }
    }

    fn listen(&mut self, i: usize) {
        let app = &mut self.apps[i];
        // Answers first. What happened to the room comes after it.
        let mut waiting = vec![];
        for (name, mut answer) in std::mem::take(&mut app.joining) {
            match answer.try_recv() {
                Ok(Ok(grant)) => app.rooms.push(Known {
                    name,
                    id: grant.room,
                    era: grant.era,
                    old: false,
                    syncing: false,
                    deaf: app.deaf,
                    values: BTreeMap::new(),
                }),
                Ok(Err(_)) => {}
                Err(_) => waiting.push((name, answer)),
            }
        }
        app.joining = waiting;
        let mut calls = vec![];
        for (id, mut answer) in std::mem::take(&mut app.calls) {
            match answer.try_recv() {
                Ok(Ok(_)) => {
                    assert!(self.ran.contains(&id), "answered without running");
                    self.seen.answered += 1;
                }
                Ok(Err(CallError::Unknown)) => self.seen.unknown += 1,
                Ok(Err(CallError::NotRun)) => assert!(!self.ran.contains(&id)),
                Ok(Err(other)) => panic!("{other:?}"),
                Err(_) => calls.push((id, answer)),
            }
        }
        app.calls = calls;

        let mut current_again = vec![];
        for event in std::mem::take(&mut self.w.nodes[i].events) {
            let current = |rooms: &[Known], id| rooms.iter().position(|r| !r.old && r.id == id);
            let old = |rooms: &[Known], was| {
                let mut all = rooms.iter();
                all.position(|r| r.old && number(r.id, r.era) == was)
            };
            match event {
                Event::State { room, key, value } => {
                    let room = room.id();
                    let at = current(&app.rooms, room).expect("state of an unknown room");
                    let deaf = app.rooms[at].deaf;
                    let values = &mut app.rooms[at].values;
                    let before = match &value {
                        Some(v) => values.insert(key, v.clone()),
                        None => values.remove(&key),
                    };
                    assert!(deaf || before != value, "said what was known already");
                }
                Event::Rejoined { room, was } => {
                    let at = old(&app.rooms, was).expect("rejoined an unknown room");
                    let known = &mut app.rooms[at];
                    (known.id, known.era) = (room.id(), room.handle.era());
                    (known.old, known.syncing) = (false, true);
                    self.seen.rejoined += 1;
                }
                Event::RejoinFailed { was, .. } => {
                    let at = old(&app.rooms, was).expect("failed an unknown room");
                    app.rooms.remove(at);
                    self.seen.failed += 1;
                }
                Event::Resynced { room } => {
                    let room = room.id();
                    let at = current(&app.rooms, room).expect("resynced an unknown room");
                    assert!(std::mem::take(&mut app.rooms[at].syncing));
                    app.rooms[at].deaf = false;
                    current_again.push(room);
                    self.seen.resynced += 1;
                }
                Event::Removed { room, .. } => {
                    let at = current(&app.rooms, room.id()).expect("removed from unknown");
                    app.rooms.remove(at);
                    self.seen.removed += 1;
                }
                Event::Connected { peer, .. } => app.server = Some((peer, self.w.now)),
                Event::Disconnected { reason, .. } => {
                    assert!(matches!(reason, Reason::Lost | Reason::Slow), "{reason:?}");
                    app.deaf = false;
                    app.rooms.iter_mut().for_each(|r| r.old = true);
                    self.seen.lost += 1;
                }
                _ => {}
            }
        }
        for room in current_again {
            self.check_told(i, room);
        }
    }

    /// At `Resynced` the application has been told of all that `get` shows and of all that
    /// is gone, and nothing of it is older than the session.
    fn check_told(&mut self, i: usize, room: RoomId) {
        let app = &self.apps[i];
        let Some(known) = app.rooms.iter().find(|r| !r.old && r.id == room) else {
            return;
        };
        let (told, since) = (known.values.clone(), app.server.map(|s| s.1));
        let held: BTreeMap<u32, Vec<u8>> = self.with(i, |p, _, _| {
            (0..BALLAST)
                .chain(FIRST_KEY..FIRST_KEY + KEYS)
                .chain(0..KEYS)
                .filter_map(|key| Some((key, p.state.get(room, key)?.to_vec())))
                .collect()
        });
        assert_eq!(told, held, "client {i} was not told all");
        for (key, value) in held {
            // Those of the chaos.
            if value.len() != 300 {
                continue;
            }
            let number = u32::from_be_bytes(value[..4].try_into().unwrap());
            if let (Some(&replaced), Some(since)) = (self.replaced.get(&number), since) {
                assert!(
                    replaced >= since,
                    "client {i} key {key}: a value from before"
                );
            }
        }
    }

    /// The application of a client stops taking events, so much that they are thrown away
    /// and the server has to go, as `Node` does it.
    fn fall_behind(&mut self, i: usize, time: Duration) {
        self.w.run(time, |_| false);
        self.serve();
        let Some((peer, _)) = self.apps[i].server else {
            return;
        };
        let events = &mut self.w.nodes[i].events;
        let before = events.len();
        events.retain(crate::node::outlives_overrun);
        if events.len() == before {
            return;
        }
        self.w.nodes[i].hub.overrun(peer);
        self.apps[i].deaf = true;
        self.apps[i].rooms.iter_mut().for_each(|r| r.deaf = true);
        self.seen.overrun += 1;
    }

    // ---- what the applications do by themselves ----

    fn join(&mut self, i: usize, name: &'static str) {
        let app = &self.apps[i];
        if app.joining.iter().any(|(n, _)| *n == name) {
            return;
        }
        let known = app.rooms.iter().find(|r| r.name == name).map(|r| r.old);
        let asked = self.with(i, |p, _, out| p.rooms.join(name.into(), b"key", out));
        match (known, asked) {
            (None, Ok(answer)) => self.apps[i].joining.push((name, answer)),
            // Cancelled joins count until the server has answered them.
            (None, Err(JoinError::Disconnected | JoinError::Full)) => {}
            // In it, or joining it again.
            (Some(_), Err(JoinError::AlreadyJoined)) => {}
            (known, asked) => panic!("{name}: {known:?} {:?}", asked.err()),
        }
    }
    fn leave(&mut self, i: usize, at: usize) {
        let room = self.apps[i].rooms.remove(at);
        let done = self.with(i, |p, _, out| p.rooms.leave_of(room.id, room.era, out));
        assert_eq!(done, Ok(()), "{room:?}");
    }
    fn call(&mut self, i: usize) {
        self.next_call += 1;
        let id = self.next_call;
        let body = id.to_be_bytes();
        assert!(body.len() <= MAX_CALL_BODY);
        let started = self.with(i, |p, now, out| {
            let deadline = now + Duration::from_secs(3);
            p.calls.start(now, None, 1, &body, deadline, out)
        });
        match started {
            Ok(answer) => self.apps[i].calls.push((id, answer)),
            Err(e) => assert_eq!(e, CallError::NotConnected),
        }
    }
    fn server_rooms(&mut self) -> Vec<(RoomId, Vec<MemberId>)> {
        self.with(0, |p, _, _| {
            (p.rooms.server.rooms.iter())
                .map(|(&id, room)| (id, room.members.keys().copied().collect()))
                .collect()
        })
    }
    fn set(&mut self, room: RoomId, key: u32, remove: bool) {
        self.last_value += 1;
        let mut value = vec![0; 300];
        value[..4].copy_from_slice(&self.last_value.to_be_bytes());
        let old = self.with(0, |p, _, _| {
            let old = p.state.get(room, key).map(<[u8]>::to_vec);
            let _ = match remove {
                true => p.state.remove(room, key),
                false => p.state.set(room, key, &value),
            };
            old
        });
        if let Some(old) = old {
            let number = u32::from_be_bytes(old[..4].try_into().unwrap());
            self.replaced.insert(number, self.w.now);
        }
    }
    fn chaos(&mut self) {
        let clients = self.apps.len() - 1;
        let i = 1 + self.roll(clients as u64) as usize;
        let name = NAMES[self.roll(3) as usize];
        let rooms = self.apps[i].rooms.len() as u64;
        match self.roll(100) {
            0..25 => self.join(i, name),
            25..30 if rooms > 0 => {
                let at = self.roll(rooms) as usize;
                self.leave(i, at);
            }
            // Cancel a join that has no answer yet.
            30..33 => {
                self.listen(i);
                self.apps[i].joining.pop();
            }
            33..55 => self.call(i),
            55..80 => {
                let rooms = self.server_rooms();
                if !rooms.is_empty() {
                    let room = rooms[self.roll(rooms.len() as u64) as usize].0;
                    let key = FIRST_KEY + self.roll(KEYS.into()) as u32;
                    let remove = self.roll(5) == 0;
                    self.set(room, key, remove);
                }
            }
            80..83 => {
                let rooms = self.server_rooms();
                if !rooms.is_empty() {
                    let (room, members) = &rooms[self.roll(rooms.len() as u64) as usize];
                    let member = members[self.roll(members.len() as u64) as usize];
                    let room = *room;
                    let _ = self.with(0, |p, _, out| p.rooms.kick(room, member, 3, out));
                }
            }
            83..86 => self.w.lose(i),
            87..91 => {
                let time = Duration::from_millis(100 + self.roll(400));
                self.fall_behind(i, time);
            }
            86 if self.roll(8) == 0 => self.w.restart_server(&Limits::default()),
            _ => {}
        }
    }

    /// Both ends and the applications agree, and nothing is left over.
    fn check(&mut self, seed: u64) {
        let mut members: BTreeMap<RoomId, BTreeSet<MemberId>> = BTreeMap::new();
        for i in 1..self.apps.len() {
            let app = &self.apps[i];
            assert!(self.w.nodes[i].stopped.is_none(), "seed {seed}");
            assert!(
                app.joining.is_empty() && app.calls.is_empty(),
                "seed {seed}"
            );
            let mut known: Vec<_> = app.rooms.iter().map(|r| (r.id, r.name)).collect();
            known.sort();
            for r in &app.rooms {
                assert!(!r.old && !r.syncing, "seed {seed} client {i}: {}", r.name);
            }
            let (there, me, rejoins) = self.with(i, |p, _, _| {
                let c = &p.rooms.client;
                let there: Vec<_> = (c.rooms.iter())
                    .map(|(&id, j)| (id, j.name.clone()))
                    .collect();
                let me: Vec<_> = c.rooms.iter().map(|(&id, j)| (id, j.me)).collect();
                (there, me, c.rejoin.len() + p.state.parked())
            });
            let there: Vec<_> = there.iter().map(|(id, n)| (*id, n.as_str())).collect();
            assert_eq!(there, known, "seed {seed} client {i}");
            assert_eq!(rejoins, 0, "seed {seed} client {i}");
            for (id, me) in me {
                members.entry(id).or_default().insert(me);
            }
            for at in 0..self.apps[i].rooms.len() {
                let (id, name) = (self.apps[i].rooms[at].id, self.apps[i].rooms[at].name);
                let server_name = self.with(0, |p, _, _| p.rooms.server.rooms[&id].name.clone());
                assert_eq!(server_name, name, "seed {seed}");
                for key in (0..KEYS).chain(FIRST_KEY..FIRST_KEY + KEYS) {
                    let get = |p: &mut Parts| p.state.get(id, key).map(<[u8]>::to_vec);
                    let server = self.with(0, |p, _, _| get(p));
                    let client = self.with(i, |p, _, _| get(p));
                    let app = self.apps[i].rooms[at].values.get(&key).cloned();
                    assert_eq!(client, server, "seed {seed} client {i} {name} {key}");
                    assert_eq!(app, server, "seed {seed} client {i} {name} {key}");
                }
            }
        }
        // No ghosts, and nobody missing.
        let server: BTreeMap<_, BTreeSet<_>> = (self.server_rooms().into_iter())
            .map(|(id, m)| (id, m.into_iter().collect()))
            .collect();
        assert_eq!(server, members, "seed {seed}");
        let once: BTreeSet<_> = self.ran.iter().collect();
        assert_eq!(once.len(), self.ran.len(), "seed {seed}: a call ran twice");
    }
}

#[test]
fn sessions_that_drop_at_random_leave_everyone_agreeing() {
    let mut total = Seen::default();
    for seed in crate::sim::seeds(15) {
        let mut g = Game::new(seed, 3, Link::bad(20), Limits::default());
        g.refuses = 12;
        g.ballast = true;
        for _ in 0..400 {
            g.chaos();
            let ms = 1 + g.roll(150);
            g.step(Duration::from_millis(ms));
        }
        // Long enough for ghosts to time out and for the longest delay.
        g.run(Duration::from_secs(90));
        g.check(seed);
        total.lost += g.seen.lost;
        total.rejoined += g.seen.rejoined;
        total.failed += g.seen.failed;
        total.resynced += g.seen.resynced;
        total.removed += g.seen.removed;
        total.overrun += g.seen.overrun;
        total.answered += g.seen.answered;
        total.unknown += g.seen.unknown;
    }
    let s = total;
    let all = [
        s.lost, s.rejoined, s.failed, s.resynced, s.removed, s.overrun,
    ];
    // The least of them, `failed`, is about 15 and differs from run to run, as keys do.
    assert!(all.iter().all(|&n| n > 2), "{all:?}");
    // Most are lost 10 to 30 at once, in few of the seeds or in none.
    assert!(s.answered > 100 && s.unknown > 5);
}

/// One client in one room "a" that holds `values`.
fn settled(limits: Limits, values: &[(u32, u8)]) -> (Game, RoomId) {
    let mut g = Game::new(3, 1, Link::good(), limits);
    g.join(1, "a");
    g.run(Duration::from_secs(1));
    let id = g.apps[1].rooms[0].id;
    for &(key, v) in values {
        g.with(0, |p, _, _| p.state.set(id, key, &[v])).unwrap();
    }
    g.run(Duration::from_secs(1));
    (g, id)
}

fn events_of(g: &mut Game, most: Duration, until: impl Fn(&Event) -> bool) -> Vec<Event> {
    let found = g.w.run(most, |w| w.nodes[1].events.iter().any(&until));
    assert!(found, "{:?}", g.w.nodes[1].events);
    std::mem::take(&mut g.w.nodes[1].events)
}

#[test]
fn a_minute_without_a_network_ends_in_resynced_with_only_the_differences() {
    let (mut g, _) = settled(Limits::default(), &[(1, 1), (2, 2), (3, 3)]);
    g.call(1);
    g.run(Duration::from_millis(30));
    g.w.link.loss = 100;
    g.call(1);
    g.run(Duration::from_secs(60));
    assert_eq!(g.seen.unknown, 1);
    assert!(g.apps[1].rooms[0].old && g.apps[1].calls.is_empty());
    let during = g.with(1, |p, _, _| {
        p.rooms.join("a".into(), b"", &mut Out::default()).err()
    });
    assert_eq!(during, Some(JoinError::AlreadyJoined));
    // The server has dropped the room with its last member by now.
    g.w.link.loss = 0;
    g.join(1, "b");
    events_of(&mut g, Duration::from_secs(30), |e| {
        matches!(e, Event::JoinRequest(_) | Event::Connected { .. })
    });
    g.run(Duration::from_secs(5));
    assert_eq!((g.seen.rejoined, g.seen.resynced), (1, 1));
    assert_eq!(g.ran.len(), 1, "nothing is sent again");
    let now = g.apps[1].rooms.iter().find(|r| r.name == "a").unwrap();
    assert!(now.values.is_empty(), "a new room has none of the old keys");
    assert!(g.with(1, |p, _, _| p.rooms.stale(RoomId(1), 0)));
    g.check(3);
}

#[test]
fn a_server_that_never_heard_of_the_session_is_joined_again() {
    let (mut g, _) = settled(Limits::default(), &[(1, 1), (2, 2), (3, 3)]);
    g.w.restart_server(&Limits::default());
    // Somebody else is there first and has set up the room anew.
    events_of(&mut g, Duration::from_secs(60), |e| {
        matches!(
            e,
            Event::Disconnected {
                reason: Reason::Lost,
                ..
            }
        )
    });
    assert!(g.w.run(Duration::from_secs(30), |w| {
        w.nodes[0]
            .events
            .iter()
            .any(|e| matches!(e, Event::JoinRequest(_)))
    }));
    g.serve();
    let new = g.server_rooms()[0].0;
    g.with(0, |p, _, _| p.state.set(new, 1, &[1])).unwrap();
    g.with(0, |p, _, _| p.state.set(new, 2, &[9])).unwrap();
    let said = events_of(&mut g, Duration::from_secs(30), |e| {
        matches!(e, Event::Resynced { .. })
    });
    let state = |e: &Event| match e {
        Event::State { key, value, .. } => Some((*key, value.clone())),
        _ => None,
    };
    let mut heard: Vec<_> = said.iter().filter_map(state).collect();
    heard.sort();
    // Key 1 is as it was, so nothing is said about it.
    assert_eq!(heard, [(2, Some(vec![9])), (3, None)]);
    let first = |e: &Event| matches!(e, Event::Rejoined { .. } | Event::State { .. });
    assert!(matches!(
        said.iter().find(|e| first(e)),
        Some(Event::Rejoined { .. })
    ));
    assert!(matches!(said.last(), Some(Event::Resynced { .. })));
}

#[test]
fn a_refused_rejoin_forgets_the_room() {
    let (mut g, id) = settled(Limits::default(), &[(1, 1)]);
    g.refuses = 1;
    g.w.lose(1);
    g.w.lose(0);
    g.run(Duration::from_secs(5));
    assert!(g.apps[1].rooms.is_empty());
    assert_eq!((g.seen.failed, g.seen.rejoined), (1, 0), "{id:?}");
    let kept = g.with(1, |p, _, _| p.rooms.client.rejoin.len() + p.state.parked());
    assert_eq!(kept, 0);
}

#[test]
fn a_deliberate_end_is_not_dialed_again() {
    let (mut g, _) = settled(Limits::default(), &[(1, 1)]);
    let peer = g.with(0, |p, _, _| *p.rooms.server.peers.keys().next().unwrap());
    g.w.nodes[0].hub.disconnect(peer, 5);
    g.w.nodes[0].events.clear();
    g.w.run(Duration::from_secs(60), |_| false);
    assert_eq!(g.w.nodes[1].stopped, Some(Reason::Remote(5)));
    assert!(
        g.w.nodes[0]
            .events
            .iter()
            .all(|e| !matches!(e, Event::Connected { .. }))
    );
    assert_eq!(g.w.nodes[1].hub.sessions(), 0);
    let kept = g.with(1, |p, _, _| p.rooms.client.rejoin.len() + p.state.parked());
    assert_eq!(kept, 0);
}

#[test]
fn a_server_of_another_version_is_given_up_at_once() {
    let (mut g, _) = settled(Limits::default(), &[]);
    g.w.restart_server(&Limits::default());
    g.w.nodes[0].hub.speak(0);
    g.w.lose(1);
    g.w.run(Duration::from_secs(5), |_| false);
    assert_eq!(g.w.nodes[1].stopped, Some(Reason::Version));
}

#[test]
fn it_gives_up_after_the_limit_and_frees_what_it_kept() {
    let limits = Limits {
        reconnect: Duration::from_secs(40),
        ..Limits::default()
    };
    let (mut g, _) = settled(limits, &[(1, 1)]);
    g.w.link.loss = 100;
    let start = g.w.now;
    assert!(g.w.run(Duration::from_secs(300), |w| w.nodes[1].stopped.is_some()));
    // The silence of the engine first, then the limit.
    let took = g.w.now - start;
    assert!((50..60).contains(&took.as_secs()), "{took:?}");
    assert_eq!(g.w.nodes[1].stopped, Some(Reason::Lost));
    let kept = g.with(1, |p, _, _| p.rooms.client.rejoin.len() + p.state.parked());
    assert_eq!(kept, 0);
}

#[test]
fn a_server_that_keeps_dropping_the_session_is_not_hammered() {
    let (mut g, _) = settled(Limits::default(), &[]);
    let end = g.w.now + Duration::from_secs(600);
    let mut sessions = 0;
    g.w.lose(1);
    while g.w.now < end {
        let up = |w: &mut World| {
            (w.nodes[1].events.iter()).any(|e| matches!(e, Event::Connected { .. }))
        };
        if g.w.run(end - g.w.now, up) {
            sessions += 1;
            g.w.nodes[1].events.clear();
            g.w.lose(1);
        }
    }
    // Ten minutes at about 15 s apart.
    assert!((30..60).contains(&sessions), "{sessions}");
}

#[test]
fn leaving_before_rejoined_was_seen_leaves() {
    let (mut g, id) = settled(Limits::default(), &[(1, 1)]);
    let era = g.apps[1].rooms[0].era;
    g.w.lose(1);
    g.w.lose(0);
    // The application has taken the `Disconnected`, and nothing after it.
    events_of(&mut g, Duration::from_secs(5), |e| {
        matches!(e, Event::Disconnected { .. })
    });
    assert!(g.w.run(Duration::from_secs(30), |w| {
        w.nodes[0]
            .events
            .iter()
            .any(|e| matches!(e, Event::JoinRequest(_)))
    }));
    g.serve();
    g.w.run(Duration::from_secs(1), |_| false);
    // `Room::leave` of the only handle there is, the one from before the loss.
    let left = g.with(1, |p, _, out| {
        assert!(p.rooms.stale(id, era));
        p.rooms.leave_of(id, era, out)
    });
    g.w.run(Duration::from_secs(1), |_| false);
    let members: usize = g.server_rooms().iter().map(|r| r.1.len()).sum();
    assert_eq!((left, members), (Ok(()), 0));
}

#[test]
fn resynced_means_the_old_values_are_gone() {
    const LAST: u32 = 299;
    let mut g = Game::new(3, 2, Link::good(), Limits::default());
    g.join(1, "a");
    g.join(2, "a");
    g.run(Duration::from_secs(1));
    let id = g.apps[1].rooms[0].id;
    for key in 0..=LAST {
        g.with(0, |p, _, _| p.state.set(id, key, &[1; 1000]))
            .unwrap();
    }
    g.run(Duration::from_secs(3));
    assert_eq!(g.apps[1].rooms[0].values.len(), 300);
    g.w.lose(1);
    // Changed while the client is away.
    g.with(0, |p, _, _| p.state.set(id, LAST, &[2; 1000]))
        .unwrap();
    let mut round = 2u8;
    for _ in 0..3000 {
        g.w.run(Duration::from_millis(10), |_| false);
        g.serve();
        // And goes on changing, as a position would.
        round = round % 200 + 3;
        g.with(0, |p, _, _| p.state.set(id, LAST, &[round; 1000]))
            .unwrap();
        let events = std::mem::take(&mut g.w.nodes[1].events);
        if events.iter().any(|e| matches!(e, Event::Resynced { .. })) {
            let held = g.with(1, |p, _, _| p.state.get(id, LAST).map(|v| v[0]));
            assert_ne!(
                held,
                Some(1),
                "resynced, with the value from before the loss"
            );
            return;
        }
    }
    panic!("never resynced");
}

#[test]
fn a_lost_session_says_whether_the_client_will_dial_again() {
    fn check(end: fn(&mut Game), reconnect: u64, reason: Reason, again: bool) {
        let limits = Limits {
            reconnect: Duration::from_secs(reconnect),
            ..Limits::default()
        };
        let (mut g, _) = settled(limits, &[]);
        g.w.nodes[0].events.clear();
        g.w.nodes[1].events.clear();
        end(&mut g);
        g.w.run(Duration::from_secs(60), |_| false);
        let said = |node: usize| {
            (g.w.nodes[node].events.iter()).find_map(|e| match e {
                Event::Disconnected {
                    reason,
                    reconnecting,
                    ..
                } => Some((*reason, *reconnecting)),
                _ => None,
            })
        };
        assert_eq!(said(1), Some((reason, again)));
        assert!(said(0).is_none_or(|(_, again)| !again));
        // And it does what it said.
        let back = (g.w.nodes[1].events.iter()).any(|e| matches!(e, Event::Connected { .. }));
        assert_eq!(back, again, "{reason:?}");
    }
    fn first(g: &mut Game) -> PeerId {
        g.with(0, |p, _, _| *p.rooms.server.peers.keys().next().unwrap())
    }
    let lose: fn(&mut Game) = |g| g.w.lose(1);
    check(lose, 300, Reason::Lost, true);
    check(lose, 0, Reason::Lost, false);
    let kick: fn(&mut Game) = |g| {
        let peer = first(g);
        g.w.nodes[0].hub.disconnect(peer, 5);
    };
    check(kick, 300, Reason::Remote(5), false);
    let nonsense: fn(&mut Game) = |g| g.w.nodes[1].hub.inject(Channel::Control, &[2]);
    check(nonsense, 300, Reason::Violation, false);
    let stop: fn(&mut Game) = |g| g.w.nodes[0].hub.disconnect_all();
    check(stop, 300, Reason::Shutdown, true);
    let leave: fn(&mut Game) = |g| g.w.nodes[1].hub.disconnect_all();
    check(leave, 300, Reason::Local, false);
}

/// One of before takes the code for a stopping server for a violation.
#[test]
fn a_client_that_cannot_dial_again_is_not_told_that_the_server_stops() {
    for (old, reason) in [(true, Reason::Remote(0)), (false, Reason::Shutdown)] {
        let mut g = Game::new(3, 1, Link::good(), Limits::default());
        if old {
            g.w.nodes[1].hub.without_features();
            g.w.lose(1);
            g.w.lose(0);
            g.run(Duration::from_secs(5));
        }
        g.w.nodes[1].events.clear();
        g.w.nodes[0].hub.disconnect_all();
        let said = events_of(&mut g, Duration::from_secs(5), |e| {
            matches!(e, Event::Disconnected { .. })
        });
        assert!(
            said.iter()
                .any(|e| matches!(e, Event::Disconnected { reason: r, .. } if *r == reason)),
            "{said:?}"
        );
    }
}
