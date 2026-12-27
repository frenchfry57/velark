//! One client uses everything that the kit has, and what it sends is altered on the way out,
//! as a hostile client would do. Made from real messages, these get much further than random
//! ones. The server and the other clients must not suffer from it: they keep their sessions,
//! and all that they send to each other arrives as it was.
//!
//! `cargo test -p velark-kit --lib tamper` runs a short round. `SEED_TIMES` and `SEED_FROM`
//! search further.
use super::*;
use crate::{
    Room, StreamKind, calls,
    handle::{Command, Handle},
    part::{MemberId, PeerId},
    pipes, rooms,
};
use std::{
    cell::RefCell,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, Waker},
};
use tokio::sync::mpsc;

const CLIENTS: usize = 4;
/// Whose work may fail, whoever it is that lies.
const ANYBODY: usize = 0;
const STEP: Duration = Duration::from_millis(5);
const LONG: Duration = Duration::from_secs(3600);
const ROUNDS: u8 = 12;
const PIPE: usize = 60_000;

type Job = Pin<Box<dyn Future<Output = ()>>>;

struct Dice(u64);
impl Dice {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 16) % n.max(1) as u64) as usize
    }
}

/// Alters one message in `rarity`, or sends it twice, elsewhere, or another one with it.
fn lies(mut dice: Dice, rarity: usize) -> Tamper {
    let mut old: Vec<(Channel, Vec<u8>)> = vec![];
    Box::new(move |sends| {
        let sent = sends[0].clone();
        if dice.below(rarity) == 0 {
            let (channel, message) = &mut sends[0];
            // The fields come first, and what the application says after them.
            let at = dice.below(message.len().min(28));
            match dice.below(12) {
                0..=2 => {
                    if let Some(byte) = message.get_mut(at) {
                        *byte ^= 1 << dice.below(8);
                    }
                }
                3 | 4 => {
                    if let Some(byte) = message.get_mut(at) {
                        *byte = [0, 1, 0x7f, 0xff][dice.below(4)];
                    }
                }
                5 => {
                    let end = message.len().min(at + 8);
                    message[at.min(end)..end].fill([0, 0xff][dice.below(2)]);
                }
                6 => message.truncate(at),
                7 => message.extend(vec![7; dice.below(40)]),
                8 => sends.push(sent.clone()),
                9 | 10 if !old.is_empty() => sends.push(old[dice.below(old.len())].clone()),
                _ => *channel = old.get(dice.below(old.len())).map_or(*channel, |o| o.0),
            }
        }
        let place = dice.below(64);
        match old.get_mut(place) {
            Some(o) => *o = sent,
            None => old.push(sent),
        }
    })
}

/// Waits for so many looks at it.
struct Pause(u32);
impl Future for Pause {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
        self.0 = self.0.saturating_sub(1);
        match self.0 {
            0 => Poll::Ready(()),
            _ => Poll::Pending,
        }
    }
}

fn bytes(of: usize) -> Vec<u8> {
    (0..PIPE).map(|i| (i * 7 + i / 251 + of) as u8).collect()
}

/// What went well for each client: messages up and down, calls up and down, pipes up and down.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Done {
    said: [u8; 2],
    called: [u8; 2],
    piped: [u8; 2],
}

struct Rig {
    w: World,
    /// The node that lies: the server, or client 1.
    liar: usize,
    handles: Vec<Handle>,
    commands: Vec<mpsc::Receiver<Command>>,
    jobs: Vec<(usize, Job)>,
    done: Rc<RefCell<Vec<Done>>>,
    /// The server's names for the clients.
    peers: Vec<Option<(PeerId, PublicKey)>>,
    rooms: Rc<RefCell<Vec<Option<Room>>>>,
    /// What the server calls them in the room.
    members: Rc<RefCell<Vec<Option<MemberId>>>>,
    /// How many clients have their session.
    connected: usize,
    ended: Vec<(usize, Reason)>,
}
impl Rig {
    fn new(seed: u64, liar: usize, link: Link) -> Self {
        let mut w = World::new(seed, CLIENTS, link);
        (1..=CLIENTS).for_each(|i| {
            w.dial(i);
        });
        let (handles, commands) = (0..=CLIENTS).map(|_| Handle::new()).unzip();
        Self {
            w,
            liar,
            handles,
            commands,
            jobs: vec![],
            done: Rc::new(RefCell::new(vec![Done::default(); CLIENTS + 1])),
            peers: vec![None; CLIENTS + 1],
            rooms: Rc::new(RefCell::new(vec![None; CLIENTS + 1])),
            members: Rc::new(RefCell::new(vec![None; CLIENTS + 1])),
            connected: 0,
            ended: vec![],
        }
    }
    /// Whether all has to go well for client `i`.
    fn fine(&self, i: usize) -> bool {
        ![ANYBODY, i].contains(&self.liar)
    }
    /// Work that belongs to client `of`, on either side.
    fn job(&mut self, of: usize, job: impl Future<Output = ()> + 'static) {
        self.jobs.push((of, Box::pin(job)));
    }
    fn who(&self, peer: PeerId) -> usize {
        let is = |p: &Option<(PeerId, _)>| p.is_some_and(|p| p.0 == peer);
        self.peers.iter().position(is).unwrap()
    }
    fn hear(&mut self, i: usize, mut event: Event) {
        event.attach(&self.handles[i]);
        let done = self.done.clone();
        match event {
            Event::Connected { peer, key } if i == 0 => {
                let at = (1..=CLIENTS).find(|&c| self.w.configs[c].identity.public() == key);
                self.peers[at.unwrap()] = Some((peer, key));
            }
            Event::Connected { .. } => self.connected += 1,
            Event::Disconnected { peer, reason, .. } => {
                let of = if i == 0 { self.who(peer) } else { i };
                self.ended.push((of, reason));
            }
            Event::JoinRequest(ask) => {
                let rooms = self.rooms.clone();
                self.job(ANYBODY, async move {
                    if let Ok(room) = ask.accept().await {
                        rooms.borrow_mut()[0] = Some(room);
                    }
                });
            }
            Event::Message { room, from, body } if i == 0 => {
                let is = |m: &Option<MemberId>| *m == Some(from);
                let of = self.members.borrow().iter().position(is).unwrap();
                if self.fine(of) {
                    let said = &mut done.borrow_mut()[of].said[0];
                    assert_eq!(body[..2], [of as u8, *said]);
                    *said += 1;
                }
                self.job(ANYBODY, async move {
                    let _ = room.send_to_others(from, &body).await;
                });
            }
            // Also what the server passes on, so only its own are counted.
            Event::Message { from, body, .. } if from == MemberId::SERVER => {
                let said = &mut done.borrow_mut()[i].said[1];
                assert!(!self.fine(i) || body[..] == [0, *said], "{body:?}, {said}");
                *said = said.wrapping_add(1);
            }
            Event::Call(call) => self.job(ANYBODY, async move {
                let mut body = call.body().to_vec();
                body.reverse();
                let _ = call.answer(&body).await;
            }),
            Event::Pipe(offer) => {
                let of = if i == 0 { self.who(offer.peer()) } else { i };
                let Some(reader) = offer.accept() else { return };
                let fine = self.fine(of);
                self.job(of, async move {
                    let all = reader.read_to_end(PIPE).await;
                    if fine {
                        assert!(all.unwrap() == bytes(of), "pipe of {of}");
                        done.borrow_mut()[of].piped[usize::from(i != 0)] += 1;
                    }
                });
            }
            _ => {}
        }
    }
    fn applications(&mut self) {
        loop {
            let mut busy = false;
            for i in 0..=CLIENTS {
                for event in std::mem::take(&mut self.w.nodes[i].events) {
                    self.hear(i, event);
                }
            }
            self.jobs.retain_mut(|(_, job)| {
                let mut cx = Context::from_waker(Waker::noop());
                let pending = job.as_mut().poll(&mut cx).is_pending();
                busy |= !pending;
                pending
            });
            for (i, commands) in self.commands.iter_mut().enumerate() {
                let mut any = false;
                while let Ok(command) = commands.try_recv() {
                    command(&mut self.w.nodes[i].hub);
                    any = true;
                }
                if any {
                    self.w.serve(i);
                    busy = true;
                }
            }
            if !busy {
                return;
            }
        }
    }
    fn run(&mut self, time: Duration, mut done: impl FnMut(&Self) -> bool) -> bool {
        let end = self.w.now + time;
        while self.w.now < end {
            self.w.run(STEP, |_| false);
            self.applications();
            if done(self) {
                return true;
            }
        }
        false
    }
    /// All that client `i` and the server do with each other.
    fn work(&mut self, i: usize, dice: &mut Dice) {
        let fine = self.fine(i);
        let handle = self.handles[i].clone();
        let (server, peer) = (self.handles[0].clone(), self.peers[i].unwrap().0);
        for (up, handle, peer) in [(0, handle, None), (1, server, Some(peer))] {
            let (done, call_with) = (self.done.clone(), handle.clone());
            self.job(i, async move {
                for n in 0..ROUNDS {
                    let body = [i as u8, n, 3];
                    let answer = calls::call(call_with.clone(), peer, 7, &body, LONG).await;
                    if fine {
                        assert_eq!(answer, Ok(vec![3, n, i as u8]), "call of {i}");
                        done.borrow_mut()[i].called[up] += 1;
                    }
                }
            });
            self.job(i, async move {
                let sent = async {
                    let mut pipe = pipes::open(handle, peer, b"file").await?;
                    pipe.write(&bytes(i)).await?;
                    pipe.finish().await
                };
                let sent = sent.await;
                assert!(!fine || sent.is_ok(), "pipe of {i}: {sent:?}");
            });
        }
        let room = self.rooms.borrow()[i].clone().unwrap();
        let (talk, extra) = (room.clone(), dice.below(3000));
        self.job(i, async move {
            for n in 0..ROUNDS {
                let mut body = vec![i as u8, n];
                body.resize(2 + extra, 9);
                let sent = talk.send(&body).await;
                assert!(!fine || sent.is_ok(), "message of {i}: {sent:?}");
                Pause(10).await;
            }
        });
        for kind in [StreamKind::Voice, StreamKind::Video, StreamKind::Data] {
            let (room, size) = (room.clone(), 1 + dice.below(1500));
            self.job(i, async move {
                let stream = room.open_stream(kind).await;
                assert!(!fine || stream.is_ok(), "stream of {i}");
                let Ok(stream) = stream else { return };
                for n in 0..100 {
                    let _ = stream.push(n * Duration::from_millis(20), &vec![1; size]);
                    Pause(4).await;
                }
            });
        }
    }
}

fn tamper(seed: u64, liar: usize) -> bool {
    let mut dice = Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut link = Link::good();
    if dice.below(3) == 0 {
        (link.loss, link.repeat, link.jitter) = (3, 5, Duration::from_millis(20));
    }
    let mut rig = Rig::new(seed, liar, link);
    let rarity = [3, 10, 40, 150][dice.below(4)];
    let lies = lies(Dice(dice.0 | 1), rarity);
    if dice.below(8) == 0 {
        // From the first word on.
        rig.w.tamper = Some((liar, lies));
        rig.run(Duration::from_secs(10), |_| false);
        assert!(liar == ANYBODY || rig.connected >= CLIENTS - 1);
        assert!(rig.ended.iter().all(|e| !rig.fine(e.0)));
        return rig.w.nodes[0].hub.sessions() < CLIENTS;
    }
    let ready = |r: &Rig| r.connected == CLIENTS && r.peers[1..].iter().all(Option::is_some);
    assert!(rig.run(Duration::from_secs(20), ready));
    for i in 1..=CLIENTS {
        let (handle, rooms) = (rig.handles[i].clone(), rig.rooms.clone());
        let members = rig.members.clone();
        rig.job(i, async move {
            let room = rooms::join(handle, "room", b"ticket").await.unwrap();
            members.borrow_mut()[i] = Some(room.me().await.unwrap());
            rooms.borrow_mut()[i] = Some(room);
        });
    }
    let ready = |r: &Rig| r.rooms.borrow().iter().all(Option::is_some);
    assert!(rig.run(Duration::from_secs(20), ready));
    rig.w.tamper = Some((liar, lies));
    for i in 1..=CLIENTS {
        rig.work(i, &mut dice);
    }
    // The server introduces everybody to client 1, and has a few things to say.
    for other in 2..=CLIENTS {
        let guests = [rig.peers[1].unwrap(), rig.peers[other].unwrap()];
        let now = rig.w.now;
        (rig.w.nodes[0].hub).with(now, |p, now, out| {
            let _ = p.direct.introduce(now, guests, out);
        });
    }
    let room = rig.rooms.borrow()[0].clone().unwrap();
    rig.job(0, async move {
        for n in 0..ROUNDS {
            let sent = room.send(&[0, n]).await;
            assert!(liar == ANYBODY || sent.is_ok(), "{sent:?}");
            for key in 0..5 {
                let set = room.set(key, &[n; 50]).await;
                assert!(liar == ANYBODY || set.is_ok(), "{set:?}");
            }
            Pause(10).await;
        }
    });
    let all = Done {
        said: [ROUNDS; 2],
        called: [ROUNDS; 2],
        piped: [1; 2],
    };
    if liar == ANYBODY {
        // Nobody can expect anything of such a server, but no client may panic.
        rig.run(Duration::from_secs(5), |r| r.jobs.is_empty());
        return !rig.ended.is_empty();
    }
    let finished = rig.run(Duration::from_secs(60), |r| {
        if let Some(end) = r.ended.iter().find(|e| e.0 != liar) {
            panic!("client {} lost its session: {:?}", end.0, end.1);
        }
        let done = r.done.borrow()[2..].iter().all(|d| *d == all);
        done && r.jobs.iter().all(|(of, _)| [ANYBODY, liar].contains(of))
    });
    let waiting: Vec<_> = rig.jobs.iter().map(|j| j.0).collect();
    assert!(finished, "{:?}, jobs of {waiting:?}", rig.done.borrow());
    !rig.ended.is_empty()
}

fn round(liar: usize) {
    let runtime = tokio::runtime::Builder::new_current_thread().build();
    let runtime = runtime.unwrap();
    let _inside = runtime.enter();
    let (mut caught, mut tried) = (0, 0);
    for seed in seeds(20) {
        tried += 1;
        caught += u32::from(tamper(seed, liar));
    }
    println!("{caught} of {tried} lies ended a session");
    assert!(caught > 0);
}

#[test]
fn nobody_suffers_from_a_client_that_tampers_with_its_messages() {
    round(1);
}

#[test]
fn clients_survive_a_server_that_tampers_with_its_messages() {
    round(ANYBODY);
}
