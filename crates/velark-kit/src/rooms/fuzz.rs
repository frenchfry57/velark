//! A server and three clients do random things, while one client and the server of another
//! also send messages that no correct node would. A seed decides what is done.
//!
//! `cargo test -p velark-kit --lib fuzz` runs a short round. `FUZZ_SECS`, `FUZZ_SEED` and
//! `FUZZ_COUNT` search further, as in `velark-native`.
use super::*;
use crate::{
    Hear, Reason, StreamKind,
    hub::Parts,
    sim::{Link, World},
    wire::Area,
};
use std::{cell::Cell, time::Duration};

/// Seeds that found a fault once. They run with every test. A seed stops meaning the same when
/// the fuzzer changes, so each of these faults has a test of its own too.
const REGRESSIONS: &[u64] = &[
    1_009_145, // more bytes of pipes seen than sent
];

const MS: Duration = Duration::from_millis(1);
const NAMES: [&str; 3] = ["a", "b", "c"];

struct Dice(u64);
impl Dice {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 16) % n.max(1) as u64) as usize
    }
    /// Mostly numbers that name something, now and then any.
    fn number(&mut self) -> u64 {
        match self.below(10) {
            0 => u64::MAX - self.below(3) as u64,
            1 => self.below(1 << 30) as u64,
            _ => self.below(12) as u64,
        }
    }
    /// A message of any kind, mostly on a channel where it is allowed, with a body made of
    /// the fields that bodies have.
    fn message(&mut self) -> (u8, Vec<u8>) {
        const KINDS: [u8; 33] = [
            0x01, 0x02, 0x10, 0x11, 0x12, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x20, 0x21, 0x22,
            0x30, 0x31, 0x32, 0x40, 0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x48, 0x49, 0x4a, 0x4b,
            0x4c, 0x4d, 0x4e, 0x4f, 0x50,
        ];
        let kind = match self.below(10) {
            0 => 0x50 + self.below(8) as u8,
            _ => KINDS[self.below(KINDS.len())],
        };
        let allowed: Vec<u8> = (0..=8).filter(|&c| Area::of(kind, c).is_some()).collect();
        let channel = match self.below(20) {
            0 => self.below(9) as u8,
            _ => (allowed.get(self.below(allowed.len())).copied()).unwrap_or(0),
        };
        let mut message = vec![kind];
        for _ in 0..self.below(8) {
            let n = self.number();
            match self.below(6) {
                0 => message.push(n as u8),
                1 => message.extend((n as u16).to_be_bytes()),
                2 => message.extend((n as u32).to_be_bytes()),
                3 => message.extend(n.to_be_bytes()),
                4 => {
                    let name = NAMES[self.below(3)];
                    message.push(name.len() as u8);
                    message.extend(name.bytes());
                }
                _ => {
                    let most = [8, 64, 1500][self.below(3)];
                    let len = self.below(most);
                    message.extend((0..len).map(|_| self.below(256) as u8));
                }
            }
        }
        // The engine refuses what is longer than its channel, and no node can send it.
        message.truncate(2000);
        (channel, message)
    }
}

thread_local! {
    static STEP: Cell<usize> = const { Cell::new(0) };
}

fn with<T>(w: &mut World, node: usize, f: impl FnOnce(&mut Parts, &mut Out) -> T) -> T {
    let now = w.now;
    w.nodes[node].hub.with(now, |p, _, out| f(p, out))
}

fn run(seed: u64) -> [u64; 3] {
    let mut d = Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut link = Link::good();
    if d.below(2) == 0 {
        (link.loss, link.repeat, link.jitter) = (10, 5, 20 * MS);
    }
    let mut w = World::new(seed, 3, link);
    (1..=3).for_each(|i| {
        w.dial(i);
    });
    w.run(Duration::from_secs(2), |_| false);
    let mut asked: Vec<JoinRequest> = vec![];
    let (mut answers, mut own) = (vec![], vec![]);
    let [mut joined, mut cut, mut said] = [0; 3];
    // Rooms that the application keeps, by name, and which one of its id each is.
    let mut kept: BTreeMap<&str, (RoomId, u32)> = BTreeMap::new();
    let steps = 100 + d.below(500);
    for step in 0..steps {
        STEP.set(step);
        // Each stays for 60 steps, with whoever comes. No dice here either, and not in all seeds.
        if seed % 3 != 2 && step % 20 == 5 {
            let name = NAMES[step / 20 % 3];
            with(&mut w, 0, |p, out| match kept.remove(name) {
                Some((id, _)) => p.close_room(id, 1, out).unwrap(),
                None => drop(kept.insert(name, p.open_room(name).unwrap())),
            });
        }
        let client = 1 + d.below(3);
        // Mostly a room that there is. Their numbers are not used again.
        let open: Vec<RoomId> = with(&mut w, 0, |p, _| {
            let mut all: Vec<_> = p.rooms.server.rooms.keys().copied().collect();
            all.sort_by_key(|r| r.0);
            all
        });
        let room = match d.below(10) {
            0 => RoomId(d.below(8) as u16),
            _ => (open.get(d.below(open.len())).copied()).unwrap_or(RoomId(1)),
        };
        let member = MemberId(d.below(5) as u32);
        let key = d.below(4) as u32;
        let most = [10, 2000, 20_000][d.below(3)];
        let value = vec![7; d.below(most)];
        match d.below(20) {
            0..=2 => {
                let name = NAMES[d.below(3)];
                let answer = with(&mut w, client, |p, out| p.rooms.join(name.into(), b"", out));
                // Some joins are given up by dropping what waits for them.
                if let Ok(answer) = answer
                    && d.below(5) > 0
                {
                    answers.push(answer);
                }
            }
            3 | 4 if !asked.is_empty() => {
                let ask = asked.swap_remove(d.below(asked.len()));
                let (peer, serial) = (ask.0.peer, ask.0.serial);
                let ok = with(&mut w, 0, |p, out| p.rooms.accept(peer, serial, out));
                joined += u64::from(ok.is_ok());
                // Every other time the server listens and speaks as well. No dice, so that a
                // seed that found something still does the same.
                if let (&Ok(room), 0) = (&ok, seed % 2) {
                    let now = w.now;
                    with(&mut w, 0, |p, out| {
                        let _ = p.streams.hear(
                            room,
                            StreamKind::Data,
                            [Hear::Alone, Hear::Too][step % 2],
                        );
                        let _ = p.streams.hear(
                            room,
                            StreamKind::Voice,
                            [Hear::Off, Hear::Alone][step % 2],
                        );
                        let _ = p.streams.hear(room, StreamKind::Video, Hear::Too);
                        let to = (step % 2 == 0).then_some(member);
                        for kind in [StreamKind::Data, StreamKind::Voice] {
                            own.extend(p.streams.start(now, room, to, kind, out));
                        }
                    });
                }
            }
            5 => {
                let _ = with(&mut w, client, |p, out| p.rooms.send(room, &value, out));
            }
            6 => {
                let _ = with(&mut w, 0, |p, out| p.rooms.send(room, &value, out));
                let now = w.now;
                for (slot, _, over, _) in &own {
                    let meta = (step as u32, 0, None);
                    let data = &value[..value.len().min(1000)];
                    with(&mut w, 0, |p, out| {
                        p.streams.push(now, *slot, over, meta, data, out)
                    });
                }
            }
            7 => {
                let _ = with(&mut w, client, |p, out| p.rooms.leave(room, None, out));
            }
            8 => {
                let _ = with(&mut w, 0, |p, out| p.rooms.kick(room, member, 1, out));
            }
            9 => {
                let _ = with(&mut w, 0, |p, _| match step % 2 {
                    0 => p.state.set(room, key, &value),
                    _ => p.state.set_for(room, key, &value, &[member]),
                });
            }
            10 => {
                let _ = with(&mut w, 0, |p, _| p.state.remove(room, key));
            }
            // The misbehaving client.
            11..=13 => {
                let (channel, message) = d.message();
                // Over the network, so that it is this client that the server cuts off.
                use crate::wire::Channel::*;
                let all = [
                    Control, Calls, Messages, Voice, State, Video, Bulk, Pipes, Data,
                ];
                w.nodes[1].hub.inject(all[usize::from(channel)], &message);
            }
            // A misbehaving server, towards the third client only.
            14 => {
                if let Some(&conn) = w.nodes[3].hub.all_conns().first() {
                    let (channel, message) = d.message();
                    let now = w.now;
                    w.nodes[3].hub.message(now, conn, channel, &message);
                }
            }
            15 if d.below(8) == 0 => {
                let gone = 1 + 2 * d.below(2);
                w.lose(gone);
                w.run(MS * 20_000, |_| false);
            }
            _ => {
                w.run(MS * d.below(80) as u32, |_| false);
            }
        }
        for i in [1, 3] {
            // Dial again when the session is over.
            if w.nodes[i].hub.sessions() == 0 && d.below(4) == 0 {
                w.dial(i);
            }
        }
        w.serve(0);
        with(&mut w, 0, |p, _| {
            for (name, &(id, era)) in &kept {
                assert_eq!(p.rooms.server.names.get(*name), Some(&id));
                assert_eq!(p.rooms.era(id), era);
            }
            // Nothing that a client does keeps any other.
            for (id, room) in &p.rooms.server.rooms {
                let ours = kept.values().any(|(kept, _)| kept == id);
                assert_eq!(room.kept, ours);
                assert!(ours || !room.members.is_empty());
            }
            let all: Vec<RoomId> = p.rooms.server.rooms.keys().copied().collect();
            assert_eq!(p.state.rooms(), all);
        });
        for event in std::mem::take(&mut w.nodes[0].events) {
            match event {
                Event::JoinRequest(ask) => asked.push(ask),
                Event::Message { .. } => said += 1,
                Event::Disconnected {
                    reason: Reason::Violation,
                    ..
                } => cut += 1,
                _ => {}
            }
        }
        // Whatever the others do, the second client keeps its session.
        for event in std::mem::take(&mut w.nodes[2].events) {
            let lost = matches!(event, Event::Disconnected { .. });
            assert!(!lost, "an honest member was cut off: {event:?}");
        }
        w.nodes[1].events.clear();
        w.nodes[3].events.clear();
    }
    // And it can still do what it came for.
    let joined_before: Vec<RoomId> = with(&mut w, 2, |p, _| {
        p.rooms.client.rooms.keys().copied().collect()
    });
    for id in joined_before {
        let _ = with(&mut w, 2, |p, out| p.rooms.leave(id, None, out));
    }
    w.run(Duration::from_secs(5), |_| false);
    w.nodes[0].events.clear();
    let answer = with(&mut w, 2, |p, out| p.rooms.join("end".into(), b"", out));
    let mut answer = answer.expect("may ask to join");
    let mut got = None;
    w.run(Duration::from_secs(30), |w| {
        for event in std::mem::take(&mut w.nodes[0].events) {
            if let Event::JoinRequest(ask) = event
                && ask.room() == "end"
            {
                let (peer, serial) = (ask.0.peer, ask.0.serial);
                let _ = with(w, 0, |p, out| p.rooms.accept(peer, serial, out));
            }
        }
        got = answer.try_recv().ok();
        got.is_some()
    });
    assert!(matches!(got, Some(Ok(_))), "cannot join any more");
    [joined, cut, said]
}

fn guarded(seed: u64, total: &mut [u64; 3]) {
    match std::panic::catch_unwind(|| run(seed)) {
        Ok(counts) => total.iter_mut().zip(counts).for_each(|(t, c)| *t += c),
        Err(e) => {
            let step = STEP.get();
            eprintln!("fuzz failed at step {step}. Repeat: FUZZ_SEED={seed} FUZZ_COUNT=1");
            std::panic::resume_unwind(e);
        }
    }
}

#[test]
fn fuzz_messages() {
    let number = |name| std::env::var(name).ok().map(|s| s.parse::<u64>().unwrap());
    let from = number("FUZZ_SEED");
    let (secs, count) = (number("FUZZ_SECS"), number("FUZZ_COUNT"));
    let (mut seeds, mut total) = (0, [0; 3]);
    if from.is_none() && secs.is_none() && count.is_none() {
        REGRESSIONS.iter().for_each(|s| guarded(*s, &mut total));
    }
    let from = from.unwrap_or(1);
    let started = Instant::now();
    loop {
        let more = match (secs, count) {
            (_, Some(n)) => seeds < n,
            (Some(s), None) => started.elapsed().as_secs() < s,
            (None, None) => seeds < 4,
        };
        if !more {
            break;
        }
        guarded(from + seeds, &mut total);
        seeds += 1;
    }
    let [joined, cut, said] = total;
    eprintln!(
        "fuzz: seeds {from}..{}: {joined} joins, {cut} violators cut off, {said} messages in {:?}",
        from + seeds,
        started.elapsed()
    );
}
