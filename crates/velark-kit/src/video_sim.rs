//! A video call over the simulated network with bottlenecks. A child of `rooms`, to play
//! the applications through what they are made of.
//!
//! `cargo test -p velark-kit --release -- --ignored --nocapture table` prints what each way
//! of sending delivers.
use super::*;
use crate::{
    hub::Parts,
    sim::{Link, Pipe, World},
    streams::{StreamId, StreamKind},
    video::FrameKind,
    wire::Channel,
};
use std::{
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};

const FPS: u64 = 30;
/// Every so many frames is a key frame, four times as large as the others.
const GROUP: u64 = 30;
/// The rate of a sender that pays no attention, and the most that is advised.
const RATE: u64 = 1_500_000;
/// A frame that comes later than this after its capture is no use.
const IN_TIME: Duration = Duration::from_millis(400);
/// Bytes a second of the good links, and their queue.
const GOOD: u64 = 500_000;
const QUEUE: u64 = 64 * 1024;
const SENDER: usize = 1;

#[derive(Clone, Copy, PartialEq)]
enum Policy {
    /// `push` at a fixed rate, as before.
    Fixed,
    /// `push_video`, at a fixed rate.
    Marked,
    /// `push_video` at the advised rate, with key frames when asked.
    Advised,
}

#[derive(Default)]
struct Viewer {
    /// The number of the last key or delta frame that could be decoded.
    reference: Option<u32>,
    good: u64,
    /// Bits of the good frames.
    bits: u64,
}

struct Call {
    w: World,
    policy: Policy,
    room: RoomId,
    stream: (StreamId, Arc<AtomicBool>),
    start: Instant,
    /// Frames sent in all, and those that are counted.
    number: u32,
    sent: u64,
    rate: u64,
    key_wanted: bool,
    /// Requests for a key frame that reached the sender.
    asks: u32,
    reference: u32,
    viewers: Vec<Viewer>,
    /// The advised rate at every frame.
    rates: Vec<(Duration, u64)>,
}
impl Call {
    fn new(seed: u64, listeners: usize, policy: Policy) -> Self {
        Self::with_old(seed, listeners, policy, &[])
    }
    /// The nodes in `old` know nothing of this, as if built before it.
    fn with_old(seed: u64, listeners: usize, policy: Policy, old: &[usize]) -> Self {
        let clients = listeners + 1;
        let mut w = World::new(seed, clients, Link::good());
        #[allow(clippy::field_reassign_with_default)]
        let limits = {
            let mut limits = Limits::default();
            limits.video_ceiling = RATE;
            limits
        };
        for (i, node) in w.nodes.iter_mut().enumerate() {
            let role = if i == 0 { Role::Server } else { Role::Client };
            node.hub = crate::hub::Hub::new(role, &limits);
            if old.contains(&i) {
                node.hub.without_features();
            }
        }
        for i in 1..=clients {
            w.dial(i);
        }
        let met = |w: &mut World| w.nodes.iter().all(|n| !n.events.is_empty());
        assert!(w.run(Duration::from_secs(30), met));
        let mut answers = vec![];
        for i in 1..=clients {
            let now = w.now;
            let join = |p: &mut Parts, _, out: &mut Out| p.rooms.join("v".into(), b"", out);
            answers.push(w.nodes[i].hub.with(now, join));
        }
        let mut room = None;
        let mut joined = 0;
        let all_in = w.run(Duration::from_secs(10), |w| {
            for event in std::mem::take(&mut w.nodes[0].events) {
                if let Event::JoinRequest(ask) = event {
                    let (now, peer, serial) = (w.now, ask.0.peer, ask.0.serial);
                    let accept =
                        |p: &mut Parts, _, out: &mut Out| p.rooms.accept(peer, serial, out);
                    room = Some(w.nodes[0].hub.with(now, accept).unwrap());
                    joined += 1;
                }
            }
            joined == clients
        });
        assert!(all_in);
        w.run(Duration::from_millis(200), |_| false);
        let room = room.unwrap();
        let now = w.now;
        let stream = w.nodes[SENDER].hub.with(now, |p, now, out| {
            let (id, over, _) = p.streams.open(now, room, StreamKind::Video, out).unwrap();
            (id, over)
        });
        for node in &mut w.nodes[1..] {
            node.up = Some(Pipe::new(GOOD, QUEUE));
            node.down = Some(Pipe::new(GOOD, QUEUE));
        }
        Self {
            start: w.now,
            w,
            policy,
            room,
            stream,
            number: 0,
            sent: 0,
            rate: 1_000_000,
            key_wanted: false,
            asks: 0,
            reference: 0,
            viewers: (0..listeners).map(|_| Viewer::default()).collect(),
            rates: vec![],
        }
    }

    /// Send and watch one frame's time. Frames are counted if `count`.
    fn frame(&mut self, count: bool) {
        let number = self.number;
        self.number += 1;
        let key = u64::from(number).is_multiple_of(GROUP) || std::mem::take(&mut self.key_wanted);
        let rate = match self.policy {
            Policy::Advised => self.rate,
            _ => RATE,
        };
        // So that a group averages the rate.
        let part = rate / 8 / FPS * GROUP / (GROUP + 3);
        let size = if key { part * 4 } else { part } as usize;
        let mut data = vec![0; size.max(8)];
        data[0] = u8::from(key);
        let kind = if key {
            FrameKind::Key
        } else {
            FrameKind::Delta
        };
        let needs = if key { number } else { self.reference };
        self.reference = number;
        let chain = (self.policy != Policy::Fixed).then_some((needs, kind));
        let captured = (self.w.now - self.start).as_micros() as u64;
        let (id, over) = (self.stream.0, self.stream.1.clone());
        let now = self.w.now;
        self.w.nodes[SENDER].hub.with(now, |p, now, out| {
            p.streams
                .send(now, id, &over, (number, captured, chain), &data, out);
        });
        if count {
            self.sent += 1;
            self.rates.push((now - self.start, rate));
        }
        self.w
            .run(Duration::from_micros(1_000_000 / FPS), |_| false);
        for event in std::mem::take(&mut self.w.nodes[SENDER].events) {
            // The room that an event names must be the one we are in, or it is of no use.
            if let Event::Bitrate { room, .. } | Event::KeyFrameWanted { room, .. } = &event {
                assert!(!self.w.nodes[SENDER].hub.stale(room), "{event:?}");
            }
            match event {
                Event::Bitrate {
                    bits_per_second, ..
                } => self.rate = bits_per_second,
                Event::KeyFrameWanted { .. } => {
                    self.key_wanted = true;
                    self.asks += 1;
                }
                Event::Disconnected { reason, .. } => panic!("{reason:?}"),
                _ => {}
            }
        }
        self.w.nodes[0].events.clear();
        for (i, viewer) in self.viewers.iter_mut().enumerate() {
            for event in std::mem::take(&mut self.w.nodes[2 + i].events) {
                let Event::Stream { frame, .. } = event else {
                    continue;
                };
                // What a decoder could show: a key frame, or the next after the last.
                let key = frame.data[0] == 1;
                let next = viewer.reference == Some(frame.number.wrapping_sub(1));
                if !key && !next {
                    continue;
                }
                viewer.reference = Some(frame.number);
                let late = (self.w.now - self.start).saturating_sub(frame.captured_at);
                if late <= IN_TIME && count {
                    viewer.good += 1;
                    viewer.bits += frame.data.len() as u64 * 8;
                }
            }
        }
    }

    /// Run for so long, and let `change` alter the network at each frame.
    fn play(&mut self, seconds: u64, count: bool, mut change: impl FnMut(&mut World, u64)) {
        for i in 0..seconds * FPS {
            change(&mut self.w, i);
            self.frame(count);
        }
    }

    /// Per cent of the frames that each listener could show in time, and the kbit/s of them.
    fn result(&self) -> Vec<(u64, u64)> {
        let seconds = self.sent / FPS;
        (self.viewers.iter())
            .map(|v| (v.good * 100 / self.sent, v.bits / seconds / 1000))
            .collect()
    }
    fn rate_between(&self, from: u64, to: u64) -> u64 {
        let window = Duration::from_secs(from)..Duration::from_secs(to);
        let rates: Vec<u64> = (self.rates.iter())
            .filter(|(at, _)| window.contains(at))
            .map(|r| r.1)
            .collect();
        rates.iter().sum::<u64>() / rates.len().max(1) as u64
    }
}

const WARM: u64 = 10;

#[derive(Clone, Copy)]
enum Trouble {
    /// The sender's way falls to 30 % from second 10 to 30.
    SenderSlows,
    /// The same for the way to every listener.
    ListenersSlow,
    /// One of four listeners has 0.6 Mbit/s throughout.
    OneSlow,
    /// 5 % of all packets are lost, and nothing queues.
    Loss,
    /// Every way gets 150 ms longer at second 10.
    Jump,
}

/// Ten quiet seconds to settle, then forty that count.
fn scenario(trouble: Trouble, policy: Policy, seed: u64) -> Call {
    use Trouble::*;
    let listeners = match trouble {
        OneSlow => 4,
        _ => 2,
    };
    let mut call = Call::new(seed, listeners, policy);
    // A fifth of a good link is 0.8 Mbit/s: less than the fixed rate.
    let low = GOOD * 3 / 10;
    if let OneSlow = trouble {
        call.w.nodes[2].down = Some(Pipe::new(75_000, QUEUE / 2));
    }
    call.play(WARM, false, |_, _| {});
    if let Loss = trouble {
        call.w.link.loss = 5;
    }
    call.play(40, true, |w, i| {
        let at = |s: u64| i == s * FPS;
        match trouble {
            SenderSlows | ListenersSlow if at(10) || at(30) => {
                let rate = if at(10) { low } else { GOOD };
                for (i, node) in w.nodes.iter_mut().enumerate().skip(1) {
                    let pipe = match (trouble, i) {
                        (SenderSlows, SENDER) => &mut node.up,
                        (ListenersSlow, 2..) => &mut node.down,
                        _ => continue,
                    };
                    if let Some(pipe) = pipe {
                        pipe.rate = rate;
                    }
                }
            }
            Jump if at(10) => {
                for node in &mut w.nodes[1..] {
                    node.extra = Duration::from_millis(75);
                }
            }
            _ => {}
        }
    });
    call
}

#[test]
#[ignore = "prints"]
fn print_the_rate_after_a_jump() {
    let call = scenario(Trouble::Jump, Policy::Advised, 1);
    for from in (10..50).step_by(5) {
        println!("{from}: {}", call.rate_between(from, from + 5) / 1000);
    }
}

#[test]
#[ignore = "prints a table"]
fn table_of_frames_shown_in_time() {
    use Trouble::*;
    println!("| Trouble | Fixed rate | Marked frames | Marked and advised |");
    println!("| --- | --- | --- | --- |");
    for (name, trouble) in [
        ("sender falls to 30 %", SenderSlows),
        ("listeners fall to 30 %", ListenersSlow),
        ("one slow of four", OneSlow),
        ("5 % loss", Loss),
        ("150 ms longer path", Jump),
    ] {
        let cells: Vec<String> = [Policy::Fixed, Policy::Marked, Policy::Advised]
            .into_iter()
            .map(|policy| {
                let runs: Vec<_> = (1..=3)
                    .map(|seed| scenario(trouble, policy, seed).result())
                    .collect();
                let shown: Vec<_> = (0..runs[0].len())
                    .map(|i| {
                        let mean = |f: fn(&(u64, u64)) -> u64| {
                            runs.iter().map(|r| f(&r[i])).sum::<u64>() / runs.len() as u64
                        };
                        format!("{} % ({})", mean(|r| r.0), mean(|r| r.1))
                    })
                    .collect();
                shown.join(", ")
            })
            .collect();
        println!("| {name} | {} |", cells.join(" | "));
    }
}

#[test]
fn advice_keeps_the_picture_going_when_the_way_of_the_sender_slows() {
    let advised = scenario(Trouble::SenderSlows, Policy::Advised, 2);
    let fixed = scenario(Trouble::SenderSlows, Policy::Fixed, 2);
    for (advised_one, fixed_one) in advised.result().iter().zip(fixed.result()) {
        assert!(advised_one.0 >= 75, "{:?}", advised.result());
        assert!(fixed_one.0 <= 65, "{:?}", fixed.result());
    }
    // Down while it is slow, and up again once it is not. How fast differs from run to run, so
    // this takes the mean of three calls: at least 1.40 Mbit/s in 500 runs, and at most 1.26 if
    // the way stays slow.
    let low = advised.rate_between(20, 30);
    assert!(low < 1_200_000, "{low}");
    let others = [3, 4].map(|seed| scenario(Trouble::SenderSlows, Policy::Advised, seed));
    let after = [&advised, &others[0], &others[1]].map(|call| call.rate_between(46, 50));
    assert!(after.iter().sum::<u64>() > 3 * 1_300_000, "{after:?}");
}

#[test]
fn advice_keeps_the_picture_going_when_the_listeners_slow() {
    let call = scenario(Trouble::ListenersSlow, Policy::Advised, 2);
    assert!(
        call.result().iter().all(|r| r.0 >= 65),
        "{:?}",
        call.result()
    );
    // The way of each listener takes 1.2 Mbit/s for a while. Slowly upwards afterwards,
    // so how far it is back differs from run to run.
    let (low, after) = (call.rate_between(20, 30), call.rate_between(42, 50));
    assert!(low < 1_250_000, "{low}");
    assert!(after > 650_000, "{after}");
}

#[test]
fn one_slow_listener_of_four_does_not_lower_the_rate_of_the_others() {
    let call = scenario(Trouble::OneSlow, Policy::Advised, 2);
    let result = call.result();
    assert!(result[0].0 < 20, "{result:?}");
    assert!(result[1..].iter().all(|r| r.0 >= 95), "{result:?}");
    // Nor does it make the sender spend more by asking for key frames.
    assert!(result[1].1 < 1_600, "{result:?}");
    let rate = call.rate_between(10, 50);
    assert!(rate > 1_350_000, "{rate}");
}

#[test]
fn random_loss_alone_does_not_press_the_rate_to_the_floor() {
    let call = scenario(Trouble::Loss, Policy::Advised, 2);
    let rate = call.rate_between(20, 50);
    assert!(rate > 500_000, "{rate}");
    // Frames get lost, and the listeners say so.
    assert!(call.asks > 3, "{}", call.asks);
    assert!(
        call.result().iter().all(|r| r.0 >= 55),
        "{:?}",
        call.result()
    );
}

#[test]
fn an_old_listener_gets_plain_video_and_no_word_that_it_does_not_know() {
    // Node 2 is the first listener. A kind that it does not know would end its session.
    let mut call = Call::with_old(3, 2, Policy::Advised, &[2]);
    call.play(5, true, |_, _| {});
    assert!(
        call.result().iter().all(|r| r.0 >= 90),
        "{:?}",
        call.result()
    );
    assert_eq!(call.w.nodes[2].hub.sessions(), 1);
}

#[test]
fn an_old_sender_is_told_nothing() {
    let mut call = Call::with_old(4, 2, Policy::Advised, &[SENDER]);
    for node in &mut call.w.nodes[2..] {
        node.down = Some(Pipe::new(50_000, QUEUE / 2));
    }
    call.play(8, true, |_, _| {});
    assert_eq!(call.w.nodes[SENDER].hub.sessions(), 1);
    // Only its own way, which is good, moves its rate.
    assert!(call.rate > 900_000, "{}", call.rate);
}

#[test]
fn a_client_of_an_old_server_sends_plain_video() {
    let mut call = Call::with_old(9, 2, Policy::Advised, &[0]);
    call.play(5, true, |_, _| {});
    assert!(
        call.result().iter().all(|r| r.0 >= 90),
        "{:?}",
        call.result()
    );
    assert_eq!(call.w.nodes[SENDER].hub.sessions(), 1);
}

/// The requests for a key frame that reach the sender when `node` says `message`, many times.
fn asked(call: &mut Call, node: usize, message: &[u8]) -> usize {
    call.w.nodes[SENDER].events.clear();
    let mut count = 0;
    for _ in 0..300 {
        call.w.nodes[node].hub.inject(Channel::Messages, message);
        call.w.run(Duration::from_millis(10), |_| false);
        count += (std::mem::take(&mut call.w.nodes[SENDER].events).iter())
            .filter(|e| matches!(e, Event::KeyFrameWanted { .. }))
            .count();
    }
    count
}

#[test]
fn a_listener_that_keeps_asking_for_key_frames_is_heard_twice_a_second_at_most() {
    let mut call = Call::new(5, 1, Policy::Advised);
    call.play(1, false, |_, _| {});
    let need = |member: u32, stream: u16| {
        let mut message = vec![0x45];
        message.extend(call.room.0.to_be_bytes());
        message.extend(stream.to_be_bytes());
        message.extend(member.to_be_bytes());
        message
    };
    // The sender joined first, so it is member 1.
    let (real, nobody, no_stream) = (need(1, 1), need(9, 1), need(1, 9));
    let count = asked(&mut call, 2, &real);
    assert!((5..=7).contains(&count), "{count} in three seconds");
    assert_eq!(asked(&mut call, 2, &nobody), 0);
    assert_eq!(asked(&mut call, 2, &no_stream), 0);
    // Who does not hear the stream has nothing to ask for.
    let (room, nobody_hears) = (call.room, crate::streams::Route::Only(vec![]));
    let now = call.w.now;
    call.w.nodes[0].hub.with(now, |p, _, _| {
        p.streams.route(room, MemberId(1), None, nobody_hears)
    });
    assert_eq!(asked(&mut call, 2, &real), 0);
    // Cut short, it ends the session of who sent it.
    call.w.nodes[2].hub.inject(Channel::Messages, &real[..6]);
    call.w.run(Duration::from_secs(1), |_| false);
    assert_eq!(call.w.nodes[0].hub.sessions(), 1);
}

/// Three video streams of one sender to one listener over links that carry anything.
/// Returns the rate that each stream may have after so many seconds.
fn three_streams(call: &mut Call, seconds: u64) -> [u64; 3] {
    for node in &mut call.w.nodes {
        (node.up, node.down) = (None, None);
    }
    let (room, now) = (call.room, call.w.now);
    let streams = [(); 3].map(|()| {
        let open = |p: &mut Parts, now, out: &mut Out| {
            p.streams.open(now, room, StreamKind::Video, out).unwrap()
        };
        call.w.nodes[SENDER].hub.with(now, open)
    });
    let rate = |i: usize| streams[i].2.load(std::sync::atomic::Ordering::Relaxed);
    for number in 0..(seconds * FPS) as u32 {
        for (i, (id, over, _)) in streams.iter().enumerate() {
            let data = vec![0; (rate(i) / 8 / FPS) as usize];
            let frame = (number, 0, Some((number, FrameKind::Key)));
            let now = call.w.now;
            call.w.nodes[SENDER].hub.with(now, |p, now, out| {
                p.streams.send(now, *id, over, frame, &data, out);
            });
        }
        call.w
            .run(Duration::from_micros(1_000_000 / FPS), |_| false);
        for node in &mut call.w.nodes {
            node.events.clear();
        }
    }
    std::array::from_fn(rate)
}

#[test]
fn several_streams_may_each_have_the_highest_rate() {
    let mut call = Call::new(6, 1, Policy::Advised);
    let rates = three_streams(&mut call, 45);
    assert!(rates.iter().all(|r| *r > RATE * 9 / 10), "{rates:?}");
}

#[test]
fn who_is_new_among_many_streams_gets_its_key_frame() {
    let mut call = Call::new(7, 1, Policy::Marked);
    let (room, now) = (call.room, call.w.now);
    for node in &mut call.w.nodes {
        (node.up, node.down) = (None, None);
    }
    // Far more than the megabit that every way is thought to carry at first.
    let streams = [(); 4].map(|()| {
        let open = |p: &mut Parts, now, out: &mut Out| {
            p.streams.open(now, room, StreamKind::Video, out).unwrap()
        };
        call.w.nodes[SENDER].hub.with(now, open)
    });
    for number in 0..45 {
        let now = call.w.now;
        for (id, over, _) in &streams {
            // The first frame is missing.
            let frame = (number + 1, 0, Some((number, FrameKind::Delta)));
            call.w.nodes[SENDER].hub.with(now, |p, now, out| {
                p.streams.send(now, *id, over, frame, &[0; 6000], out);
            });
        }
        call.w
            .run(Duration::from_micros(1_000_000 / FPS), |_| false);
        if number == 20 {
            // Those from before the server has looked at the ways do not count.
            call.w.nodes[SENDER].events.clear();
        }
    }
    let asked = |e: &&Event| matches!(e, Event::KeyFrameWanted { .. });
    let count = call.w.nodes[SENDER].events.iter().filter(asked).count();
    assert!(count >= 4, "{count} requests came through");
}

#[test]
fn nobody_asks_for_a_key_frame_of_a_voice() {
    let mut call = Call::new(8, 1, Policy::Advised);
    let (room, now) = (call.room, call.w.now);
    // The second stream, after the video.
    call.w.nodes[SENDER].hub.with(now, |p, now, out| {
        p.streams.open(now, room, StreamKind::Voice, out).unwrap();
    });
    let mut message = vec![0x45];
    message.extend(room.0.to_be_bytes());
    message.extend(2_u16.to_be_bytes());
    message.extend(1_u32.to_be_bytes());
    assert_eq!(asked(&mut call, 2, &message), 0);
}
