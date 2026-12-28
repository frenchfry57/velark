//! The real handles over a simulated network. Futures are polled at every step, and what
//! they ask of the node is run at once.
use super::*;
use crate::{
    event::Reason,
    handle::Command,
    hub::Parts,
    sim::{Link, Pipe, World},
};
use std::{
    pin::Pin,
    task::{Context, Poll, Waker},
};
use tokio::sync::mpsc;

const LONG: Duration = Duration::from_secs(120);

type Job = Pin<Box<dyn Future<Output = ()>>>;
struct App {
    handle: Handle,
    commands: mpsc::Receiver<Command>,
    peer: Option<PeerId>,
    offers: VecDeque<PipeOffer>,
    lost: Option<Reason>,
    /// What else happened.
    others: Vec<Event>,
}
struct Rig {
    w: World,
    apps: Vec<App>,
    jobs: Vec<Option<Job>>,
}
/// What a job leaves behind.
type Slot<T> = Arc<Mutex<Option<T>>>;
type All = Result<Vec<u8>, PipeError>;
fn got<T: Clone>(slot: &Slot<T>) -> Option<T> {
    slot.lock().unwrap().clone()
}

impl Rig {
    fn new(seed: u64, link: Link) -> Self {
        let mut rig = Self::unmet(seed, link);
        assert!(rig.run(LONG, |r| r.apps.iter().all(|a| a.peer.is_some())));
        rig
    }
    fn unmet(seed: u64, link: Link) -> Self {
        let mut w = World::new(seed, 1, link);
        w.dial(1);
        let app = |_| {
            let (handle, commands) = Handle::new();
            App {
                handle,
                commands,
                peer: None,
                offers: VecDeque::new(),
                lost: None,
                others: vec![],
            }
        };
        let apps = (0..2).map(app).collect();
        let jobs = vec![];
        Self { w, apps, jobs }
    }
    fn start<T: 'static>(&mut self, job: impl Future<Output = T> + 'static) -> Slot<T> {
        let slot = Slot::default();
        let result = slot.clone();
        self.jobs.push(Some(Box::pin(async move {
            let value = job.await;
            *result.lock().unwrap() = Some(value);
        })));
        slot
    }
    fn run(&mut self, most: Duration, mut done: impl FnMut(&mut Self) -> bool) -> bool {
        let end = self.w.now + most;
        loop {
            let left = end.saturating_duration_since(self.w.now);
            // One step of the network, then the applications.
            let mut first = true;
            self.w.run(left, |_| !std::mem::take(&mut first));
            self.settle();
            if done(self) {
                return true;
            }
            if self.w.now >= end {
                return false;
            }
        }
    }
    /// Let everybody do what can be done now.
    fn settle(&mut self) {
        for _ in 0..1000 {
            let mut busy = false;
            for (i, app) in self.apps.iter_mut().enumerate() {
                for mut event in std::mem::take(&mut self.w.nodes[i].events) {
                    event.attach(&app.handle);
                    match event {
                        Event::Connected { peer, .. } => app.peer = Some(peer),
                        Event::Disconnected { reason, .. } => app.lost = Some(reason),
                        Event::Pipe(offer) => app.offers.push_back(offer),
                        other => app.others.push(other),
                    }
                }
            }
            for job in &mut self.jobs {
                let mut cx = Context::from_waker(Waker::noop());
                if let Some(j) = job
                    && let Poll::Ready(()) = j.as_mut().poll(&mut cx)
                {
                    *job = None;
                    busy = true;
                }
            }
            for (i, app) in self.apps.iter_mut().enumerate() {
                while let Ok(command) = app.commands.try_recv() {
                    command(&mut self.w.nodes[i].hub);
                    busy = true;
                }
                self.w.serve(i);
            }
            if !busy {
                return;
            }
        }
    }
    fn open(
        &self,
        from: usize,
        label: &[u8],
    ) -> impl Future<Output = Result<PipeWriter, PipeError>> + use<> {
        let peer = (from == 0).then_some(self.apps[0].peer).flatten();
        open(self.apps[from].handle.clone(), peer, label)
    }
    /// Write these bytes to the other side and finish.
    fn send(&mut self, from: usize, label: &[u8], bytes: Vec<u8>) -> Slot<Result<(), PipeError>> {
        let opening = self.open(from, label);
        self.start(async move {
            let mut pipe = opening.await?;
            pipe.write(&bytes).await?;
            pipe.finish().await
        })
    }
    fn offer(&mut self, at: usize) -> PipeOffer {
        assert!(
            self.run(LONG, |r| !r.apps[at].offers.is_empty()),
            "no offer"
        );
        self.apps[at].offers.pop_front().unwrap()
    }
    fn alive(&self) -> bool {
        self.apps.iter().all(|a| a.lost.is_none())
    }
}

/// Bytes that show it if one is missing, twice there or in another place.
fn bytes(seed: u64, count: usize) -> Vec<u8> {
    let mut dice = Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let words = (0..count.div_ceil(8)).flat_map(|_| dice.next().to_be_bytes());
    words.take(count).collect()
}
struct Dice(u64);
impl Dice {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn below(&mut self, n: u64) -> u64 {
        (self.next() >> 8) % n
    }
}

#[test]
fn large_data_arrives_whole_both_ways_at_once_over_a_bad_network() {
    let mut rig = Rig::new(3, Link::bad(5));
    let mut all = vec![];
    for i in 0..6 {
        let data = bytes(i, 700_000);
        let from = (i % 2) as usize;
        let sent = rig.send(from, &[i as u8], data);
        let offer = rig.offer(1 - from);
        assert_eq!(offer.label(), [i as u8]);
        let reader = offer.accept().unwrap();
        all.push((i, sent, rig.start(reader.read_to_end(1 << 20))));
    }
    assert!(rig.run(LONG, |_| {
        all.iter()
            .all(|a| got(&a.1).is_some() && got(&a.2).is_some())
    }));
    for (i, sent, read) in all {
        assert_eq!(got(&sent), Some(Ok(())));
        assert!(
            got(&read).unwrap().unwrap() == bytes(i, 700_000),
            "pipe {i}"
        );
    }
    assert!(rig.alive());
}

#[test]
fn a_reader_that_does_not_read_stops_only_its_own_pipe() {
    let mut rig = Rig::new(4, Link::good());
    let stuck = rig.send(1, b"stuck", bytes(1, 3_000_000));
    let mut reader = rig.offer(0).accept().unwrap();
    rig.run(Duration::from_secs(5), |_| false);
    let held = rig.w.nodes[0].hub.with(Instant::now(), |p, _, _| {
        let pipes = p.pipes.peers.values().flat_map(|p| p.r#in.values());
        pipes.map(|p| p.arrived).sum::<u64>()
    });
    assert_eq!(held, PIPE_WINDOW);
    let other = rig.send(1, b"other", bytes(2, 2_000_000));
    let other_reader = rig.offer(0).accept().unwrap();
    let read = rig.start(other_reader.read_to_end(2_000_000));
    assert!(rig.run(LONG, |_| got(&other).is_some()));
    assert!(got(&read).unwrap().unwrap() == bytes(2, 2_000_000));
    assert_eq!(got(&stuck), None);
    // And it goes on where it was.
    let rest = rig.start(async move {
        let mut all = vec![];
        while let Some(chunk) = reader.read().await? {
            all.extend(chunk);
        }
        Ok::<_, PipeError>(all)
    });
    assert!(rig.run(LONG, |_| got(&stuck).is_some()));
    assert!(got(&rest).unwrap().unwrap() == bytes(1, 3_000_000));
}

#[test]
fn each_side_hears_how_the_other_let_go() {
    let mut rig = Rig::new(5, Link::bad(3));
    let end = |rig: &mut Rig, slot: &Slot<Result<(), PipeError>>| {
        assert!(rig.run(LONG, |_| got(slot).is_some()));
        got(slot).unwrap()
    };
    // Refused, forgotten, and let go of in the middle.
    let sent = rig.send(1, b"", bytes(1, 2_000_000));
    rig.offer(0).refuse(7);
    assert_eq!(end(&mut rig, &sent), Err(PipeError::Stopped(7)));
    let sent = rig.send(0, b"", bytes(1, 2_000_000));
    drop(rig.offer(1));
    assert_eq!(end(&mut rig, &sent), Err(PipeError::Stopped(0)));
    let sent = rig.send(0, b"", bytes(1, 2_000_000));
    let mut reader = rig.offer(1).accept().unwrap();
    let read = rig.start(async move {
        let first = reader.read().await;
        reader.stop(9);
        first.map(|c| c.is_some())
    });
    assert_eq!(end(&mut rig, &sent), Err(PipeError::Stopped(9)));
    assert_eq!(got(&read), Some(Ok(true)));
    let sent = rig.send(0, b"", bytes(1, 2_000_000));
    let reader = rig.offer(1).accept().unwrap();
    let read = rig.start(reader.read_to_end(1_000_000));
    assert_eq!(end(&mut rig, &sent), Err(PipeError::Stopped(0)));
    assert_eq!(got(&read), Some(Err(PipeError::TooLarge)));
    // A writer that goes away before the end can never look like one that was done.
    let opening = rig.open(1, b"");
    rig.start(async move { opening.await.unwrap().write(&[1; 5000]).await });
    let reader = rig.offer(0).accept().unwrap();
    let read = rig.start(reader.read_to_end(1 << 20));
    assert!(rig.run(LONG, |_| got(&read).is_some()));
    assert_eq!(got(&read), Some(Err(PipeError::Cut)));
    // Nor does an offer stay that nobody has answered. Every clone hears of it.
    let opening = rig.open(1, b"");
    let writer = rig.start(async move { opening.await.unwrap() });
    let offer = rig.offer(0);
    let wait = |offer: PipeOffer| async move { offer.withdrawn().await };
    let heard = [offer.clone(), offer].map(|o| rig.start(wait(o)));
    assert!(!rig.run(Duration::from_secs(2), |_| got(&heard[0]).is_some()));
    drop(writer);
    assert!(rig.run(LONG, |_| heard.iter().all(|h| got(h).is_some())));
    assert_eq!(heard.map(|h| got(&h)), [Some(PipeError::Cut); 2]);
    // Nothing of all that is left, and the next one works.
    let sent = rig.send(1, b"", vec![1]);
    let reader = rig.offer(0).accept().unwrap();
    rig.start(reader.read_to_end(1));
    assert_eq!(end(&mut rig, &sent), Ok(()));
    assert!(rig.alive());
    for node in &mut rig.w.nodes {
        node.hub.with(Instant::now(), |p, _, _| {
            assert!(
                p.pipes
                    .peers
                    .values()
                    .all(|p| p.r#in.is_empty() && p.out.is_empty() && p.known == 0)
            );
        });
    }
}

/// For a program with a loop of its own.
#[test]
fn writing_without_waiting_loses_nothing_and_hears_of_the_end() {
    let mut rig = Rig::new(3, Link::bad(10));
    let (all, opening) = (bytes(4, 1_000_000), rig.open(0, b""));
    let much = all.clone();
    let sent = rig.start(async move {
        let mut pipe = opening.await?;
        assert_eq!(pipe.try_write(&[]), Ok(0));
        let (mut at, mut short) = (0, 0);
        while at < much.len() {
            let taken = pipe.try_write(&much[at..])?;
            at += taken;
            if at < much.len() {
                assert_eq!(pipe.try_write(&much[at..]), Ok(0), "it took all it could");
                pipe.writable().await?;
                assert!(pipe.shared.lock().staged.len() <= STAGED / 2);
                short += 1;
            }
        }
        assert!(short > 5, "{short}");
        pipe.finish().await
    });
    let read = rig.offer(1).accept().unwrap().read_to_end(1 << 20);
    let read = rig.start(read);
    assert!(rig.run(LONG, |_| got(&sent).is_some()));
    assert_eq!(got(&sent), Some(Ok(())));
    assert!(got(&read) == Some(Ok(all)));

    // Refused while there is nothing to write, and while there is no room.
    for full in [false, true] {
        let opening = rig.open(0, b"");
        let told = rig.start(async move {
            let mut pipe = opening.await.unwrap();
            let why = match full {
                true => {
                    while pipe.try_write(&[0; 5000]).unwrap() > 0 {}
                    // Data that nobody accepts stops at the window.
                    loop {
                        match pipe.writable().await {
                            Ok(()) => while pipe.try_write(&[0; 5000]) == Ok(5000) {},
                            Err(e) => break e,
                        }
                    }
                }
                false => pipe.stopped().await,
            };
            assert_eq!(pipe.try_write(b"x"), Err(why));
            assert_eq!(pipe.writable().await, Err(why));
            assert_eq!(pipe.stopped().await, why);
            why
        });
        let offer = rig.offer(1);
        rig.run(Duration::from_secs(3), |_| false);
        assert_eq!(got(&told), None);
        offer.refuse(8);
        assert!(rig.run(LONG, |_| got(&told).is_some()));
        assert_eq!(got(&told), Some(PipeError::Stopped(8)));
    }
}

#[test]
fn finished_means_read_and_not_only_arrived() {
    let mut rig = Rig::new(6, Link::good());
    for data in [vec![], vec![5; 100]] {
        let sent = rig.send(1, b"", data.clone());
        let offer = rig.offer(0);
        rig.run(Duration::from_secs(3), |_| false);
        assert_eq!(got(&sent), None, "nobody has looked at it");
        let clone = offer.clone();
        let mut reader = offer.accept().unwrap();
        assert!(clone.accept().is_none(), "accepted twice");
        rig.run(Duration::from_secs(3), |_| false);
        assert_eq!(got(&sent).is_some(), data.is_empty());
        let read = rig.start(async move {
            let first = reader.read().await?;
            Ok::<_, PipeError>((first, reader.read().await?))
        });
        assert!(rig.run(LONG, |_| got(&sent).is_some() && got(&read).is_some()));
        let first = (!data.is_empty()).then_some(data);
        assert_eq!(got(&read), Some(Ok((first, None))));
        assert_eq!(got(&sent), Some(Ok(())));
    }
}

#[test]
fn an_older_peer_is_never_sent_one() {
    for old in 0..2 {
        let mut rig = Rig::unmet(7, Link::good());
        rig.w.nodes[old].hub.without_features();
        assert!(rig.run(LONG, |r| r.apps.iter().all(|a| a.peer.is_some())));
        for from in 0..2 {
            let sent = rig.send(from, b"", vec![1]);
            assert!(rig.run(LONG, |_| got(&sent).is_some()));
            assert_eq!(got(&sent), Some(Err(PipeError::Unsupported)));
        }
        rig.run(Duration::from_secs(3), |_| false);
        assert!(rig.alive());
    }
}

#[test]
fn more_than_four_wait_for_their_turn_and_more_than_64_are_refused() {
    let mut rig = Rig::new(8, Link::good());
    let mut sent = vec![];
    for i in 0..MOST {
        if i != 10 {
            sent.push(rig.send(1, &[i as u8], vec![i as u8; 3000]));
            continue;
        }
        let opening = rig.open(1, b"never");
        sent.push(rig.start(async move {
            let mut pipe = opening.await?;
            pipe.write(&[10; 3000]).await?;
            std::future::pending().await
        }));
    }
    rig.settle();
    let more = rig.send(1, b"", vec![]);
    let long = rig.send(1, &[0; MAX_PIPE_LABEL + 1], vec![]);
    rig.run(Duration::from_secs(3), |_| false);
    assert_eq!(got(&more), Some(Err(PipeError::TooMany)));
    assert_eq!(got(&long), Some(Err(PipeError::TooLong)));
    assert_eq!(rig.apps[0].offers.len(), ACTIVE);
    // One that is let go of before its turn is never heard of.
    rig.jobs[10] = None;
    for i in (0..MOST as u8).filter(|&i| i != 10) {
        let offer = rig.offer(0);
        assert_eq!(offer.label(), [i]);
        rig.start(offer.accept().unwrap().read_to_end(3000));
    }
    assert!(rig.run(LONG, |_| {
        (0..MOST).all(|i| i == 10 || got(&sent[i]) == Some(Ok(())))
    }));
    assert!(rig.alive());
}

#[test]
fn the_end_of_the_session_ends_both_ends() {
    let mut rig = Rig::new(9, Link::good());
    let sent = rig.send(1, b"", bytes(1, 5_000_000));
    let waiting = rig.offer(0);
    let sent_back = rig.send(0, b"", bytes(1, 5_000_000));
    let reader = rig.offer(1).accept().unwrap();
    let read = rig.start(reader.read_to_end(5_000_000));
    rig.w.link.loss = 100;
    assert!(rig.run(LONG, |r| r.apps.iter().all(|a| a.lost.is_some())));
    assert_eq!(got(&sent), Some(Err(PipeError::Lost)));
    assert_eq!(got(&sent_back), Some(Err(PipeError::Lost)));
    assert_eq!(got(&read), Some(Err(PipeError::Lost)));
    // One that was not looked at holds nothing any more.
    let reader = waiting.accept().unwrap();
    let read = rig.start(reader.read_to_end(5_000_000));
    rig.settle();
    assert_eq!(got(&read), Some(Err(PipeError::Lost)));
}

#[test]
fn nonsense_ends_the_session() {
    let id = [0, 0, 0, 0];
    let message = |kind: u8, rest: &[u8]| [&[kind], &id[..], rest].concat();
    let from_writer: [Vec<Vec<u8>>; 9] = [
        vec![vec![OPEN, 0]],
        vec![message(DATA, b"x")],
        vec![message(OPEN, b""), message(OPEN, b"")],
        vec![message(OPEN, &[0; MAX_PIPE_LABEL + 1])],
        vec![message(OPEN, b""), message(DATA, b"")],
        vec![message(OPEN, b""), message(END, b""), message(DATA, b"x")],
        vec![message(OPEN, b""), message(END, b"x")],
        (0..=ACTIVE as u8).map(|i| vec![OPEN, 0, 0, 0, i]).collect(),
        // More than the reader has room for.
        std::iter::once(message(OPEN, b""))
            .chain((0..=PIPE_WINDOW as usize / CHUNK).map(|_| message(DATA, &[1; CHUNK])))
            .collect(),
    ];
    let from_reader = [
        message(DONE, b""),
        message(STOP, &[0, 0]),
        message(GRANT, &[0; 8]),
        vec![SEEN, 0, 0, 0, 1],
        vec![SEEN, 0],
    ];
    let cases = (from_writer.into_iter().map(|m| (Channel::Pipes, m)))
        .chain(from_reader.map(|m| (Channel::Calls, vec![m])));
    for (channel, messages) in cases {
        let mut rig = Rig::new(10, Link::good());
        for m in &messages {
            rig.w.nodes[1].hub.inject(channel, m);
        }
        let done = rig.run(LONG, |r| r.apps[0].lost.is_some());
        let first: Vec<_> = messages[0].iter().take(8).collect();
        assert!(
            done,
            "{channel:?} {first:?} and {} more",
            messages.len() - 1
        );
        assert_eq!(rig.apps[0].lost, Some(Reason::Violation));
    }
    // What a reader says of a pipe that we have, but cannot say.
    for (kind, rest) in [(DONE, &b""[..]), (GRANT, &[0xff; 8]), (STOP, &[0])] {
        let mut rig = Rig::new(11, Link::good());
        let _sent = rig.send(0, b"", bytes(1, 2_000_000));
        rig.offer(1);
        rig.w.nodes[1]
            .hub
            .inject(Channel::Calls, &message(kind, rest));
        assert!(rig.run(LONG, |r| r.apps[0].lost.is_some()));
        assert_eq!(rig.apps[0].lost, Some(Reason::Violation), "{kind:#x}");
    }
}

/// Mbit/s of one pipe from a client whose line up takes `rate` Mbit/s.
fn speed(rate: u64, round: u64, size: usize) -> f64 {
    let mut rig = Rig::new(
        12,
        Link {
            delay: Duration::from_millis(round / 2),
            ..Link::good()
        },
    );
    let rate = rate * 125_000;
    rig.w.nodes[1].up = Some(Pipe::new(rate, (rate / 5).max(64_000)));
    let start = rig.w.now;
    let sent = rig.send(1, b"", bytes(1, size));
    let reader = rig.offer(0).accept().unwrap();
    rig.start(reader.read_to_end(size));
    assert!(rig.run(LONG, |_| got(&sent).is_some()));
    assert_eq!(got(&sent), Some(Ok(())));
    size as f64 * 8e-6 / (rig.w.now - start).as_secs_f64()
}

#[test]
fn a_pipe_fills_the_line() {
    for (rate, round, size, least) in [
        (1, 40, 1_000_000, 0.7),
        (10, 40, 10_000_000, 8.0),
        (50, 20, 20_000_000, 38.0),
        (50, 100, 20_000_000, 25.0),
    ] {
        let got = speed(rate, round, size);
        println!("{rate} Mbit/s, {round} ms: {got:.1} Mbit/s");
        assert!(got > least, "{got:.1} of {rate} Mbit/s at {round} ms");
    }
}

/// To repair a loss takes a round trip, in which nothing arrives. That is no full line.
#[test]
fn losses_on_a_long_way_do_not_slow_a_pipe_down() {
    for (delay, jitter, least) in [(150, 0, 400.0), (150, 15, 300.0), (30, 30, 900.0)] {
        let (mut sum, size) = (0.0, 5_000_000);
        for seed in 1..5 {
            let link = Link {
                delay: Duration::from_millis(delay),
                jitter: Duration::from_millis(jitter),
                loss: 3,
                repeat: 0,
            };
            let mut rig = Rig::new(seed, link);
            rig.w.nodes[1].up = Some(Pipe::new(10_000_000, 2_000_000));
            let start = rig.w.now;
            let sent = rig.send(1, b"", bytes(1, size));
            let reader = rig.offer(0).accept().unwrap();
            rig.start(reader.read_to_end(size));
            assert!(rig.run(LONG, |_| got(&sent).is_some()));
            assert_eq!(got(&sent), Some(Ok(())));
            sum += size as f64 / 1e3 / (rig.w.now - start).as_secs_f64();
        }
        let speed = sum / 4.0;
        println!("{delay} ms, jitter {jitter} ms: {speed:.0} kB/s");
        assert!(speed > least, "{speed:.0} kB/s at {delay} ms");
    }
}

/// A client takes more at once from its server than a server from a client. If one of them is
/// from before that, both keep to what it knows.
#[test]
fn a_download_fills_a_fast_line_over_a_long_way() {
    let speed = |from: usize, old: Option<usize>| {
        let link = Link {
            delay: Duration::from_millis(50),
            ..Link::good()
        };
        let mut rig = Rig::unmet(12, link);
        if let Some(old) = old {
            rig.w.nodes[old].hub.without(FAR_PIPES);
        }
        assert!(rig.run(LONG, |r| r.apps.iter().all(|a| a.peer.is_some())));
        rig.w.nodes[1].up = Some(Pipe::new(20_000_000, 2_000_000));
        rig.w.nodes[1].down = Some(Pipe::new(20_000_000, 2_000_000));
        let (start, data) = (rig.w.now, bytes(1, 40_000_000));
        let sent = rig.send(from, b"", data.clone());
        let reader = rig.offer(1 - from).accept().unwrap();
        let read = rig.start(reader.read_to_end(data.len()));
        assert!(rig.run(LONG, |_| got(&sent).is_some()));
        assert_eq!(got(&sent), Some(Ok(())));
        assert!(rig.alive() && got(&read) == Some(Ok(data)));
        40.0 / (rig.w.now - start).as_secs_f64()
    };
    let (down, up) = (speed(0, None), speed(1, None));
    let old = [0, 1].map(|old| speed(0, Some(old)));
    println!("{down:.1} MB/s down, {up:.1} up, {old:.1?} down if one is old");
    assert!(down > 12.0, "{down:.1} MB/s");
    assert!(old.into_iter().chain([up]).all(|s| s > 4.0 && s < 7.0));
}

/// However much a pipe has on the way, a call beside it takes no more than the round trip.
#[test]
fn a_far_download_leaves_room_for_calls() {
    let link = Link {
        delay: Duration::from_millis(50),
        ..Link::good()
    };
    let mut rig = Rig::new(12, link);
    rig.w.nodes[1].down = Some(Pipe::new(60_000_000, 6_000_000));
    let peer = rig.apps[0].peer;
    let _sent = rig.send(0, b"", bytes(1, 80_000_000));
    let reader = rig.offer(1).accept().unwrap();
    rig.start(reader.read_to_end(80_000_000));
    let (mut call, mut took) = (None, vec![]);
    rig.run(Duration::from_secs(4), |r| {
        let now = r.w.now;
        let (at, answer) = call.get_or_insert_with(|| {
            let hub = &mut r.w.nodes[0].hub;
            let start = |p: &mut Parts, now, out: &mut Out| {
                p.calls.start(now, peer, 1, b"", now + LONG, out)
            };
            (now, hub.with(now, start).unwrap())
        });
        if answer.try_recv().is_ok() {
            took.push(now - *at);
            call = None;
        }
        for event in std::mem::take(&mut r.apps[1].others) {
            if let Event::Call(call) = event {
                r.start(async move { call.answer(b"").await });
            }
        }
        false
    });
    took.sort();
    let half = took[took.len() / 2];
    println!(
        "{} calls beside a download, half within {half:?}",
        took.len()
    );
    assert!(
        took.len() > 30 && half < Duration::from_millis(110),
        "{half:?}"
    );
}

/// What a client does not read is bounded as well.
#[test]
fn a_client_that_does_not_read_holds_only_so_much() {
    let mut rig = Rig::new(4, Link::good());
    let _stuck = rig.send(0, b"stuck", bytes(1, 6_000_000));
    let _reader = rig.offer(1).accept().unwrap();
    rig.run(Duration::from_secs(5), |_| false);
    let held = rig.w.nodes[1].hub.with(Instant::now(), |p, _, _| {
        let pipes = p.pipes.peers.values().flat_map(|p| p.r#in.values());
        pipes.map(|p| p.arrived).sum::<u64>()
    });
    assert_eq!(held, FAR_WINDOW as u64);
    assert!(rig.alive());
}

#[test]
fn on_a_slow_line_a_new_pipe_gets_its_turn_soon() {
    let mut rig = Rig::new(13, Link::good());
    rig.w.nodes[1].up = Some(Pipe::new(250_000, 64_000));
    let _long = rig.send(1, b"long", bytes(1, 20_000_000));
    let reader = rig.offer(0).accept().unwrap();
    rig.start(reader.read_to_end(20_000_000));
    rig.run(Duration::from_secs(10), |_| false);
    let start = rig.w.now;
    let short = rig.send(1, b"short", vec![1; 1000]);
    let reader = rig.offer(0).accept().unwrap();
    rig.start(reader.read_to_end(1000));
    assert!(rig.run(LONG, |_| got(&short).is_some()));
    let took = rig.w.now - start;
    println!("a short pipe beside a long one: {took:?}");
    assert!(took < Duration::from_millis(1000), "{took:?}");
}

/// Many short lives of everything that can happen, in random order.
fn session(seed: u64) {
    let mut dice = Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut rig = Rig::new(seed, Link::bad(dice.below(15)));
    if dice.below(2) == 0 {
        rig.w.nodes[1].up = Some(Pipe::new(50_000 + dice.below(2_000_000), 40_000));
    }
    let mut writers = vec![];
    let mut readers: Vec<(u64, usize, Slot<All>)> = vec![];
    let label = |n: u64, size: usize| [n.to_be_bytes(), (size as u64).to_be_bytes()].concat();
    let end = rig.w.now + Duration::from_secs(2);
    while rig.w.now < end {
        let step = Duration::from_micros(dice.below(60_000));
        rig.run(step, |_| false);
        if writers.len() < 40 && dice.below(2) == 0 {
            let most = 1 << dice.below(20);
            let (n, size) = (writers.len() as u64, dice.below(most) as usize);
            let opening = rig.open(dice.below(2) as usize, &label(n, size));
            // Some let go somewhere in the middle.
            let until = (dice.below(5) == 0).then(|| dice.below(size as u64 + 1) as usize);
            let piece = 1 + dice.below(30_000) as usize;
            writers.push((
                until,
                rig.start(async move {
                    let mut pipe = opening.await?;
                    let data = bytes(n, size);
                    for part in data[..until.unwrap_or(size)].chunks(piece) {
                        pipe.write(part).await?;
                    }
                    match until {
                        Some(_) => Err(PipeError::Cut),
                        None => pipe.finish().await,
                    }
                }),
            ));
        }
        for at in 0..2 {
            if dice.below(3) > 0 {
                continue;
            }
            let Some(offer) = rig.apps[at].offers.pop_front() else {
                continue;
            };
            let n = u64::from_be_bytes(offer.label()[..8].try_into().unwrap());
            let size = u64::from_be_bytes(offer.label()[8..].try_into().unwrap()) as usize;
            match dice.below(8) {
                0 => offer.refuse(3),
                1 => drop(offer),
                2 => {
                    let reader = offer.accept().unwrap();
                    rig.start(reader.read_to_end(size / 2));
                }
                _ => {
                    let reader = offer.accept().unwrap();
                    readers.push((n, size, rig.start(reader.read_to_end(size))));
                }
            }
        }
    }
    let done = rig.run(LONG, |rig| {
        for at in 0..2 {
            while let Some(offer) = rig.apps[at].offers.pop_front() {
                let n = u64::from_be_bytes(offer.label()[..8].try_into().unwrap());
                let size = u64::from_be_bytes(offer.label()[8..].try_into().unwrap()) as usize;
                let reader = offer.accept().unwrap();
                readers.push((n, size, rig.start(reader.read_to_end(size))));
            }
        }
        rig.jobs.iter().all(Option::is_none)
    });
    assert!(
        rig.alive(),
        "seed {seed}: {:?}",
        rig.apps.iter().map(|a| a.lost).collect::<Vec<_>>()
    );
    assert!(done, "seed {seed}: something never ended");
    for (n, size, read) in readers {
        let sent = got(&writers[n as usize].1).unwrap();
        let read = got(&read).unwrap();
        match &read {
            Ok(all) => assert!(
                *all == bytes(n, size),
                "seed {seed}: pipe {n} is not what was sent"
            ),
            Err(e) => assert_eq!(
                (*e, writers[n as usize].0.is_some()),
                (PipeError::Cut, true),
                "seed {seed}"
            ),
        }
        assert_eq!(
            sent.is_ok(),
            read.is_ok(),
            "seed {seed}: pipe {n}, {sent:?}"
        );
    }
    // On a slow line, what was on the way for a pipe that was stopped comes late.
    let quiet = rig.run(LONG, |rig| {
        rig.w.nodes.iter_mut().all(|node| {
            node.hub.with(Instant::now(), |p, _, _| {
                let empty = |p: &Peer| p.r#in.is_empty() && p.out.is_empty() && p.known == 0;
                p.pipes.peers.values().all(empty) && p.pipes.poll.is_none()
            })
        })
    });
    assert!(quiet, "seed {seed}: something is left");
}

/// `PIPES=n` runs more, `PIPES_FROM=seed` others.
#[test]
fn random_sessions_lose_and_invent_nothing() {
    let number = |name| std::env::var(name).ok().and_then(|v| v.parse().ok());
    let from: u64 = number("PIPES_FROM").unwrap_or(1);
    for seed in from..from + number("PIPES").unwrap_or(30) {
        println!("seed {seed}");
        session(seed);
    }
}

/// A writer need not pace itself or send full messages, and a reader need not read.
#[test]
fn small_pieces_of_a_pipe_cost_no_more_than_large_ones() {
    let (mut peer, mut out, from) = (Peer::default(), Out::default(), PeerId(1));
    peer.hear(from, OPEN, 0, b"", &mut out).unwrap();
    for i in 0..PIPE_WINDOW {
        peer.hear(from, DATA, 0, &[i as u8], &mut out).unwrap();
    }
    assert_eq!(peer.hear(from, DATA, 0, b"x", &mut out), Err(Violation));
    let s = peer.r#in[&0].shared.lock();
    let held = s.chunks.capacity() * size_of::<Vec<u8>>()
        + s.chunks.iter().map(Vec::capacity).sum::<usize>();
    assert!(held <= 2 * PIPE_WINDOW as usize, "{held} bytes held");
    let read: Vec<u8> = s.chunks.iter().flatten().copied().collect();
    assert!(read.into_iter().eq((0..PIPE_WINDOW).map(|i| i as u8)));
}

/// Between a violation and the end of the session the pipes are looked at once more.
#[test]
fn a_peer_that_saw_more_than_was_sent_breaks_nothing() {
    let (mut peer, mut out, now) = (Peer::default(), Out::default(), Instant::now());
    assert_eq!(peer.seen(now, 1), Err(Violation));
    assert_eq!(peer.seen(now, u32::MAX), Err(Violation));
    peer.pump(PeerId(1), now, &mut out);
}

/// Calls and room messages take turns. If calls always went first, a client that keeps many of
/// them going would get no message, and the server would end its session once too many wait.
#[test]
fn calls_that_fill_the_line_leave_room_for_messages() {
    // Joining has a time limit, for which it needs a clock.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let _inside = runtime.enter();
    let mut rig = Rig::new(17, Link::good());
    rig.w.nodes[1].down = Some(Pipe::new(125_000, 12_500));
    let joining = crate::rooms::join(rig.apps[1].handle.clone(), "r", b"");
    let joined = rig.start(joining);
    let asked = |r: &mut Rig| !r.apps[0].others.is_empty();
    assert!(rig.run(LONG, asked));
    let Some(Event::JoinRequest(ask)) = rig.apps[0].others.pop() else {
        panic!("nobody asked");
    };
    let admitted = rig.start(async move { ask.admit().await.unwrap().0 });
    assert!(rig.run(LONG, |_| got(&joined).is_some()));
    let room = got(&admitted).unwrap();

    let (mut waiting, mut answered) = (vec![], 0);
    let (mut said, mut longest) = (VecDeque::new(), Duration::ZERO);
    let (begun, mut next) = (rig.w.now, rig.w.now);
    rig.run(Duration::from_secs(10), |r| {
        let now = r.w.now;
        while waiting.len() < 50 {
            let hub = &mut r.w.nodes[1].hub;
            let call = hub.with(now, |p, now, out| {
                p.calls.start(now, None, 1, b"more", now + LONG, out)
            });
            waiting.push(call.unwrap());
        }
        waiting.retain_mut(|call| {
            let over = call.try_recv().is_ok();
            answered += usize::from(over);
            !over
        });
        if now >= next && now < begun + Duration::from_secs(9) {
            next += Duration::from_millis(200);
            said.push_back(now);
            let room = room.clone();
            r.start(async move { room.send(&[1; 1000]).await.unwrap() });
        }
        for event in std::mem::take(&mut r.apps[0].others) {
            if let Event::Call(call) = event {
                r.start(async move { call.answer(&[2; 1000]).await });
            }
        }
        for event in std::mem::take(&mut r.apps[1].others) {
            if let Event::Message { .. } = event {
                longest = longest.max(now - said.pop_front().unwrap());
            }
        }
        false
    });
    println!("{answered} calls, the slowest message took {longest:?}");
    assert!(rig.alive());
    assert!(answered > 700, "{answered}");
    assert!(said.is_empty(), "{} messages did not come", said.len());
    assert!(longest < Duration::from_millis(300), "{longest:?}");
}
