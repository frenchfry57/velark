use super::*;
use crate::{
    hub::Hub,
    node::Node,
    sim::{Link, World},
};
use std::collections::HashMap;
use velark_native::Identity;

const STEP: Duration = Duration::from_millis(5);
const LONG: Duration = Duration::from_secs(30);

// ---- helpers ----

fn world(seed: u64, link: Link, limits: Limits) -> World {
    let mut w = World::new(seed, 1, link);
    w.nodes[0].hub = Hub::new(Role::Server, &limits);
    w.nodes[1].hub = Hub::new(Role::Client, &limits);
    w.dial(1);
    assert!(w.meet(LONG, |w| w.nodes.iter().all(|n| !n.events.is_empty())));
    w.nodes.iter_mut().for_each(|n| n.events.clear());
    w
}
fn good() -> World {
    world(1, Link::good(), Limits::default())
}
fn limit(calls: u16) -> Limits {
    Limits {
        calls,
        ..Limits::default()
    }
}
fn pass(w: &mut World, time: Duration) {
    w.run(time, |_| false);
}
fn start(w: &mut World, body: &[u8], within: Duration) -> Result<Answer, CallError> {
    let now = w.now;
    w.nodes[1].hub.with(now, |parts, now, out| {
        parts.calls.start(now, None, 7, body, now + within, out)
    })
}
/// The calls that reached the application of a node. Other events stay.
fn arrived(w: &mut World, node: usize) -> Vec<Call> {
    let calls = w.nodes[node]
        .events
        .extract_if(.., |e| matches!(e, Event::Call(_)));
    let calls = calls.filter_map(|e| match e {
        Event::Call(call) => Some(call),
        _ => None,
    });
    calls.collect()
}
fn reply(w: &mut World, call: &Call, status: u8, body: &[u8]) -> Result<(), AnswerError> {
    let now = w.now;
    let message = response(call.request.id, status, body);
    let hub = &mut w.nodes[0].hub;
    hub.with(now, |parts, now, out| {
        parts.calls.finish(call, now, message, out)
    })
}
fn outcome(answer: &mut Answer) -> Option<Result<Vec<u8>, CallError>> {
    answer.try_recv().ok()
}
fn disconnected(w: &World, node: usize) -> bool {
    let events = &w.nodes[node].events;
    events
        .iter()
        .any(|e| matches!(e, Event::Disconnected { .. }))
}

// ---- in simulation ----

#[test]
fn a_call_is_answered_or_refused() {
    let mut w = good();
    let mut yes = start(&mut w, b"buy", LONG).unwrap();
    let mut no = start(&mut w, b"steal", LONG).unwrap();
    pass(&mut w, Duration::from_millis(100));
    let calls = arrived(&mut w, 0);
    assert_eq!(calls.len(), 2);
    assert_eq!((calls[0].method(), calls[0].body()), (7, &b"buy"[..]));
    assert!(calls.iter().all(|c| c.take(w.now)));
    // Answers may return in any order.
    reply(&mut w, &calls[1], REFUSED, &9u16.to_be_bytes()).unwrap();
    reply(&mut w, &calls[0], ANSWERED, b"sold").unwrap();
    assert_eq!(
        reply(&mut w, &calls[0], ANSWERED, b"again"),
        Err(AnswerError::Gone)
    );
    pass(&mut w, Duration::from_millis(100));
    assert_eq!(outcome(&mut yes), Some(Ok(b"sold".to_vec())));
    assert_eq!(outcome(&mut no), Some(Err(CallError::Refused(9))));
}

#[test]
fn every_outcome_is_true_under_loss_repeats_and_lost_sessions() {
    let mut told = HashMap::<&str, usize>::new();
    for seed in crate::sim::seeds(29) {
        let limits = limit(8);
        let mut w = world(seed, Link::bad(20), limits);
        let mut ran = HashMap::<u32, usize>::new();
        let mut waiting: Vec<(u32, Answer)> = vec![];
        let mut held: Vec<(Instant, Call)> = vec![];
        // Taken, and answered only later, past some deadlines.
        let mut working: Vec<(Instant, Call, u32)> = vec![];
        let mut next = 0u32;
        let mut record =
            |number: u32, result: &Result<Vec<u8>, CallError>, ran: &HashMap<u32, usize>| {
                let times = ran.get(&number).copied().unwrap_or(0);
                assert!(times <= 1, "seed {seed}: ran {times} times");
                let name = match result {
                    Ok(body) => {
                        assert_eq!(body, &number.to_be_bytes(), "seed {seed}");
                        assert_eq!(times, 1, "seed {seed}");
                        "answered"
                    }
                    Err(CallError::Refused(_)) => {
                        assert_eq!(times, 1, "seed {seed}");
                        "refused"
                    }
                    Err(CallError::Unknown) => "unknown",
                    Err(e) => {
                        assert_eq!(times, 0, "seed {seed}: {e:?} for a call that ran");
                        "not run"
                    }
                };
                *told.entry(name).or_default() += 1;
            };
        let mut settled = vec![];
        // The last calls start at 6 s and may take 2 s, so all have ended by 8.5 s.
        for step in 0..1700u64 {
            let dice = step.wrapping_mul(seed * 2 + 1).wrapping_mul(0x9e37_79b9) >> 7;
            if step % 9 == 0 && step < 1200 {
                let within = Duration::from_millis([60, 150, 400, 2000][(dice % 4) as usize]);
                next += 1;
                match start(&mut w, &next.to_be_bytes(), within) {
                    Ok(answer) => waiting.push((next, answer)),
                    Err(e) => settled.push((next, Err(e))),
                }
            }
            if step % 500 == 400 {
                let now = w.now;
                let conn_peers: Vec<_> = w.nodes[0]
                    .hub
                    .with(now, |p, _, _| p.calls.peers.keys().copied().collect());
                for peer in conn_peers {
                    w.nodes[0].hub.disconnect(peer, 1);
                }
            }
            if step % 500 == 450 {
                w.dial(1);
            }
            pass(&mut w, STEP);
            for call in arrived(&mut w, 0) {
                // Some stay in the inbox for a while, as with a busy application.
                let wait = [0, 0, 20, 300][(call.request.id % 4) as usize];
                held.push((w.now + Duration::from_millis(wait), call));
            }
            let mut later = vec![];
            for (at, call) in std::mem::take(&mut held) {
                if at > w.now {
                    later.push((at, call));
                } else if call.take(w.now) {
                    let number = u32::from_be_bytes(call.body().try_into().unwrap());
                    *ran.entry(number).or_default() += 1;
                    if number % 7 == 0 {
                        let slow = w.now + Duration::from_millis(500);
                        working.push((slow, call, number));
                        continue;
                    }
                    match number % 5 {
                        0 => drop(call),
                        1 => {
                            let _ = reply(&mut w, &call, REFUSED, &1u16.to_be_bytes());
                        }
                        _ => {
                            let _ = reply(&mut w, &call, ANSWERED, &number.to_be_bytes());
                        }
                    }
                }
            }
            held = later;
            let now = w.now;
            for (_, call, number) in working.extract_if(.., |x| x.0 <= now) {
                let _ = reply(&mut w, &call, ANSWERED, &number.to_be_bytes());
            }
            waiting.retain_mut(|(number, answer)| match outcome(answer) {
                Some(result) => {
                    settled.push((*number, result));
                    false
                }
                None => true,
            });
        }
        assert!(
            waiting.is_empty(),
            "seed {seed}: {} never ended",
            waiting.len()
        );
        for (number, result) in &settled {
            record(*number, result, &ran);
        }
    }
    for name in ["answered", "refused", "unknown", "not run"] {
        assert!(
            told.get(name).copied().unwrap_or(0) > 20,
            "{name}: {told:?}"
        );
    }
}

#[test]
fn a_call_that_waits_too_long_in_the_inbox_did_not_run() {
    let mut w = good();
    let mut answer = start(&mut w, b"", Duration::from_secs(1)).unwrap();
    pass(&mut w, Duration::from_millis(900));
    // Before the caller gives up, although the application never looked.
    assert_eq!(outcome(&mut answer), Some(Err(CallError::NotRun)));
    let calls = arrived(&mut w, 0);
    assert!(calls[0].expired() && !calls[0].take(w.now));
}

#[test]
fn a_call_cannot_be_taken_after_its_deadline_even_before_the_part_looked() {
    let mut w = good();
    let _answer = start(&mut w, b"", Duration::from_secs(1)).unwrap();
    pass(&mut w, Duration::from_millis(100));
    let calls = arrived(&mut w, 0);
    assert!(!calls[0].take(w.now + Duration::from_secs(1)));
}

#[test]
fn a_deadline_without_a_word_is_unknown_and_a_late_answer_is_ignored() {
    let mut w = good();
    let mut answer = start(&mut w, b"", Duration::from_millis(500)).unwrap();
    pass(&mut w, Duration::from_millis(100));
    let calls = arrived(&mut w, 0);
    assert!(calls[0].take(w.now));
    pass(&mut w, Duration::from_millis(390));
    assert_eq!(outcome(&mut answer), None);
    pass(&mut w, Duration::from_millis(20));
    assert_eq!(outcome(&mut answer), Some(Err(CallError::Unknown)));
    reply(&mut w, &calls[0], ANSWERED, b"late").unwrap();
    pass(&mut w, Duration::from_millis(100));
    assert!(!disconnected(&w, 0) && !disconnected(&w, 1));
}

#[test]
fn a_dead_link_leaves_a_call_unknown() {
    let mut w = good();
    w.link.loss = 100;
    let mut short = start(&mut w, b"", Duration::from_secs(1)).unwrap();
    let mut long = start(&mut w, b"", Duration::from_secs(600)).unwrap();
    pass(&mut w, Duration::from_millis(1100));
    assert_eq!(outcome(&mut short), Some(Err(CallError::Unknown)));
    assert_eq!(outcome(&mut long), None);
    assert!(w.run(LONG, |w| disconnected(w, 1)));
    assert_eq!(outcome(&mut long), Some(Err(CallError::Unknown)));
    assert_eq!(
        start(&mut w, b"", LONG).err(),
        Some(CallError::NotConnected)
    );
}

#[test]
fn a_dropped_call_is_told_at_once() {
    let mut w = good();
    let mut taken = start(&mut w, b"", LONG).unwrap();
    let mut untaken = start(&mut w, b"", LONG).unwrap();
    pass(&mut w, Duration::from_millis(100));
    let mut calls = arrived(&mut w, 0);
    assert!(calls[0].take(w.now));
    let copy = calls[0].clone();
    drop(calls.pop());
    drop(calls.pop());
    pass(&mut w, Duration::from_millis(150));
    assert_eq!(outcome(&mut untaken), Some(Err(CallError::NotRun)));
    assert_eq!(outcome(&mut taken), None, "a clone is still alive");
    drop(copy);
    pass(&mut w, Duration::from_millis(150));
    assert_eq!(outcome(&mut taken), Some(Err(CallError::Unknown)));
}

#[test]
fn cancelled_calls_count_until_the_callee_is_done_with_them() {
    let mut w = world(1, Link::good(), limit(2));
    for _ in 0..2 {
        drop(start(&mut w, b"", LONG).unwrap());
    }
    assert_eq!(start(&mut w, b"", LONG).err(), Some(CallError::TooMany));
    pass(&mut w, Duration::from_millis(100));
    let calls = arrived(&mut w, 0);
    assert!(calls[0].take(w.now));
    assert_eq!(start(&mut w, b"", LONG).err(), Some(CallError::TooMany));
    reply(&mut w, &calls[0], ANSWERED, b"").unwrap();
    pass(&mut w, Duration::from_millis(100));
    assert!(start(&mut w, b"", LONG).is_ok());
    assert_eq!(start(&mut w, b"", LONG).err(), Some(CallError::TooMany));
    pass(&mut w, Duration::from_millis(100));
    assert!(!disconnected(&w, 0));
}

#[test]
fn a_peer_over_the_limit_is_cut_off() {
    let mut w = world(1, Link::good(), limit(2));
    for id in 0..3u32 {
        let mut message = vec![REQUEST];
        message.extend(id.to_be_bytes());
        message.extend([0, 1, 0, 0, 0xff, 0xff]);
        w.nodes[1].hub.inject(Channel::Calls, &message);
    }
    assert!(w.run(LONG, |w| disconnected(w, 0)));
}

#[test]
fn bodies_have_a_limit_and_nothing_over_it_is_sent() {
    let mut w = good();
    let big = vec![0; MAX_CALL_BODY + 1];
    assert_eq!(start(&mut w, &big, LONG).err(), Some(CallError::TooLarge));
    assert!(start(&mut w, &big[1..], LONG).is_ok());
    assert_eq!(
        start(&mut w, b"", Duration::ZERO).err(),
        Some(CallError::NotRun)
    );
}

#[test]
fn large_bodies_in_both_directions_never_overflow_the_engine() {
    for seed in crate::sim::seeds(3) {
        let mut w = world(seed, Link::bad(20), Limits::default());
        let big = vec![3; MAX_CALL_BODY];
        let mut waiting = vec![];
        let mut refused = 0;
        for _ in 0..64 {
            match start(&mut w, b"", Duration::from_secs(600)) {
                Ok(answer) => waiting.push(answer),
                Err(e) => panic!("{e:?}"),
            }
        }
        // Every call is answered as soon as it is shown, which is far more at once than
        // the engine would queue.
        let mut answered = 0;
        for _ in 0..60_000 {
            pass(&mut w, STEP);
            for call in arrived(&mut w, 0) {
                assert!(call.take(w.now));
                reply(&mut w, &call, ANSWERED, &big).unwrap();
            }
            waiting.retain_mut(|a| match outcome(a) {
                Some(r) => {
                    assert_eq!(r.map(|b| b.len()), Ok(MAX_CALL_BODY));
                    answered += 1;
                    false
                }
                None => true,
            });
            if waiting.is_empty() {
                break;
            }
        }
        assert_eq!(answered, 64, "seed {seed}");
        assert!(!disconnected(&w, 0) && !disconnected(&w, 1));
        // Requests are refused here rather than overflow the engine there.
        for _ in 0..64 {
            refused += usize::from(start(&mut w, &big, LONG).err() == Some(CallError::TooMany));
        }
        assert_eq!(refused, 62);
        pass(&mut w, Duration::from_secs(10));
        assert!(!disconnected(&w, 0) && !disconnected(&w, 1));
    }
}

#[test]
fn a_peer_that_never_says_what_it_saw_cannot_make_us_hold_more_than_the_limit() {
    let mut calls = Calls::new(Role::Server, &limit(4));
    let peer = PeerId(1);
    let now = Instant::now();
    let mut out = Out::default();
    calls.came(now, peer, &agreed(), &mut out);
    let mut refused_at = None;
    for id in 0..20 {
        let mut body = id_bytes(id);
        body.extend([0, 1, 0, 0, 0xff, 0xff]);
        if calls.receive(now, peer, REQUEST, &body, &mut out).is_err() {
            refused_at = Some(id);
            break;
        }
        let Some(Event::Call(call)) = out.events.pop() else {
            panic!("no call");
        };
        let big = response(id, ANSWERED, &[0; MAX_CALL_BODY]);
        calls.finish(&call, now, big, &mut out).unwrap();
    }
    // Two answers left within the window, then four are held.
    assert_eq!(refused_at, Some(6));
    assert_eq!(calls.peers[&peer].held.len(), 4);
}

fn agreed() -> Agreed {
    Agreed {
        version: 1,
        features: 0,
        message: 1000,
        calls: 4,
        state_keys: 0,
        state_bytes: 0,
    }
}
fn id_bytes(id: u32) -> Vec<u8> {
    id.to_be_bytes().to_vec()
}

#[test]
fn malformed_messages_end_the_session() {
    let now = Instant::now();
    let peer = PeerId(1);
    let fresh = || {
        let mut calls = Calls::new(Role::Server, &Limits::default());
        let mut out = Out::default();
        calls.came(now, peer, &agreed(), &mut out);
        // One call of ours with id 0, so that there is something to answer.
        let answer = calls.start(now, Some(peer), 1, b"x", now + LONG, &mut out);
        (calls, out, answer.unwrap())
    };
    let receive = |kind: u8, body: &[u8]| {
        let (mut calls, mut out, _answer) = fresh();
        calls.receive(now, peer, kind, body, &mut out)
    };
    let request = [0, 0, 0, 0, 0, 1, 0, 0, 1, 0];
    let refused = [0, 0, 0, 0, REFUSED, 0, 9];
    let seen = [0, 0, 0, 1];
    for (kind, whole) in [
        (REQUEST, &request[..]),
        (RESPONSE, &refused[..]),
        (SEEN, &seen[..]),
    ] {
        assert_eq!(receive(kind, whole), Ok(()), "{kind:x}");
        for n in 0..whole.len() {
            assert_eq!(
                receive(kind, &whole[..n]),
                Err(Violation),
                "{kind:x}, {n} bytes"
            );
        }
    }
    let mut big_request = request.to_vec();
    big_request.resize(10 + MAX_CALL_BODY + 1, 0);
    let mut big_answer = vec![0, 0, 0, 0, ANSWERED];
    big_answer.resize(5 + MAX_CALL_BODY + 1, 0);
    let bad: [(u8, &[u8]); 9] = [
        (REQUEST, &big_request),
        (RESPONSE, &big_answer),
        (RESPONSE, &[0, 0, 0, 1, ANSWERED]), // an id that we never used
        (RESPONSE, &[0, 0, 0, 0, 4]),
        (RESPONSE, &[0, 0, 0, 0, NOT_RUN, 0]),
        (RESPONSE, &[0, 0, 0, 0, DROPPED, 0]),
        (RESPONSE, &[0, 0, 0, 0, REFUSED, 0, 9, 0]),
        (SEEN, &[0, 0, 1, 0]), // more than we sent
        (0x33, &[]),
    ];
    for (kind, body) in bad {
        assert_eq!(receive(kind, body), Err(Violation), "{kind:x} {body:?}");
    }
    // An id comes once, and a second response is ignored.
    let (mut calls, mut out, mut answer) = fresh();
    assert_eq!(
        calls.receive(now, peer, REQUEST, &request, &mut out),
        Ok(())
    );
    assert_eq!(
        calls.receive(now, peer, REQUEST, &request, &mut out),
        Err(Violation)
    );
    let done = [0, 0, 0, 0, ANSWERED, 5];
    assert_eq!(calls.receive(now, peer, RESPONSE, &done, &mut out), Ok(()));
    assert_eq!(
        calls.receive(now, peer, RESPONSE, &refused, &mut out),
        Ok(())
    );
    assert_eq!(outcome(&mut answer), Some(Ok(vec![5])));
}

#[test]
fn a_server_that_names_nobody_sends_nothing() {
    let mut w = good();
    let now = w.now;
    let none = w.nodes[0].hub.with(now, |parts, now, out| {
        parts.calls.start(now, None, 1, b"", now + LONG, out)
    });
    assert_eq!(none.err(), Some(CallError::NotConnected));
}

// ---- over real nodes ----

async fn soon<T>(f: impl Future<Output = T>) -> T {
    let result = tokio::time::timeout(Duration::from_secs(20), f).await;
    result.expect("stuck")
}
async fn pair() -> (Node, Node) {
    let (s, c) = (Identity::generate().unwrap(), Identity::generate().unwrap());
    let (key, limits) = (s.public(), Limits::default());
    let local = "127.0.0.1:0".parse().unwrap();
    let server = Node::listen(local, s, [c.public()], limits).await.unwrap();
    let client = Node::connect(server.local_addr(), key, c, limits);
    (server, soon(client).await.unwrap())
}
async fn next_call(node: &mut Node) -> Call {
    loop {
        if let Event::Call(call) = soon(node.next()).await.unwrap() {
            return call;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn real_nodes_answer_out_of_order_from_other_tasks() {
    let (mut server, client) = pair().await;
    let first = tokio::spawn(client.call(1, b"first", LONG));
    let second = tokio::spawn(client.call(2, b"second", LONG));
    let mut calls = [next_call(&mut server).await, next_call(&mut server).await];
    calls.sort_by_key(Call::method);
    let [one, two] = calls;
    assert!(one.time_left() > Duration::from_secs(20));
    let copy = two.clone();
    tokio::spawn(async move { two.answer(b"2").await })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(soon(second).await.unwrap(), Ok(b"2".to_vec()));
    assert_eq!(copy.refuse(1).await, Err(AnswerError::Gone));
    tokio::spawn(async move { one.refuse(3).await })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(soon(first).await.unwrap(), Err(CallError::Refused(3)));
}

#[tokio::test]
async fn a_real_server_can_call_its_client() {
    let (mut server, mut client) = pair().await;
    let Event::Connected { peer, .. } = soon(server.next()).await.unwrap() else {
        panic!("not connected");
    };
    let answer = tokio::spawn(server.call_peer(peer, 5, b"ping", LONG));
    next_call(&mut client).await.answer(b"pong").await.unwrap();
    assert_eq!(soon(answer).await.unwrap(), Ok(b"pong".to_vec()));
    let big = vec![0; MAX_CALL_BODY + 1];
    assert_eq!(client.call(1, &big, LONG).await, Err(CallError::TooLarge));
    let answer = tokio::spawn(client.call(1, b"", LONG));
    let call = next_call(&mut server).await;
    assert_eq!(call.answer(&big).await, Err(AnswerError::TooLarge));
    assert_eq!(soon(answer).await.unwrap(), Err(CallError::Unknown));
}

#[tokio::test]
async fn real_nodes_tell_of_dropped_stale_and_lost_calls() {
    let (mut server, client) = pair().await;
    let dropped = tokio::spawn(client.call(1, b"", LONG));
    drop(next_call(&mut server).await);
    assert_eq!(soon(dropped).await.unwrap(), Err(CallError::Unknown));

    // The server does not look while this one waits, and never sees it afterwards.
    let stale = client.call(2, b"", Duration::from_millis(400));
    assert_eq!(soon(stale).await, Err(CallError::NotRun));
    let fresh = tokio::spawn(client.call(3, b"", LONG));
    let call = next_call(&mut server).await;
    assert_eq!(call.method(), 3);
    server.close().await;
    assert_eq!(soon(fresh).await.unwrap(), Err(CallError::Unknown));
    assert_eq!(call.answer(b"").await, Err(AnswerError::Gone));
}

#[test]
fn what_a_silent_caller_makes_us_hold_is_bounded() {
    for size in [0, 1000, MAX_CALL_BODY] {
        let mut calls = Calls::new(Role::Server, &limit(1000));
        let (peer, now, mut out) = (PeerId(1), Instant::now(), Out::default());
        let agreed = Agreed {
            calls: 1000,
            state_keys: 0,
            state_bytes: 0,
            ..agreed()
        };
        calls.came(now, peer, &agreed, &mut out);
        for id in 0u32..1000 {
            let mut body = id_bytes(id);
            body.extend([0, 1, 0, 0, 0xff, 0xff]);
            body.resize(10 + size, 0);
            if calls.receive(now, peer, REQUEST, &body, &mut out).is_err() {
                break;
            }
            for event in std::mem::take(&mut out.events) {
                if let Event::Call(call) = event {
                    let message = response(call.request.id, ANSWERED, &[0; MAX_CALL_BODY]);
                    calls.finish(&call, now, message, &mut out).unwrap();
                }
            }
            let p = &calls.peers[&peer];
            let held: usize = p.held.iter().map(Vec::len).sum();
            let queued: usize = p.queued.iter().map(|q| q.body.len()).sum();
            assert_eq!((held, queued), (p.held_bytes, p.queued_bytes));
            // Those that are not run get six bytes each.
            assert!(held + queued <= HOLD_ANSWERS + HOLD_REQUESTS + 6 * 1000);
        }
    }
}

#[test]
fn only_so_many_calls_run_at_once_and_the_rest_wait_or_are_not_run() {
    let mut w = world(1, Link::good(), limit(100));
    let mut answers: Vec<_> = (0..71)
        .map(|i| {
            let within = if i < 66 { LONG } else { Duration::from_secs(1) };
            start(&mut w, &[i], within).unwrap()
        })
        .collect();
    pass(&mut w, Duration::from_millis(100));
    let mut shown = arrived(&mut w, 0);
    assert_eq!(shown.len(), RUNNING);
    assert!(shown.iter().all(|c| c.take(w.now)));
    // Those that wait too long are told that they were not run, and are never shown.
    pass(&mut w, Duration::from_secs(1));
    for answer in &mut answers[66..] {
        assert_eq!(outcome(answer), Some(Err(CallError::NotRun)));
    }
    assert!(arrived(&mut w, 0).is_empty());
    // Room that comes free goes to the oldest that waits.
    reply(&mut w, &shown.remove(0), ANSWERED, b"").unwrap();
    pass(&mut w, Duration::from_millis(100));
    let next = arrived(&mut w, 0);
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].body(), [64]);
}

#[test]
fn requests_that_cannot_wait_here_are_not_run() {
    let mut w = world(1, Link::good(), limit(100));
    let big = vec![0; MAX_CALL_BODY];
    let mut answers = vec![];
    let mut shown = 0;
    let mut held = vec![];
    for _ in 0..RUNNING + 11 {
        answers.push(start(&mut w, &big, LONG).unwrap());
        pass(&mut w, Duration::from_millis(100));
        for call in arrived(&mut w, 0) {
            assert!(call.take(w.now));
            shown += 1;
            held.push(call);
        }
    }
    // 64 are with the application and 4 wait. The other 7 are refused unseen.
    let refused = answers
        .iter_mut()
        .filter_map(outcome)
        .filter(|r| *r == Err(CallError::NotRun))
        .count();
    assert_eq!((shown, refused), (RUNNING, 7));
    assert!(!disconnected(&w, 0));
}

#[test]
fn both_sides_can_fill_the_channel_on_a_lossy_link() {
    let mut shown = 0;
    for seed in crate::sim::seeds(9) {
        let mut w = world(seed, Link::good(), Limits::default());
        w.link = Link::bad(20);
        let now = w.now;
        let client = w.nodes[0].hub.with(now, |p, _, _| {
            *p.calls.peers.keys().next().expect("a client")
        });
        let big = vec![3; MAX_CALL_BODY];
        for _ in 0..1000 {
            for (node, to) in [(0, Some(client)), (1, None)] {
                let now = w.now;
                let _ = w.nodes[node].hub.with(now, |p, now, out| {
                    p.calls.start(now, to, 1, &big, now + LONG, out)
                });
            }
            pass(&mut w, STEP);
            for node in 0..2 {
                for call in arrived(&mut w, node) {
                    shown += 1;
                    if call.take(w.now) {
                        let now = w.now;
                        let message = response(call.request.id, ANSWERED, &big);
                        let _ = w.nodes[node]
                            .hub
                            .with(now, |p, now, out| p.calls.finish(&call, now, message, out));
                    }
                }
            }
            assert!(!disconnected(&w, 0) && !disconnected(&w, 1), "seed {seed}");
        }
    }
    assert!(shown > 40, "{shown}");
}

/// After a loss the callee says what it saw before the engine hears that it arrived.
#[test]
fn many_calls_on_a_fast_line_with_loss_do_not_end_the_session() {
    let mut answered = 0;
    for seed in crate::sim::seeds(10) {
        let link = Link {
            delay: Duration::from_micros(250),
            loss: 3,
            ..Link::good()
        };
        let mut w = world(seed, link, limit(64));
        let mut waiting = vec![];
        for _ in 0..1000 {
            while let Ok(answer) = start(&mut w, &[7; 14_000], LONG) {
                waiting.push(answer);
            }
            w.run(Duration::from_micros(200), |_| false);
            assert!(!disconnected(&w, 1), "seed {seed}");
            for call in arrived(&mut w, 0) {
                assert!(call.take(w.now));
                reply(&mut w, &call, ANSWERED, b"").unwrap();
            }
            let before = waiting.len();
            waiting.retain_mut(|a| outcome(a).is_none());
            answered += before - waiting.len();
        }
    }
    assert!(answered > 1000, "{answered}");
}

/// Each call that is on the way counts, and none comes twice, whatever the order.
#[test]
fn ids_may_come_in_any_order_but_only_once() {
    let mut p = Peer::default();
    // Of four at once.
    assert!(p.fresh(2, 4));
    assert_eq!(p.missing, [0, 1].into());
    assert!(!p.fresh(2, 4), "a repeat");
    assert!(p.fresh(3, 4));
    // Nobody waits for 2 and 3 any more, but 0, 1, 4, 5 and 6 would be five at once.
    assert!(!p.fresh(6, 4));
    assert!(p.fresh(0, 4));
    assert!(!p.fresh(0, 4), "a repeat of one that was late");
    assert!(p.fresh(1, 4));
    assert!(p.missing.is_empty());
    assert!(!p.fresh(u32::MAX, 4), "far ahead");
    assert!(p.fresh(4, 4));
}

/// The time that small calls beside some larger ones take on a lossy way, shortest first.
fn beside_large_ones(old: Option<usize>) -> Vec<Duration> {
    let mut times = vec![];
    for seed in 1..4 {
        let link = Link {
            delay: Duration::from_millis(50),
            loss: 3,
            ..Link::good()
        };
        let mut w = World::new(seed, 1, link);
        if let Some(old) = old {
            w.nodes[old].hub.without(LOOSE_CALLS);
        }
        w.dial(1);
        assert!(w.run(LONG, |w| w.nodes.iter().all(|n| !n.events.is_empty())));
        let (mut waiting, mut answered) = (vec![], 0);
        for n in 0..4000 {
            if n % 4 == 0 {
                let large = n % 20 == 0;
                let body = vec![1; if large { 20_000 } else { 50 }];
                waiting.push((w.now, start(&mut w, &body, LONG).unwrap(), large));
            }
            pass(&mut w, STEP);
            for call in arrived(&mut w, 0) {
                assert!(call.take(w.now));
                reply(&mut w, &call, ANSWERED, call.body()).unwrap();
            }
            waiting.retain_mut(|(at, answer, large)| {
                let Some(result) = outcome(answer) else {
                    return true;
                };
                let size = if *large { 20_000 } else { 50 };
                assert_eq!(result.unwrap().len(), size);
                answered += 1;
                if !*large {
                    times.push(w.now - *at);
                }
                false
            });
        }
        assert!(answered > 900, "{answered}");
        assert!(!disconnected(&w, 1));
    }
    times.sort();
    times
}

#[test]
fn a_lost_call_does_not_hold_up_the_others() {
    let late = |times: Vec<Duration>| times[times.len() * 95 / 100];
    let new = late(beside_large_ones(None));
    // With one from before, all still arrive, but in order.
    let old = [0, 1].map(|old| late(beside_large_ones(Some(old))));
    println!("95 % of the calls within {new:?}, and {old:?} if one side is old");
    assert!(new < Duration::from_millis(130), "{new:?}");
    assert!(old.iter().all(|o| *o > new), "{old:?}");
}
