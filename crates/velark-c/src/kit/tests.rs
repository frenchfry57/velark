//! Again as another language sees it.
use super::*;
use crate::tests::compare;
use std::{
    collections::VecDeque,
    mem::{offset_of, size_of},
    ptr::{null, null_mut},
    time::Instant,
};

fn text(s: &str) -> (*const c_void, usize) {
    (s.as_ptr().cast(), s.len())
}
/// An event with copies of what it points to.
#[derive(Debug)]
struct Seen {
    raw: RawKitEvent,
    data: Vec<u8>,
    name: Vec<u8>,
}
impl std::fmt::Debug for RawKitEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "kind {} error {} room {}",
            self.kind, self.error, self.room
        )
    }
}
/// A node, freed at the end.
struct Owned {
    node: *mut Node,
    /// Events that came while another one was wanted.
    passed: VecDeque<Seen>,
}
impl Owned {
    fn next(&mut self, wait_ms: u32) -> Option<Seen> {
        let mut raw = RawKitEvent::new(0);
        // SAFETY: the node lives until `drop`, and events are copied before the next call.
        unsafe {
            let got = velark_node_next(self.node, wait_ms, &mut raw);
            assert!(got >= 0, "{got}");
            (got == 1).then(|| Seen {
                raw,
                data: std::slice::from_raw_parts(raw.data, raw.len).to_vec(),
                name: std::slice::from_raw_parts(raw.name, raw.name_len).to_vec(),
            })
        }
    }
    /// The next event of this kind.
    fn wait(&mut self, kind: u32) -> Seen {
        if let Some(at) = self.passed.iter().position(|e| e.raw.kind == kind) {
            return self.passed.remove(at).unwrap();
        }
        let end = Instant::now() + Duration::from_secs(10);
        while Instant::now() < end {
            match self.next(100) {
                Some(e) if e.raw.kind == kind => return e,
                Some(e) => self.passed.push_back(e),
                None => {}
            }
        }
        panic!("no event {kind}, only {:?}", self.passed);
    }
    fn send(&self, room: u64, data: &str) {
        let (at, len) = text(data);
        // SAFETY: the node lives.
        assert_eq!(unsafe { velark_room_send(self.node, room, at, len) }, 0);
    }
    fn join(&self, name: &str, ticket: &str) -> u32 {
        let ((name, n), (ticket, t)) = (text(name), text(ticket));
        let mut request = 0;
        // SAFETY: the node lives, and lengths are right.
        let asked = unsafe { velark_node_join(self.node, name, n, ticket, t, &mut request) };
        assert_eq!(asked, 0);
        request
    }
    /// Let the next one in.
    fn admit(&mut self) -> (u64, u32) {
        let ask = self.wait(VELARK_KIT_JOIN_REQUEST);
        let (mut room, mut member) = (0, 0);
        // SAFETY: the node lives.
        let done = unsafe { velark_node_admit(self.node, ask.raw.request, &mut room, &mut member) };
        assert_eq!(done, 0);
        (room, member)
    }
}
impl Drop for Owned {
    fn drop(&mut self) {
        // SAFETY: opened by us, and freed only here.
        unsafe { velark_node_free(self.node) }
    }
}
fn identity() -> ([u8; 32], [u8; 32]) {
    let id = Identity::generate().unwrap();
    (*id.private(), id.public())
}
fn listen(at: *const c_char, secret: &[u8; 32], keys: &[[u8; 32]]) -> Owned {
    let mut node = null_mut();
    // SAFETY: locals of the right type.
    unsafe {
        let config = velark_node_config_new(secret);
        for key in keys {
            assert_eq!(velark_node_config_allow(config, key), 0);
        }
        assert_eq!(velark_node_listen(config, at, &mut node), 0);
        velark_node_config_free(config);
    }
    let passed = VecDeque::new();
    Owned { node, passed }
}
/// A server and so many clients, which are all connected.
fn nodes(clients: usize) -> (Owned, Vec<Owned>) {
    let (secret, server_key) = identity();
    let theirs: Vec<_> = (0..clients).map(|_| identity()).collect();
    let keys: Vec<_> = theirs.iter().map(|(_, key)| *key).collect();
    let mut server = listen(c"127.0.0.1:0".as_ptr(), &secret, &keys);
    let mut at = [0; 64];
    // SAFETY: locals of the right type.
    let clients = theirs.iter().map(|(secret, _)| unsafe {
        let mut node = null_mut();
        let config = velark_node_config_new(secret);
        assert_eq!(
            velark_node_local_address(server.node, at.as_mut_ptr(), 64),
            0
        );
        assert_eq!(
            velark_node_connect(config, at.as_ptr(), &server_key, &mut node),
            0
        );
        velark_node_config_free(config);
        let passed = VecDeque::new();
        let mut client = Owned { node, passed };
        assert_eq!(client.wait(VELARK_KIT_CONNECTED).raw.key, server_key);
        client
    });
    let clients: Vec<_> = clients.collect();
    for _ in &clients {
        assert!(keys.contains(&server.wait(VELARK_KIT_CONNECTED).raw.key));
    }
    (server, clients)
}
/// One client in a room. Returns the number of the room at both ends, and who it is.
fn in_room(server: &mut Owned, client: &mut Owned) -> (u64, u64, u32) {
    let request = client.join("hall", "please");
    let (room, member) = server.admit();
    let joined = client.wait(VELARK_KIT_JOINED).raw;
    assert_eq!((joined.request, joined.member), (request, member));
    (room, joined.room, member)
}

#[test]
fn a_room_with_words_and_state() {
    let (mut server, mut clients) = nodes(2);
    let request = clients[0].join("hall", "please");
    let ask = server.wait(VELARK_KIT_JOIN_REQUEST);
    assert_eq!(
        (&ask.name[..], &ask.data[..]),
        (&b"hall"[..], &b"please"[..])
    );
    // SAFETY: the nodes live in all of this.
    unsafe {
        assert_eq!(velark_node_turn_away(server.node, ask.raw.request, 42), 0);
        let gone = velark_node_turn_away(server.node, ask.raw.request, 42);
        assert_eq!(gone, VELARK_ERROR_GONE);
    }
    let no = clients[0].wait(VELARK_KIT_JOIN_FAILED).raw;
    assert_eq!(
        (no.request, no.error, no.code),
        (request, VELARK_ERROR_REFUSED, 42)
    );

    let [a, b] = &mut clients[..] else { panic!() };
    let (room, at_a, who_a) = in_room(&mut server, a);
    let (value, len) = text("red");
    // SAFETY: as above.
    unsafe { assert_eq!(velark_room_set(server.node, room, 7, value, len), 0) };
    let (same, at_b, who_b) = in_room(&mut server, b);
    assert_eq!(same, room);
    for client in [&mut *a, &mut *b] {
        let state = client.wait(VELARK_KIT_STATE);
        assert_eq!((state.raw.item, state.raw.value), (7, 0));
        assert_eq!(state.data, b"red");
    }
    let mut who = [0; 1];
    // SAFETY: as above.
    let all = unsafe { velark_room_members(a.node, at_a, who.as_mut_ptr(), 1) };
    assert_eq!((all, who), (2, [who_a]));

    a.send(at_a, "hi");
    let said = server.wait(VELARK_KIT_MESSAGE);
    assert_eq!((said.raw.room, said.raw.member), (room, who_a));
    let (data, len) = text("hi");
    // SAFETY: as above.
    unsafe {
        let node = server.node;
        assert_eq!(velark_room_send_to_others(node, room, who_a, data, len), 0);
        assert_eq!(
            velark_room_send_to(node, room, VELARK_SERVER, who_b, data, len),
            0
        );
        assert_eq!(velark_room_send_to(node, room, who_b, who_a, data, len), 0);
        assert_eq!(velark_room_remove(node, room, 7), 0);
        // It fails later, and says so.
        assert_eq!(velark_room_send(node, room + (1 << 16), data, len), 0);
    }
    for from in [who_a, VELARK_SERVER] {
        let heard = b.wait(VELARK_KIT_MESSAGE);
        assert_eq!((heard.raw.room, heard.raw.member), (at_b, from));
        assert_eq!(heard.data, b"hi");
    }
    assert_eq!(a.wait(VELARK_KIT_MESSAGE).raw.member, who_b);
    assert_eq!(a.wait(VELARK_KIT_STATE).raw.value, 1);
    let failed = server.wait(VELARK_KIT_FAILED).raw;
    assert_eq!(
        (failed.room, failed.error),
        (room + (1 << 16), VELARK_ERROR_GONE)
    );

    // What was said before leaving still arrives.
    b.send(at_b, "bye");
    // SAFETY: as above.
    unsafe {
        assert_eq!(velark_room_leave(b.node, at_b), 0);
        assert_eq!(velark_room_leave(b.node, at_b), VELARK_ERROR_GONE);
    }
    assert_eq!(server.wait(VELARK_KIT_MESSAGE).data, b"bye");
    assert_eq!(server.wait(VELARK_KIT_MEMBER_LEFT).raw.member, who_b);
    // Only now, or the server may hear of this one first.
    // SAFETY: the node lives.
    unsafe { assert_eq!(velark_room_kick(server.node, room, who_a, 9), 0) };
    let out = a.wait(VELARK_KIT_REMOVED).raw;
    assert_eq!((out.room, out.code), (at_a, 9));
}

#[test]
fn a_room_stays_until_it_is_closed() {
    let (mut server, mut clients) = nodes(1);
    let a = &mut clients[0];
    let (mut room, mut again, mut world) = (0, 0, 0);
    let ((name, n), (red, len)) = (text("hall"), text("red"));
    // SAFETY: the nodes live in all of this, and lengths are right.
    unsafe {
        let open = velark_node_open_room;
        assert_eq!(open(server.node, name, n, null_mut()), VELARK_ERROR_ARGUMENT);
        assert_eq!(open(server.node, name, 0, &mut room), VELARK_ERROR_ARGUMENT);
        let long = [b'x'; 65];
        let too_long = open(server.node, long.as_ptr().cast(), 65, &mut room);
        assert_eq!(too_long, VELARK_ERROR_ARGUMENT);
        assert_eq!(open(a.node, name, n, &mut room), VELARK_ERROR_WRONG_ROLE);
        assert_eq!(open(server.node, name, n, &mut room), 0);
        assert_eq!(open(server.node, name, n, &mut again), 0);
        assert_eq!(room, again);
        // Nobody is there yet.
        assert_eq!(velark_room_members(server.node, room, null_mut(), 0), 0);
        assert_eq!(velark_room_set(server.node, room, 7, red, len), 0);
        let opened = velark_room_open_stream(server.node, room, VELARK_STREAM_DATA, &mut world);
        assert_eq!(opened, 0);
    }
    let mut last = 0;
    for value in ["red", "blue"] {
        let (same, at_a, member) = in_room(&mut server, a);
        assert_eq!(same, room);
        assert!(member > last);
        last = member;
        assert_eq!(a.wait(VELARK_KIT_STATE).data, value.as_bytes());
        let (blue, len) = text("blue");
        // SAFETY: as above.
        unsafe {
            assert_eq!(velark_room_leave(a.node, at_a), 0);
            assert_eq!(server.wait(VELARK_KIT_MEMBER_LEFT).raw.member, member);
            assert_eq!(velark_room_set(server.node, room, 7, blue, len), 0);
        }
    }

    let (_, at_a, member) = in_room(&mut server, a);
    // SAFETY: as above.
    unsafe {
        assert_eq!(velark_stream_push(server.node, world, 5, 0, red, len), 0);
        assert_eq!(a.wait(VELARK_KIT_STREAM).data, b"red");
        assert_eq!(velark_room_close(a.node, at_a, 9), VELARK_ERROR_WRONG_ROLE);
        let bad_code = velark_room_close(server.node, room, 256);
        assert_eq!(bad_code, VELARK_ERROR_ARGUMENT);
        assert_eq!(velark_room_close(server.node, room, 9), 0);
        assert_eq!(velark_room_close(server.node, room, 9), VELARK_ERROR_GONE);
        let push = velark_stream_push(server.node, world, 6, 0, red, len);
        assert_eq!(push, VELARK_ERROR_GONE);
    }
    let out = a.wait(VELARK_KIT_REMOVED).raw;
    assert_eq!((out.room, out.code), (at_a, 9));
    let left = server.wait(VELARK_KIT_MEMBER_LEFT).raw;
    assert_eq!((left.room, left.member), (room, member));

    // The next one of this name is another room, without the state of the first.
    a.passed.clear();
    // SAFETY: as above.
    unsafe {
        let opened = velark_node_open_room(server.node, name, n, &mut again);
        assert_eq!(opened, 0);
        assert_ne!(room, again);
        assert_eq!(velark_room_set(server.node, again, 8, red, len), 0);
    }
    assert_eq!(in_room(&mut server, a).0, again);
    assert_eq!(a.wait(VELARK_KIT_STATE).raw.item, 8);
}

#[test]
fn nobody_hears_of_a_room_before_joining_it() {
    let (mut server, mut clients) = nodes(1);
    let client = &mut clients[0];
    for i in 0..50 {
        client.join(&format!("room {i}"), "");
        let (room, _) = server.admit();
        server.send(room, "welcome");
        let mut joined = None;
        loop {
            let Some(e) = client.next(5000) else {
                panic!("nothing came")
            };
            match e.raw.kind {
                VELARK_KIT_JOINED => joined = Some(e.raw.room),
                VELARK_KIT_MESSAGE | VELARK_KIT_MEMBER_JOINED => {
                    assert_eq!(Some(e.raw.room), joined);
                    if e.raw.kind == VELARK_KIT_MESSAGE {
                        break;
                    }
                }
                _ => {}
            }
        }
        // SAFETY: the node lives.
        unsafe { assert_eq!(velark_room_leave(client.node, joined.unwrap()), 0) };
    }
}

#[test]
fn calls_in_both_directions() {
    let (mut server, mut clients) = nodes(1);
    let client = &mut clients[0];
    let ask = |node: &Owned, peer, within| {
        let (data, len) = text("what?");
        let mut request = 0;
        // SAFETY: the node lives.
        let asked =
            unsafe { velark_node_call(node.node, peer, 3, data, len, within, &mut request) };
        assert_eq!(asked, 0);
        request
    };
    let request = ask(client, 0, 5000);
    let call = server.wait(VELARK_KIT_CALL);
    assert_eq!((call.raw.method, &call.data[..]), (3, &b"what?"[..]));
    let (data, len) = text("that");
    // SAFETY: the node lives.
    unsafe {
        let node = server.node;
        assert_eq!(velark_node_answer(node, call.raw.request, data, len), 0);
        let again = velark_node_answer(node, call.raw.request, data, len);
        assert_eq!(again, VELARK_ERROR_GONE);
    }
    let answer = client.wait(VELARK_KIT_ANSWER);
    assert_eq!(
        (answer.raw.request, &answer.data[..]),
        (request, &b"that"[..])
    );

    let request = ask(&server, call.raw.peer, 5000);
    let asked = client.wait(VELARK_KIT_CALL).raw.request;
    // SAFETY: the node lives.
    unsafe { assert_eq!(velark_node_refuse(client.node, asked, 500), 0) };
    let no = server.wait(VELARK_KIT_CALL_FAILED).raw;
    assert_eq!(
        (no.request, no.error, no.code),
        (request, VELARK_ERROR_REFUSED, 500)
    );
    // Nobody takes the first one, and nobody answers the second.
    // On a busy machine the word that it was not run may come too late.
    let not_run = (0..20).any(|_| {
        let request = ask(client, 0, 300);
        let late = client.wait(VELARK_KIT_CALL_FAILED).raw;
        assert_eq!(late.request, request);
        assert!([VELARK_ERROR_NOT_RUN, VELARK_ERROR_UNKNOWN].contains(&late.error));
        late.error == VELARK_ERROR_NOT_RUN
    });
    assert!(not_run);
    let request = ask(client, 0, 700);
    server.wait(VELARK_KIT_CALL);
    let late = client.wait(VELARK_KIT_CALL_FAILED).raw;
    assert_eq!((late.request, late.error), (request, VELARK_ERROR_UNKNOWN));
}

#[test]
fn state_for_one_is_not_heard_by_the_other() {
    let (mut server, mut clients) = nodes(2);
    let [a, b] = &mut clients[..] else { panic!() };
    let (room, _, who_a) = in_room(&mut server, a);
    let (_, _, who_b) = in_room(&mut server, b);
    let (data, len) = text("ace");
    // SAFETY: the nodes live, and the lists are as long as said.
    unsafe {
        let set = |item, who: *const u32, count| {
            velark_room_set_for(server.node, room, item, data, len, who, count)
        };
        assert_eq!(set(1, null_mut(), 1), VELARK_ERROR_ARGUMENT);
        assert_eq!(set(1, &who_b, usize::MAX), VELARK_ERROR_TOO_LARGE);
        assert_eq!(set(1, null_mut(), 0), 0);
        assert_eq!(set(2, &who_b, 1), 0);
        let seen = b.wait(VELARK_KIT_STATE);
        assert_eq!((seen.raw.item, &seen.data[..]), (2, &b"ace"[..]));
        // It would have heard of the others first.
        assert_eq!(set(3, &who_a, 1), 0);
        assert_eq!(a.wait(VELARK_KIT_STATE).raw.item, 3);
        assert_eq!(set(2, [who_a, who_b].as_ptr(), 2), 0);
        assert_eq!(a.wait(VELARK_KIT_STATE).raw.item, 2);
    }
}

#[test]
fn streams_reach_the_others() {
    let (mut server, mut clients) = nodes(2);
    let [a, b] = &mut clients[..] else { panic!() };
    let (_, at_a, who_a) = in_room(&mut server, a);
    let (_, at_b, _) = in_room(&mut server, b);
    let mut stream = 0;
    let (data, len) = text("x=1");
    // SAFETY: the nodes live.
    unsafe {
        let open = |kind, into| velark_room_open_stream(a.node, at_a, kind, into);
        assert_eq!(open(9, &mut stream), VELARK_ERROR_ARGUMENT);
        assert_eq!(open(VELARK_STREAM_DATA, &mut stream), 0);
        assert_eq!(velark_stream_push(a.node, stream, 1500, 0, data, len), 0);
    }
    let opened = b.wait(VELARK_KIT_STREAM_OPENED).raw;
    assert_eq!((opened.room, opened.member), (at_b, who_a));
    assert_eq!(opened.stream_kind, VELARK_STREAM_DATA);
    let frame = b.wait(VELARK_KIT_STREAM);
    assert_eq!((frame.raw.value, &frame.data[..]), (1500, &b"x=1"[..]));
    // SAFETY: the nodes live.
    unsafe {
        assert_eq!(velark_stream_close(a.node, stream), 0);
        assert_eq!(velark_stream_close(a.node, stream), VELARK_ERROR_GONE);
        let push = velark_stream_push(a.node, stream, 0, 0, data, len);
        assert_eq!(push, VELARK_ERROR_GONE);
    }
    b.wait(VELARK_KIT_STREAM_CLOSED);
}

#[test]
fn a_server_hears_input_and_answers_each_alone() {
    let (mut server, mut clients) = nodes(2);
    let [a, b] = &mut clients[..] else { panic!() };
    let (room, at_a, who_a) = in_room(&mut server, a);
    in_room(&mut server, b);
    let (data, len) = text("left");
    let [mut input, mut view, mut world] = [0; 3];
    // SAFETY: the nodes live.
    unsafe {
        let hear = |node, at, kind, how| velark_room_hear(node, at, kind, how);
        let (kind, alone) = (VELARK_STREAM_DATA, VELARK_HEAR_ALONE);
        assert_eq!(hear(server.node, room, 9, alone), VELARK_ERROR_ARGUMENT);
        assert_eq!(hear(server.node, room, kind, 3), VELARK_ERROR_ARGUMENT);
        assert_eq!(hear(server.node, 99, kind, alone), VELARK_ERROR_GONE);
        assert_eq!(hear(a.node, at_a, kind, alone), VELARK_ERROR_GONE);
        assert_eq!(hear(server.node, room, kind, alone), 0);
        let opened = velark_room_open_stream(a.node, at_a, kind, &mut input);
        assert_eq!(opened, 0);
        assert_eq!(velark_stream_push(a.node, input, 7, 0, data, len), 0);
    }
    let press = server.wait(VELARK_KIT_STREAM);
    assert_eq!((press.raw.room, press.raw.member), (room, who_a));
    assert_eq!((press.raw.value, &press.data[..]), (7, &b"left"[..]));
    // SAFETY: the nodes live.
    unsafe {
        let to =
            |member, kind, into| velark_room_open_stream_to(server.node, room, member, kind, into);
        assert_eq!(to(99, VELARK_STREAM_DATA, &mut view), VELARK_ERROR_GONE);
        let video = to(who_a, VELARK_STREAM_VIDEO, &mut view);
        assert_eq!(video, VELARK_ERROR_UNSUPPORTED);
        assert_eq!(
            to(who_a, VELARK_STREAM_DATA, null_mut()),
            VELARK_ERROR_ARGUMENT
        );
        assert_eq!(to(who_a, VELARK_STREAM_DATA, &mut view), 0);
        let all = velark_room_open_stream(server.node, room, VELARK_STREAM_DATA, &mut world);
        assert_eq!(all, 0);
        assert_eq!(velark_stream_push(server.node, view, 8, 0, data, len), 0);
    }
    let seen = a.wait(VELARK_KIT_STREAM).raw;
    assert_eq!((seen.member, seen.value), (VELARK_SERVER, 8));
    // SAFETY: the node lives.
    unsafe { assert_eq!(velark_stream_push(server.node, world, 9, 0, data, len), 0) };
    // Nothing of the input or of the view came to the other one before this.
    let only = b.wait(VELARK_KIT_STREAM).raw;
    assert_eq!((only.member, only.value), (VELARK_SERVER, 9));
}

#[test]
fn a_server_chooses_who_hears_whom() {
    const DATA: u32 = VELARK_STREAM_DATA;
    let (mut server, mut clients) = nodes(3);
    let [a, b, c] = &mut clients[..] else {
        panic!()
    };
    let (room, at_a, who_a) = in_room(&mut server, a);
    let (_, _, who_b) = in_room(&mut server, b);
    let (_, _, who_c) = in_room(&mut server, c);
    let (mut voice, mut world) = (0, 0);
    let node = server.node;
    let hear_too = || {
        // SAFETY: the node lives.
        unsafe { velark_room_hear(node, room, DATA, VELARK_HEAR_TOO) }
    };
    let route = |stream: Option<(u32, u32)>, route, to: &[u32]| {
        // SAFETY: the node lives.
        unsafe {
            let (at, n) = (to.as_ptr(), to.len());
            let routed = match stream {
                Some((who, id)) => velark_room_route_stream(node, room, who, id, route, at, n),
                None => velark_room_route(node, room, who_a, route, at, n),
            };
            assert_eq!(routed, 0);
        }
        // This one is asked, so what was queued before it is done.
        assert_eq!(hear_too(), 0);
    };
    let push = |node, stream, at| {
        // SAFETY: the node lives.
        unsafe { assert_eq!(velark_stream_push(node, stream, at, 0, null(), 0), 0) }
    };
    assert_eq!(hear_too(), 0);
    // SAFETY: the node lives.
    unsafe { assert_eq!(velark_room_open_stream(a.node, at_a, DATA, &mut voice), 0) };
    let heard = |by: &mut Owned| by.wait(VELARK_KIT_STREAM).raw.value;

    push(a.node, voice, 1);
    let id = server.wait(VELARK_KIT_STREAM).raw.stream;
    assert_eq!((heard(b), heard(c)), (1, 1));
    // Each frame has passed the server before the next route.
    route(None, VELARK_ROUTE_ONLY, &[who_b]);
    push(a.node, voice, 2);
    assert_eq!((heard(&mut server), heard(b)), (2, 2));
    route(None, VELARK_ROUTE_ONLY, &[]);
    push(a.node, voice, 3);
    assert_eq!(heard(&mut server), 3);
    route(None, VELARK_ROUTE_EVERYONE, &[who_b]);
    push(a.node, voice, 4);
    assert_eq!((heard(&mut server), heard(b), heard(c)), (4, 4, 4));
    // One stream apart from what its member has.
    route(Some((who_a, id)), VELARK_ROUTE_ONLY, &[who_c]);
    push(a.node, voice, 5);
    assert_eq!((heard(&mut server), heard(c)), (5, 5));
    route(Some((who_a, id)), VELARK_ROUTE_EVERYONE, &[]);
    push(a.node, voice, 6);
    assert_eq!((heard(b), heard(c)), (6, 6));

    // SAFETY: the node lives.
    unsafe { assert_eq!(velark_room_open_stream(node, room, DATA, &mut world), 0) };
    route(Some((VELARK_SERVER, world)), VELARK_ROUTE_ONLY, &[who_c]);
    push(node, world, 7);
    assert_eq!(heard(c), 7);
    route(Some((VELARK_SERVER, world)), VELARK_ROUTE_EVERYONE, &[]);
    push(node, world, 8);
    assert_eq!((heard(a), heard(b), heard(c)), (8, 8, 8));

    // SAFETY: the node lives, and nothing reads what is not there.
    unsafe {
        let to = |route, at, n| velark_room_route(node, room, who_a, route, at, n);
        assert_eq!(to(2, null(), 0), VELARK_ERROR_ARGUMENT);
        assert_eq!(to(VELARK_ROUTE_ONLY, null(), 1), VELARK_ERROR_ARGUMENT);
        let too_many = to(VELARK_ROUTE_ONLY, &who_b, usize::MAX);
        assert_eq!(too_many, VELARK_ERROR_TOO_LARGE);
        let two = [who_b; 2];
        let odd = two.as_ptr().cast::<u8>().wrapping_add(1).cast();
        assert_eq!(to(VELARK_ROUTE_ONLY, odd, 1), VELARK_ERROR_ARGUMENT);
        let stream =
            |who, id| velark_room_route_stream(node, room, who, id, VELARK_ROUTE_ONLY, null(), 0);
        assert_eq!(stream(who_a, 1 << 16), VELARK_ERROR_ARGUMENT);
        assert_eq!(stream(VELARK_SERVER, 99), VELARK_ERROR_GONE);
        let nowhere = velark_room_route(node, 99, who_a, VELARK_ROUTE_ONLY, null(), 0);
        assert_eq!(nowhere, 0);
    }
    let failed = server.wait(VELARK_KIT_FAILED).raw;
    assert_eq!((failed.error, failed.room), (VELARK_ERROR_GONE, 99));
}

/// The server introduces its two clients. Returns what both have to answer.
fn introduced(server: &Owned, peers: [u64; 2], clients: &mut [Owned]) -> [RawKitEvent; 2] {
    // SAFETY: the node lives.
    let asked = unsafe { velark_node_introduce(server.node, peers[0], peers[1]) };
    assert_eq!(asked, 0);
    [0, 1].map(|i| clients[i].wait(VELARK_KIT_INTRODUCED).raw)
}
fn meet(client: &Owned, request: u32) -> Owned {
    let mut node = null_mut();
    // SAFETY: the node lives, and there is room for a pointer.
    let begun = unsafe { velark_node_meet(client.node, request, null(), &mut node) };
    assert_eq!(begun, 0);
    let passed = VecDeque::new();
    Owned { node, passed }
}
/// Two clients of a server that knows them by these numbers.
fn two() -> (Owned, Vec<Owned>, [u64; 2]) {
    let (mut server, mut clients) = nodes(2);
    let peers = [0, 1].map(|i| {
        let mut call = 0;
        // SAFETY: the node lives.
        let asked = unsafe { velark_node_call(clients[i].node, 0, 1, null(), 0, 5000, &mut call) };
        assert_eq!(asked, 0);
        let asked = server.wait(VELARK_KIT_CALL).raw;
        // SAFETY: the node lives.
        unsafe { velark_node_answer(server.node, asked.request, null(), 0) };
        clients[i].wait(VELARK_KIT_ANSWER);
        asked.peer
    });
    (server, clients, peers)
}

#[test]
fn two_clients_go_on_without_the_server() {
    let (server, mut clients, peers) = two();
    let [to_b, to_a] = introduced(&server, peers, &mut clients);
    assert_eq!((to_b.value, to_a.value), (1, 0));
    let mut at_a = meet(&clients[0], to_b.request);
    let mut at_b = meet(&clients[1], to_a.request);
    // SAFETY: the node lives.
    unsafe {
        let mut again = null_mut();
        let twice = velark_node_meet(clients[0].node, to_b.request, null(), &mut again);
        assert_eq!((twice, again), (VELARK_ERROR_GONE, null_mut()));
        let late = velark_node_decline(clients[0].node, to_b.request);
        assert_eq!(late, VELARK_ERROR_GONE);
    }
    let guest = at_a.wait(VELARK_KIT_CONNECTED).raw;
    assert_eq!(guest.key, to_b.key);
    assert_eq!(at_b.wait(VELARK_KIT_CONNECTED).raw.key, to_a.key);
    // It needs nobody else.
    drop((server, clients));
    let (room, at_guest, _) = in_room(&mut at_a, &mut at_b);
    at_a.send(room, "hello");
    assert_eq!(at_b.wait(VELARK_KIT_MESSAGE).data, b"hello");
    at_b.send(at_guest, "you");
    assert_eq!(at_a.wait(VELARK_KIT_MESSAGE).data, b"you");
    // The guest does not dial into nothing.
    drop(at_a);
    assert_eq!(at_b.wait(VELARK_KIT_DISCONNECTED).raw.value, 0);
    assert!(at_b.next(100).is_none());
}

#[test]
fn who_is_declined_hears_it_soon() {
    let (server, mut clients, peers) = two();
    let [to_b, to_a] = introduced(&server, peers, &mut clients);
    let begun = Instant::now();
    let mut at_a = meet(&clients[0], to_b.request);
    // SAFETY: the nodes live, and there is room for a pointer.
    unsafe {
        assert_eq!(velark_node_decline(clients[1].node, to_a.request), 0);
        let ended = at_a.wait(VELARK_KIT_ENDED).raw;
        assert_eq!(ended.error, VELARK_ERROR_REFUSED);
        assert!(begun.elapsed() < Duration::from_secs(5));

        let [a, b] = peers;
        let introduce = |node, a, b| velark_node_introduce(node, a, b);
        assert_eq!(introduce(server.node, a, 99), VELARK_ERROR_GONE);
        assert_eq!(introduce(server.node, a, a), VELARK_ERROR_GONE);
        assert_eq!(introduce(clients[0].node, a, b), VELARK_ERROR_GONE);
        assert_eq!(introduce(null_mut(), a, b), VELARK_ERROR_ARGUMENT);
        let nowhere = velark_node_meet(clients[0].node, 1, null(), null_mut());
        assert_eq!(nowhere, VELARK_ERROR_ARGUMENT);
    }
    // A node may go while it still looks for the other.
    let [to_b, _] = introduced(&server, peers, &mut clients);
    drop(meet(&clients[0], to_b.request));
    // And the one it came from may go first.
    let [to_b, _] = introduced(&server, peers, &mut clients);
    let mut at_a = meet(&clients[0], to_b.request);
    drop(clients);
    assert_eq!(at_a.wait(VELARK_KIT_ENDED).raw.error, VELARK_ERROR_REFUSED);
}

#[test]
fn a_client_comes_back_to_a_server_that_was_restarted() {
    let ((secret, server_key), (mine, key)) = (identity(), identity());
    let mut server = listen(c"127.0.0.1:0".as_ptr(), &secret, &[key]);
    let mut at = [0; 64];
    let mut node = null_mut();
    // SAFETY: locals of the right type.
    unsafe {
        assert_eq!(
            velark_node_local_address(server.node, at.as_mut_ptr(), 64),
            0
        );
        let config = velark_node_config_new(&mine);
        assert_eq!(
            velark_node_connect(config, at.as_ptr(), &server_key, &mut node),
            0
        );
        velark_node_config_free(config);
    }
    let passed = VecDeque::new();
    let mut client = Owned { node, passed };
    client.wait(VELARK_KIT_CONNECTED);
    let (_, old, _) = in_room(&mut server, &mut client);
    drop(server);
    let lost = client.wait(VELARK_KIT_DISCONNECTED).raw;
    assert_eq!((lost.reason, lost.value), (VELARK_REASON_SHUTDOWN, 1));

    let mut server = listen(at.as_ptr(), &secret, &[key]);
    client.wait(VELARK_KIT_CONNECTED);
    server.admit();
    let back = client.wait(VELARK_KIT_REJOINED).raw;
    assert_eq!(back.value, old);
    client.send(back.room, "again");
    assert_eq!(server.wait(VELARK_KIT_MESSAGE).data, b"again");

    // Told to go, it does not come back.
    let peer = server.wait(VELARK_KIT_CONNECTED).raw.peer;
    // SAFETY: the node lives.
    unsafe { assert_eq!(velark_node_disconnect(server.node, peer, 5), 0) };
    let end = client.wait(VELARK_KIT_DISCONNECTED).raw;
    assert_eq!(
        (end.reason, end.code, end.value),
        (VELARK_REASON_REMOTE, 5, 0)
    );
    assert_eq!(client.wait(VELARK_KIT_ENDED).raw.error, VELARK_ERROR_GONE);
    // SAFETY: the node lives.
    let sent = unsafe { velark_room_send(client.node, back.room, null(), 0) };
    assert_eq!(sent, VELARK_ERROR_GONE);
    assert!(client.next(0).is_none());
}

#[test]
fn wrong_arguments_give_errors() {
    const BAD: i32 = VELARK_ERROR_ARGUMENT;
    let (secret, key) = identity();
    let mut node = null_mut();
    let mut number = 0;
    // SAFETY: null is allowed everywhere, and everything else is right.
    unsafe {
        assert!(velark_node_config_new(null()).is_null());
        velark_node_config_free(null_mut());
        velark_node_free(null_mut());
        let config = velark_node_config_new(&secret);
        let set = |what, value| velark_node_config_set(config, what, value);
        for (what, value) in [
            (99, 1),
            (VELARK_NODE_SESSIONS, 0),
            (VELARK_NODE_SESSIONS, 1 << 16),
            (VELARK_NODE_MESSAGE_BYTES, 64_001),
            (VELARK_NODE_MEMBERS, 1025),
            (VELARK_NODE_IDLE_TIMEOUT_MS, 999),
        ] {
            assert_eq!(set(what, value), BAD);
        }
        assert_eq!(set(VELARK_NODE_STRANGERS, 5), 0);
        assert_eq!(velark_node_config_allow(config, null()), BAD);
        let any = c"127.0.0.1:0".as_ptr();
        assert_eq!(velark_node_listen(null(), any, &mut node), BAD);
        assert_eq!(velark_node_listen(config, any, null_mut()), BAD);
        assert_eq!(
            velark_node_listen(config, c"nowhere".as_ptr(), &mut node),
            VELARK_ERROR_ADDRESS
        );
        assert_eq!(velark_node_connect(config, any, null(), &mut node), BAD);
        assert!(node.is_null());

        // Nobody answers, and nothing waits for that.
        let to = c"127.0.0.1:9".as_ptr();
        assert_eq!(velark_node_connect(config, to, &key, &mut node), 0);
        velark_node_config_free(config);
        assert_eq!(velark_node_next(node, 0, null_mut()), BAD);
        assert_eq!(velark_node_next(node, 0, &mut RawKitEvent::new(0)), 0);
        let join = |name, len, into| velark_node_join(node, name, len, null(), 0, into);
        assert_eq!(join(null(), 1, &mut number), BAD);
        let wrong = [0xff_u8];
        assert_eq!(join(wrong.as_ptr().cast(), 1, &mut number), BAD);
        let (name, len) = text("a");
        assert_eq!(join(name, len, null_mut()), BAD);
        assert_eq!(join(name, len, &mut number), VELARK_ERROR_NOT_CONNECTED);
        assert_eq!(velark_node_disconnect(node, 1, 256), BAD);
        assert_eq!(velark_node_refuse(node, 1, 1 << 16), BAD);
        assert_eq!(velark_node_refuse(node, 1, 1), VELARK_ERROR_GONE);
        let started = Instant::now();
        velark_node_free(node);
        assert!(started.elapsed() < Duration::from_millis(500));
    }
}

#[test]
fn the_header_says_the_same() {
    compare(
        include_str!("../../include/velark_kit.h"),
        include_str!("mod.rs"),
        include_str!("constants.rs"),
    );
}

#[cfg(target_pointer_width = "64")]
#[test]
fn an_event_has_the_layout_of_the_header() {
    assert_eq!(size_of::<RawKitEvent>(), 136);
    assert_eq!(offset_of!(RawKitEvent, room), 8);
    assert_eq!(offset_of!(RawKitEvent, request), 32);
    assert_eq!(offset_of!(RawKitEvent, data), 72);
    assert_eq!(offset_of!(RawKitEvent, key), 104);
}

// ---- pipes ----

impl Owned {
    fn open(&self, peer: u64, label: &str) -> u32 {
        let ((label, len), mut pipe) = (text(label), 0);
        // SAFETY: the node lives, and the length is right.
        let opened = unsafe { velark_node_open_pipe(self.node, peer, label, len, &mut pipe) };
        assert_eq!(opened, 0);
        pipe
    }
    /// How much of it was taken.
    fn write(&self, pipe: u32, data: &[u8]) -> Result<usize, i32> {
        let mut taken = 0;
        let (at, len) = (data.as_ptr().cast(), data.len());
        // SAFETY: the node lives, and the length is right.
        match unsafe { velark_pipe_write(self.node, pipe, at, len, &mut taken) } {
            0 => Ok(taken),
            error => Err(error),
        }
    }
    fn accept(&self, pipe: u32) -> i32 {
        // SAFETY: the node lives.
        unsafe { velark_pipe_accept(self.node, pipe) }
    }
    fn finish(&self, pipe: u32) -> i32 {
        // SAFETY: the node lives.
        unsafe { velark_pipe_finish(self.node, pipe) }
    }
    fn stop(&self, pipe: u32, code: u32) -> i32 {
        // SAFETY: the node lives.
        unsafe { velark_pipe_stop(self.node, pipe, code) }
    }
    /// How the next pipe ends: which, `error` and `code`.
    fn ended(&mut self) -> (u32, i32, u32) {
        let e = self.wait(VELARK_KIT_PIPE_ENDED).raw;
        (e.request, e.error, e.code)
    }
}
/// Bytes that show it if a part is missing, doubled or at another place.
fn file(length: usize, seed: u32) -> Vec<u8> {
    let mut x = seed;
    let mut next = || {
        x = x.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        (x >> 24) as u8
    };
    (0..length).map(|_| next()).collect()
}

#[test]
fn files_go_both_ways_at_once_and_messages_overtake_them() {
    let (mut server, mut clients) = nodes(1);
    let mut client = clients.remove(0);
    client.join("hall", "");
    let (_, _) = server.admit();
    let room = client.wait(VELARK_KIT_JOINED).raw.room;
    let up = file(5_000_000, 1);
    let first = client.open(0, "up");
    let offer = server.wait(VELARK_KIT_PIPE_OFFERED);
    assert_eq!(offer.data, b"up");
    assert_eq!(server.accept(offer.raw.request), 0);
    assert_eq!(server.accept(offer.raw.request), VELARK_ERROR_GONE, "twice");
    let down = file(3_000_000, 2);
    let second = server.open(offer.raw.peer, "down");
    let other = client.wait(VELARK_KIT_PIPE_OFFERED).raw.request;
    assert_eq!(client.accept(other), 0);

    let (mut at_server, mut at_client) = (vec![], vec![]);
    let (mut sent_up, mut sent_down) = (0, 0);
    let (mut ends, mut said, mut heard) = (vec![], false, 0);
    let end = Instant::now() + Duration::from_secs(60);
    while ends.len() < 4 || heard < 20 {
        assert!(Instant::now() < end, "{ends:?} {heard}");
        for (node, pipe, data, sent) in [
            (&client, first, &up, &mut sent_up),
            (&server, second, &down, &mut sent_down),
        ] {
            if *sent < data.len() {
                *sent += node.write(pipe, &data[*sent..]).unwrap();
                if *sent == data.len() {
                    assert_eq!(node.finish(pipe), 0);
                    assert_eq!(node.write(pipe, b"more"), Err(VELARK_ERROR_GONE));
                }
            }
        }
        // Once some of the file is on its way. The rest is not even written yet.
        if !std::mem::replace(&mut said, true) {
            (0..20).for_each(|_| client.send(room, "now"));
        }
        for (node, into) in [(&mut server, &mut at_server), (&mut client, &mut at_client)] {
            while let Some(e) = node.next(1) {
                match e.raw.kind {
                    VELARK_KIT_PIPE_DATA => into.extend(e.data),
                    VELARK_KIT_PIPE_ENDED => ends.push((e.raw.request, e.raw.error)),
                    VELARK_KIT_MESSAGE => {
                        heard += 1;
                        assert!(into.len() < up.len(), "a message waited for a file");
                    }
                    VELARK_KIT_PIPE_WRITABLE => break,
                    _ => {}
                }
            }
        }
    }
    assert!(at_server == up && at_client == down, "changed on the way");
    ends.sort_unstable();
    let mut all = [first, second, offer.raw.request, other].map(|p| (p, 0));
    all.sort_unstable();
    assert_eq!(ends, all);
}

#[test]
fn a_pipe_ends_once_and_says_why() {
    let (mut server, clients) = nodes(1);
    let client = &mut { clients }[0];
    let offered = |server: &mut Owned| server.wait(VELARK_KIT_PIPE_OFFERED).raw.request;

    // Refused.
    let ours = client.open(0, "");
    let theirs = offered(&mut server);
    assert_eq!(server.stop(theirs, 70_000), VELARK_ERROR_ARGUMENT);
    assert_eq!(server.stop(theirs, 404), 0);
    assert_eq!(server.stop(theirs, 404), VELARK_ERROR_GONE);
    // Although the client writes nothing at that time.
    assert_eq!(client.ended(), (ours, VELARK_ERROR_REFUSED, 404));
    assert_eq!(client.write(ours, b"x"), Err(VELARK_ERROR_GONE));

    // Stopped by the reader in the middle, while the writer waits for room.
    let ours = client.open(0, "large");
    let theirs = offered(&mut server);
    let much = file(2_000_000, 3);
    assert!(client.write(ours, &much).unwrap() < much.len());
    assert_eq!(server.accept(theirs), 0);
    server.wait(VELARK_KIT_PIPE_DATA);
    assert_eq!(server.stop(theirs, 7), 0);
    assert_eq!(client.ended(), (ours, VELARK_ERROR_REFUSED, 7));

    // Given up by the writer.
    let ours = client.open(0, "half");
    let theirs = offered(&mut server);
    assert_eq!(server.accept(theirs), 0);
    assert_eq!(client.write(ours, b"half of it"), Ok(10));
    assert_eq!(client.stop(ours, 0), 0);
    assert_eq!(server.ended(), (theirs, VELARK_ERROR_GONE, 0));

    // Empty.
    let ours = client.open(0, "nothing");
    let theirs = offered(&mut server);
    assert_eq!(client.finish(ours), 0);
    assert_eq!(client.finish(ours), VELARK_ERROR_ARGUMENT);
    assert_eq!(server.accept(theirs), 0);
    assert_eq!(server.ended(), (theirs, 0, 0));
    assert_eq!(client.ended(), (ours, 0, 0));

    let left = |node: &mut Owned| {
        let ended = |e: &Seen| e.raw.kind == VELARK_KIT_PIPE_ENDED;
        node.passed.iter().any(ended) || node.next(200).is_some_and(|e| ended(&e))
    };
    assert!(!left(client) && !left(&mut server), "one ended twice");
}

/// Each offer that was taken back used to stay until the session ended.
#[test]
fn a_program_that_ignores_offers_does_not_fill_up() {
    let (mut server, clients) = nodes(1);
    let client = &mut { clients }[0];
    let label = "x".repeat(1000);
    // SAFETY: the node lives, and no other call uses it meanwhile.
    let held = |server: &Owned| unsafe { &*server.node }.pipes();

    // It looks each time, but does not answer.
    for _ in 0..300 {
        let ours = client.open(0, &label);
        let theirs = server.wait(VELARK_KIT_PIPE_OFFERED).raw.request;
        assert_eq!(client.stop(ours, 0), 0);
        assert_eq!(server.ended(), (theirs, VELARK_ERROR_GONE, 0));
        assert_eq!(server.accept(theirs), VELARK_ERROR_GONE);
        assert_eq!(held(&server), 0);
    }

    // It does not look for a while. What came meanwhile is all there at once.
    for _ in 0..300 {
        let ours = client.open(0, &label);
        assert_eq!(client.stop(ours, 0), 0);
    }
    std::thread::sleep(Duration::from_millis(500));
    let (mut offered, mut ended, mut most) = (vec![], vec![], 0);
    while let Some(e) = server.next(300) {
        match e.raw.kind {
            VELARK_KIT_PIPE_OFFERED => offered.push(e.raw.request),
            VELARK_KIT_PIPE_ENDED => ended.push(e.raw.request),
            _ => {}
        }
        most = most.max(held(&server));
    }
    assert!(offered.len() >= 16 && most <= 16, "{most} of {offered:?}");
    assert_eq!((held(&server), &offered), (0, &ended));

    // Those that are left open count as well, and the next one gets through after them.
    let ours = client.open(0, "good");
    let theirs = server.wait(VELARK_KIT_PIPE_OFFERED).raw.request;
    assert_eq!(server.accept(theirs), 0);
    assert_eq!(client.finish(ours), 0);
    assert_eq!(server.ended(), (theirs, 0, 0));
    assert_eq!(client.ended(), (ours, 0, 0));
}

#[test]
fn a_writer_is_only_done_once_the_last_byte_was_taken() {
    let (mut server, clients) = nodes(1);
    let client = &mut { clients }[0];
    let ours = client.open(0, "small");
    let theirs = server.wait(VELARK_KIT_PIPE_OFFERED).raw.request;
    assert_eq!(server.accept(theirs), 0);
    assert_eq!(client.write(ours, b"all of it"), Ok(9));
    assert_eq!(client.finish(ours), 0);
    // It has long arrived, but nobody looked.
    std::thread::sleep(Duration::from_millis(300));
    while let Some(e) = client.next(0) {
        assert_ne!(e.raw.kind, VELARK_KIT_PIPE_ENDED);
    }
    assert_eq!(server.wait(VELARK_KIT_PIPE_DATA).data, b"all of it");
    assert_eq!(client.ended(), (ours, 0, 0));
}

#[test]
fn pipes_end_before_their_node_does() {
    let (mut server, clients) = nodes(1);
    let client = &mut { clients }[0];
    let ours = client.open(0, "up");
    let peer = server.wait(VELARK_KIT_PIPE_OFFERED).raw.peer;
    let sent = server.open(peer, "down");
    let theirs = client.wait(VELARK_KIT_PIPE_OFFERED).raw.request;
    assert_eq!(client.accept(theirs), 0);
    assert_eq!(server.write(sent, b"the first half"), Ok(14));
    // One that nobody answers must not hold up the end.
    server.open(peer, "unanswered");
    client.wait(VELARK_KIT_PIPE_OFFERED);
    std::thread::sleep(Duration::from_millis(200));
    // SAFETY: the node lives. The server says goodbye for good.
    assert_eq!(unsafe { velark_node_disconnect(server.node, peer, 5) }, 0);
    let mut seen = vec![];
    while seen.last() != Some(&(VELARK_KIT_ENDED, 0)) {
        // `wait` may have put some aside.
        let e = client.passed.pop_front().or_else(|| client.next(5000));
        let e = e.expect("the end");
        match e.raw.kind {
            VELARK_KIT_PIPE_DATA => assert_eq!(e.data, b"the first half"),
            VELARK_KIT_PIPE_ENDED => assert_eq!(e.raw.error, VELARK_ERROR_NOT_CONNECTED),
            _ => {}
        }
        seen.push((e.raw.kind, e.raw.request));
    }
    for one in [
        (VELARK_KIT_PIPE_DATA, theirs),
        (VELARK_KIT_PIPE_ENDED, theirs),
        (VELARK_KIT_PIPE_ENDED, ours),
    ] {
        assert_eq!(seen.iter().filter(|s| **s == one).count(), 1, "{seen:?}");
    }
    assert!(client.next(100).is_none());
    let mut pipe = 0;
    // SAFETY: the node lives.
    let opened = unsafe { velark_node_open_pipe(client.node, 0, null(), 0, &mut pipe) };
    assert_eq!(opened, VELARK_ERROR_GONE);
}

#[test]
fn mistakes_with_pipes_are_refused() {
    let (server, clients) = nodes(1);
    let client = &clients[0];
    let (long, mut pipe, mut taken) = ([0u8; 1025], 0, 0);
    // SAFETY: the nodes live, and lengths are right.
    unsafe {
        let label = long.as_ptr().cast();
        let open = |node, peer, len, pipe| velark_node_open_pipe(node, peer, label, len, pipe);
        assert_eq!(
            open(client.node, 0, 1025, &mut pipe),
            VELARK_ERROR_TOO_LARGE
        );
        assert_eq!(open(client.node, 0, 1, null_mut()), VELARK_ERROR_ARGUMENT);
        assert_eq!(
            open(server.node, 99, 1, &mut pipe),
            VELARK_ERROR_NOT_CONNECTED
        );
        assert_eq!(
            open(server.node, 0, 1, &mut pipe),
            VELARK_ERROR_NOT_CONNECTED
        );
        assert_eq!(open(null_mut(), 0, 1, &mut pipe), VELARK_ERROR_ARGUMENT);
        assert_eq!(pipe, 0);
        for _ in 0..64 {
            assert_eq!(open(client.node, 0, 1, &mut pipe), 0);
        }
        assert_eq!(open(client.node, 0, 1, &mut pipe), VELARK_ERROR_FULL);
        let write = |pipe, data, len, taken| velark_pipe_write(client.node, pipe, data, len, taken);
        assert_eq!(write(pipe, null(), 0, &mut taken), 0);
        assert_eq!(write(pipe, null(), 1, &mut taken), VELARK_ERROR_ARGUMENT);
        assert_eq!(write(pipe, label, 1, null_mut()), VELARK_ERROR_ARGUMENT);
        assert_eq!(write(9999, label, 1, &mut taken), VELARK_ERROR_GONE);
    }
    // We write this one.
    assert_eq!(client.accept(pipe), VELARK_ERROR_GONE);
}
