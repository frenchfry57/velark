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
    let request = ask(client, 0, 300);
    let late = client.wait(VELARK_KIT_CALL_FAILED).raw;
    assert_eq!((late.request, late.error), (request, VELARK_ERROR_NOT_RUN));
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
