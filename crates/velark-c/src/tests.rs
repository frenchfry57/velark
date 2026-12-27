//! The functions as another language sees them: by pointer, with everything it can get wrong.
use super::*;
use std::{
    collections::BTreeSet,
    ffi::CString,
    mem::{offset_of, size_of},
    ptr::{null, null_mut},
};

const HEADER: &str = include_str!("../include/velark.h");

fn event() -> RawEvent {
    RawEvent {
        kind: 0,
        session: 0,
        channel: 0,
        reason: 0,
        code: 0,
        data: null(),
        len: 0,
        key: [0; 32],
    }
}
fn keys() -> ([u8; 32], [u8; 32]) {
    let (mut secret, mut public) = ([0; 32], [0; 32]);
    // SAFETY: two arrays of ours.
    assert_eq!(unsafe { velark_key_generate(&mut secret, &mut public) }, 0);
    let mut again = [0; 32];
    // SAFETY: as above.
    assert_eq!(unsafe { velark_key_public(&secret, &mut again) }, 0);
    assert_eq!(again, public);
    (secret, public)
}

/// A server and a client in one thread, freed at the end.
struct Pair {
    server: *mut Socket,
    client: *mut Socket,
    session: u32,
    keys: [[u8; 32]; 2],
}
impl Pair {
    fn new() -> Self {
        let ((s, server_key), (c, client_key)) = (keys(), keys());
        let (mut server, mut client, mut session) = (null_mut(), null_mut(), 0);
        let mut text = [0; 64];
        // SAFETY: all pointers are to locals of the right type, and strings end in 0.
        unsafe {
            let configs = [&s, &c].map(|secret| {
                let config = velark_config_new(secret);
                assert_eq!(velark_config_channel(config, 1, VELARK_LATEST), 0);
                assert_eq!(velark_config_channel(config, 2, VELARK_RELIABLE), 0);
                config
            });
            assert_eq!(velark_config_allow(configs[0], &client_key), 0);
            let any = c"127.0.0.1:0".as_ptr();
            assert_eq!(velark_listen(configs[0], any, &mut server), 0);
            assert_eq!(velark_local_address(server, text.as_mut_ptr(), 64), 0);
            let to = text.as_ptr();
            assert_eq!(
                velark_connect(configs[1], any, to, &server_key, &mut client, &mut session),
                0
            );
            for config in configs {
                velark_config_free(config);
            }
        }
        Self {
            server,
            client,
            session,
            keys: [server_key, client_key],
        }
    }
    /// The next event of either end that `wanted` takes.
    fn until<T>(&self, mut wanted: impl FnMut(bool, &RawEvent) -> Option<T>) -> T {
        for _ in 0..5000 {
            for (at_server, socket) in [(true, self.server), (false, self.client)] {
                let mut e = event();
                // SAFETY: both sockets live until `drop`.
                let got = unsafe { velark_poll(socket, 1, &mut e) };
                assert!(got >= 0, "{got}");
                if let Some(found) = (got == 1).then(|| wanted(at_server, &e)).flatten() {
                    return found;
                }
            }
        }
        panic!("nothing came");
    }
    /// Both ends know of the session. Returns its number at the server.
    fn connect(&self) -> u32 {
        let (mut up, mut there) = (false, None);
        self.until(|at_server, e| {
            assert_eq!(e.kind, VELARK_EVENT_CONNECTED);
            assert_eq!(e.key, self.keys[usize::from(at_server)]);
            match at_server {
                true => there = Some(e.session),
                false => up = e.session == self.session,
            }
            there.filter(|_| up)
        })
    }
}
impl Drop for Pair {
    fn drop(&mut self) {
        // SAFETY: opened in `new` and freed only here.
        unsafe {
            velark_free(self.server);
            velark_free(self.client);
        }
    }
}
fn data(e: &RawEvent) -> Vec<u8> {
    // SAFETY: an event of `velark_poll`, read before the next one.
    unsafe { std::slice::from_raw_parts(e.data, e.len) }.to_vec()
}

#[test]
fn messages_go_both_ways_and_a_close_says_why() {
    let pair = Pair::new();
    let there = pair.connect();
    let big: Vec<u8> = (0..50_000).map(|i| i as u8).collect();
    // SAFETY: the sockets live, and lengths are right.
    unsafe {
        let send = |data: &[u8]| {
            velark_send(
                pair.client,
                pair.session,
                2,
                data.as_ptr().cast(),
                data.len(),
            )
        };
        assert_eq!(send(b"hello"), 0);
        assert_eq!(send(&big), 0);
        assert_eq!(velark_send(pair.client, pair.session, 2, null(), 0), 0);
    }
    let mut got = vec![];
    pair.until(|at_server, e| {
        assert!(at_server && e.kind == VELARK_EVENT_MESSAGE && e.channel == 2);
        assert!(!e.data.is_null());
        got.push(data(e));
        (got.len() == 3).then_some(())
    });
    assert_eq!(got, [b"hello".to_vec(), big, vec![]]);
    let mut value = 0;
    let mut text = [0; 64];
    // SAFETY: as above.
    unsafe {
        let stat = |which, value| velark_stat(pair.client, pair.session, which, value);
        assert_eq!(stat(VELARK_STAT_RTT_US, &mut value), 0);
        assert!(value > 0);
        assert_eq!(stat(VELARK_STAT_PACKETS_SENT, &mut value), 0);
        assert!(value > 30);
        assert_eq!(
            velark_peer_address(pair.server, there, text.as_mut_ptr(), 64),
            0
        );
        assert!(
            CStr::from_ptr(text.as_ptr())
                .to_bytes()
                .starts_with(b"127.0.0.1:")
        );
        assert_eq!(velark_close(pair.server, there, 77), 0);
    }
    let end = pair.until(|at_server, e| (!at_server).then_some((e.kind, e.reason, e.code)));
    assert_eq!(end, (VELARK_EVENT_CLOSED, VELARK_CLOSED_PEER, 77));
}

#[test]
fn a_revoked_key_is_out_and_can_return() {
    let pair = Pair::new();
    let there = pair.connect();
    // SAFETY: the sockets live.
    unsafe {
        assert_eq!(velark_revoke(pair.server, &pair.keys[1]), 0);
        assert_eq!(
            velark_send(pair.server, there, 2, null(), 0),
            VELARK_ERROR_NOT_CONNECTED
        );
        assert_eq!(velark_allow(pair.server, &pair.keys[1]), 0);
    }
    let reason = pair.until(|at_server, e| at_server.then_some(e.reason));
    assert_eq!(reason, VELARK_CLOSED_SUPERSEDED);
}

#[test]
fn a_message_travels_with_the_handshake() {
    assert_eq!(VELARK_EARLY_BYTES, velark_native::MAX_EARLY);
    let ((s, server_key), (c, client_key)) = (keys(), keys());
    let any = c"127.0.0.1:0".as_ptr();
    let mut text = [0; 64];
    // SAFETY: all pointers are to locals of the right type, and strings end in 0.
    unsafe {
        let configs = [&s, &c].map(|secret| {
            let config = velark_config_new(secret);
            assert_eq!(velark_config_channel(config, 2, VELARK_RELIABLE), 0);
            assert_eq!(velark_config_channel(config, 3, VELARK_RELIABLE), 0);
            let early = velark_config_channel_set(config, 2, VELARK_CHANNEL_EARLY, 1);
            assert_eq!(early, 0);
            config
        });
        assert_eq!(velark_config_allow(configs[0], &client_key), 0);
        let mut server = null_mut();
        assert_eq!(velark_listen(configs[0], any, &mut server), 0);
        assert_eq!(velark_local_address(server, text.as_mut_ptr(), 64), 0);
        let dial = |token, channel, data: *const u8, len| {
            let (mut client, mut session) = (null_mut(), 0);
            let (config, to) = (configs[1], text.as_ptr());
            let (key, data) = (&raw const server_key, data.cast());
            let got = velark_connect_early(
                config,
                any,
                to,
                key,
                token,
                channel,
                data,
                len,
                &mut client,
                &mut session,
            );
            (got, client, session)
        };

        let mut token = [0; VELARK_TOKEN_BYTES];
        let mut before = null();
        for message in [&b"hello"[..], b"", b"again"] {
            let (got, client, session) = dial(before, 2, message.as_ptr(), message.len());
            assert_eq!(got, 0);
            let early = velark_resume_token(client, session, &mut token);
            assert_eq!(early, VELARK_ERROR_NOT_CONNECTED);
            let pair = std::mem::ManuallyDrop::new(Pair {
                server,
                client,
                session,
                keys: [server_key, client_key],
            });
            let (mut up, mut heard) = (false, None);
            let heard = pair.until(|at_server, e| {
                match (at_server, e.kind) {
                    (true, VELARK_EVENT_MESSAGE) => heard = Some((e.channel, data(e))),
                    (false, VELARK_EVENT_CONNECTED) => up = true,
                    _ => {}
                }
                heard.take_if(|_| up)
            });
            assert_eq!(heard, (2, message.to_vec()));
            assert_eq!(velark_resume_token(client, session, &mut token), 0);
            before = &raw const token;
            velark_free(client);
        }

        let long = [0; VELARK_EARLY_BYTES + 1];
        assert_eq!(
            dial(null(), 2, long.as_ptr(), 1001).0,
            VELARK_ERROR_TOO_LARGE
        );
        let not_allowed = dial(null(), 3, long.as_ptr(), 1).0;
        assert_eq!(not_allowed, VELARK_ERROR_UNKNOWN_CHANNEL);
        assert_eq!(dial(null(), 2, null(), 1).0, VELARK_ERROR_ARGUMENT);
        // No message, only for the token.
        let (got, client, _) = dial(null(), 0, null(), 0);
        assert_eq!(got, 0);
        velark_free(client);
        velark_free(server);
        for config in configs {
            velark_config_free(config);
        }
    }
}

#[test]
fn wrong_arguments_give_errors() {
    const BAD: i32 = VELARK_ERROR_ARGUMENT;
    let (secret, key) = keys();
    let mut socket = null_mut();
    let mut session = 0;
    // SAFETY: null is allowed everywhere, and everything else is right.
    unsafe {
        assert_eq!(velark_key_generate(null_mut(), null_mut()), BAD);
        assert_eq!(velark_key_public(null(), null_mut()), BAD);
        assert!(velark_config_new(null()).is_null());
        velark_config_free(null_mut());
        velark_free(null_mut());
        assert_eq!(velark_config_channel(null_mut(), 1, VELARK_LATEST), BAD);
        assert_eq!(velark_poll(null_mut(), 0, &mut event()), BAD);
        assert_eq!(velark_send(null_mut(), 0, 0, null(), 0), BAD);

        let config = velark_config_new(&secret);
        assert_eq!(velark_config_channel(config, 256, VELARK_LATEST), BAD);
        assert_eq!(velark_config_channel(config, 1, 9), BAD);
        assert_eq!(velark_config_channel(config, 1, VELARK_LATEST), 0);
        assert_eq!(
            velark_config_channel(config, 1, VELARK_LATEST),
            VELARK_ERROR_CONFIG
        );
        let set = |id, what, value| velark_config_channel_set(config, id, what, value);
        assert_eq!(
            set(2, VELARK_CHANNEL_PRIORITY, 1),
            VELARK_ERROR_UNKNOWN_CHANNEL
        );
        assert_eq!(set(1, VELARK_CHANNEL_PRIORITY, 256), BAD);
        assert_eq!(set(1, VELARK_CHANNEL_ORDERED, 2), BAD);
        assert_eq!(set(1, 99, 0), BAD);
        assert_eq!(velark_config_set(config, 99, 0), BAD);
        assert_eq!(velark_config_set(config, VELARK_IDLE_TIMEOUT_MS, 0), BAD);
        assert_eq!(velark_config_allow(config, null()), BAD);

        let any = c"127.0.0.1:0".as_ptr();
        assert_eq!(velark_listen(config, null(), &mut socket), BAD);
        assert_eq!(velark_listen(config, any, null_mut()), BAD);
        for wrong in [c"localhost:1", c"127.0.0.1", c"", c"\xff"] {
            let at = wrong.as_ptr();
            let got = velark_listen(config, at, &mut socket);
            assert_eq!(got, VELARK_ERROR_ADDRESS, "{wrong:?}");
        }
        assert!(socket.is_null());
        // Valid one by one, but not together.
        assert_eq!(set(1, VELARK_CHANNEL_MAX_MESSAGE, 1 << 19), 0);
        assert_eq!(velark_listen(config, any, &mut socket), VELARK_ERROR_CONFIG);
        assert_eq!(set(1, VELARK_CHANNEL_QUEUE_BYTES, 1 << 20), 0);
        assert_eq!(velark_listen(config, any, &mut socket), 0);
        assert_eq!(velark_poll(socket, 0, null_mut()), BAD);
        assert_eq!(velark_poll(socket, 0, &mut event()), 0);
        let mut small = [0; 5];
        assert_eq!(
            velark_local_address(socket, small.as_mut_ptr(), 5),
            VELARK_ERROR_TOO_LARGE
        );
        assert_eq!(velark_rebind(socket, any), VELARK_ERROR_SYSTEM);
        let mut value = 0;
        assert_eq!(
            velark_stat(socket, 5, VELARK_STAT_RTT_US, &mut value),
            VELARK_ERROR_NOT_CONNECTED
        );
        velark_free(socket);

        // Nobody has to answer: this only starts.
        let mut client = null_mut();
        let to = c"127.0.0.1:9".as_ptr();
        assert_eq!(
            velark_connect(config, any, to, &key, &mut client, &mut session),
            0
        );
        let send = |channel, data, len| velark_send(client, session, channel, data, len);
        assert_eq!(send(1, null(), 4), BAD);
        let one = [0_u8];
        assert_eq!(
            send(1, one.as_ptr().cast(), usize::MAX),
            VELARK_ERROR_TOO_LARGE
        );
        assert_eq!(send(1, one.as_ptr().cast(), 1), VELARK_ERROR_NOT_CONNECTED);
        assert_eq!(send(256, null(), 0), VELARK_ERROR_UNKNOWN_CHANNEL);
        assert_eq!(velark_close(client, session, 1 << 16), BAD);
        velark_free(client);
        velark_config_free(config);
    }
}

#[test]
fn a_panic_becomes_an_error() {
    assert_eq!(done(|| panic!("on purpose")), VELARK_ERROR_INTERNAL);
}

/// What C programs were compiled with. On 64 bits, where the header leaves no choice.
#[cfg(target_pointer_width = "64")]
#[test]
fn an_event_has_the_layout_of_the_header() {
    assert_eq!(size_of::<RawEvent>(), 72);
    assert_eq!(offset_of!(RawEvent, code), 16);
    assert_eq!(offset_of!(RawEvent, data), 24);
    assert_eq!(offset_of!(RawEvent, len), 32);
    assert_eq!(offset_of!(RawEvent, key), 40);
}

/// The names that follow `before` in `text`, each up to `end`.
fn names<'a>(text: &'a str, before: &str, end: char) -> BTreeSet<&'a str> {
    let found = text.lines().filter_map(|l| {
        let at = l.find(before)?;
        Some(l[at + before.len()..].split(end).next().unwrap_or(""))
    });
    found.collect()
}

#[test]
fn the_header_names_the_same_functions_and_numbers() {
    let constants = include_str!("constants.rs");
    compare(HEADER, include_str!("lib.rs"), constants);
}
pub(crate) fn compare(header: &str, functions: &str, constants: &str) {
    let ours = names(functions, "extern \"C\" fn ", '(');
    let declared: BTreeSet<_> = header
        .lines()
        .filter(|l| !l.starts_with([' ', '/', '#', 't', '}']))
        .filter_map(|l| {
            let name = &l[l.find("velark_")?..];
            name.find('(').map(|end| &name[..end])
        })
        // `velark_config *velark_config_new(`
        .map(|name| name.rsplit([' ', '*']).next().unwrap_or(name))
        .collect();
    assert!(ours.len() > 20);
    assert_eq!(ours, declared);

    let mut theirs = BTreeSet::new();
    for line in header.lines() {
        let mut words = line.split_whitespace();
        if words.next() == Some("#define")
            && let (Some(name), Some(value)) = (words.next(), words.next())
            && name != "VELARK_KEY_BYTES"
        {
            theirs.insert((name, value.trim_matches(['(', ')'])));
        }
    }
    let ours: BTreeSet<_> = constants
        .lines()
        .filter_map(|l| l.strip_prefix("pub const ")?.strip_suffix(';'))
        .filter_map(|l| Some((l.split(':').next()?, l.split(" = ").nth(1)?)))
        .collect();
    assert_eq!(ours, theirs);
}

#[test]
fn every_error_has_a_text() {
    let mut seen = BTreeSet::new();
    for error in VELARK_ERROR_UNSUPPORTED - 1..=0 {
        // SAFETY: a constant of ours that ends in 0.
        seen.insert(CString::from(unsafe {
            CStr::from_ptr(velark_error_text(error))
        }));
    }
    assert_eq!(seen.len(), 17);
}
