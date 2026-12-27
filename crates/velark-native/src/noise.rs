//! `Noise_IK_25519_ChaChaPoly_BLAKE2s`, all written here. The client knows the server's
//! key and sends its own encrypted. Each key encrypts one message, so all nonces are 0.
mod blake2s;
mod chacha;
mod x25519;

use crate::handshake::{Identity, PublicKey};
use chacha::TAG;
use std::hint::black_box;
use velark_sys::Zeroizing;

pub(crate) use x25519::public;

const NAME: &[u8] = b"Noise_IK_25519_ChaChaPoly_BLAKE2s";
const KEY: usize = 32;
type Secret = Zeroizing<[u8; KEY]>;

/// Compare without telling by time where the first difference is.
fn equal<const N: usize>(a: &[u8; N], b: &[u8; N]) -> bool {
    black_box(a.iter().zip(b).fold(0, |d, (x, y)| d | (x ^ y))) == 0
}

/// The secret and the transcript that both sides build up.
#[derive(Clone)]
struct State {
    chain: Secret,
    key: Secret,
    hash: [u8; 32],
}
impl State {
    fn new(prologue: &[u8], server: &PublicKey) -> Self {
        let name = blake2s::hash(&[NAME]);
        let mut this = Self {
            chain: Zeroizing::new(name),
            key: Zeroizing::default(),
            hash: name,
        };
        this.note(prologue);
        this.note(server);
        this
    }
    fn note(&mut self, data: &[u8]) {
        self.hash = blake2s::hash(&[&self.hash, data]);
    }
    fn mix(&mut self, private: &[u8; KEY], public: &PublicKey) -> Option<()> {
        let secret = x25519::shared(private, public)?;
        [self.chain, self.key] = blake2s::hkdf(&self.chain, &secret[..]);
        Some(())
    }
    /// Encrypt `plain` to the start of `out`, which has room for a tag behind it.
    fn seal(&mut self, plain: &[u8], out: &mut [u8]) -> Option<()> {
        let (data, tag) = out.split_at_mut_checked(plain.len())?;
        data.copy_from_slice(plain);
        let sum = chacha::seal(&self.key, &[0; 12], &self.hash, data);
        tag.get_mut(..TAG)?.copy_from_slice(&sum);
        self.note(&out[..plain.len() + TAG]);
        Some(())
    }
    /// Decrypt to the start of `plain` and return the length.
    fn open(&mut self, sealed: &[u8], plain: &mut [u8]) -> Option<usize> {
        let (data, tag) = sealed.split_last_chunk::<TAG>()?;
        let out = plain.get_mut(..data.len())?;
        out.copy_from_slice(data);
        if !chacha::open(&self.key, &[0; 12], &self.hash, out, tag) {
            out.fill(0);
            return None;
        }
        self.note(sealed);
        Some(data.len())
    }
    fn split(self) -> Finished {
        let [up, down] = blake2s::hkdf(&self.chain, &[]);
        Finished {
            up,
            down,
            transcript: self.hash,
        }
    }
}

/// Secrets for both directions and the hash of everything that was said.
pub(crate) struct Finished {
    /// From client to server.
    pub up: Secret,
    pub down: Secret,
    pub transcript: [u8; 32],
}

/// A client that has written its first message.
pub(crate) struct Client {
    state: State,
    ephemeral: Secret,
}
impl Client {
    /// Write message 1 to `out`: 96 bytes more than `plain`. `ephemeral` must be random and
    /// used for nothing else.
    pub fn start(
        me: &Identity,
        server: &PublicKey,
        prologue: &[u8],
        ephemeral: Secret,
        plain: &[u8],
        out: &mut [u8],
    ) -> Option<Self> {
        let mut state = State::new(prologue, server);
        let (e, rest) = out.split_first_chunk_mut::<KEY>()?;
        *e = public(&ephemeral);
        state.note(e);
        state.mix(&ephemeral, server)?;
        let (s, rest) = rest.split_at_mut_checked(KEY + TAG)?;
        state.seal(&me.public(), s)?;
        state.mix(me.private(), server)?;
        state.seal(plain, rest)?;
        Some(Self { state, ephemeral })
    }
    /// Read message 2 to `plain`. A forged one changes nothing, so the real one can follow.
    pub fn finish(
        &self,
        me: &Identity,
        message: &[u8],
        plain: &mut [u8],
    ) -> Option<(usize, Finished)> {
        let mut state = self.state.clone();
        let (e, rest) = message.split_first_chunk::<KEY>()?;
        state.note(e);
        state.mix(&self.ephemeral, e)?;
        state.mix(me.private(), e)?;
        let n = state.open(rest, plain)?;
        Some((n, state.split()))
    }
}

/// A server that has read the first message.
pub(crate) struct Server {
    state: State,
    /// The client's ephemeral key.
    theirs: PublicKey,
    pub peer: PublicKey,
}
impl Server {
    /// Read message 1 to `plain` and return the length of that too. The client has proved
    /// that it has the key of `peer`, but the message may be an old one.
    pub fn read(
        me: &Identity,
        prologue: &[u8],
        message: &[u8],
        plain: &mut [u8],
    ) -> Option<(Self, usize)> {
        let mut state = State::new(prologue, &me.public());
        let (e, rest) = message.split_first_chunk::<KEY>()?;
        state.note(e);
        state.mix(me.private(), e)?;
        let (s, rest) = rest.split_at_checked(KEY + TAG)?;
        let mut peer = [0; KEY];
        state.open(s, &mut peer)?;
        state.mix(me.private(), &peer)?;
        let n = state.open(rest, plain)?;
        let this = Self {
            state,
            theirs: *e,
            peer,
        };
        Some((this, n))
    }
    /// Write message 2 to `out`: 48 bytes more than `plain`. The same holds for `ephemeral`.
    pub fn answer(mut self, ephemeral: Secret, plain: &[u8], out: &mut [u8]) -> Option<Finished> {
        let (e, rest) = out.split_first_chunk_mut::<KEY>()?;
        *e = public(&ephemeral);
        self.state.note(e);
        self.state.mix(&ephemeral, &self.theirs)?;
        self.state.mix(&ephemeral, &self.peer)?;
        self.state.seal(plain, rest)?;
        Some(self.state.split())
    }
}

#[cfg(test)]
pub(crate) fn hex(s: &str) -> Vec<u8> {
    let digit = |b: &u8| (*b as char).to_digit(16).unwrap() as u8;
    let pairs = s.as_bytes().as_chunks::<2>().0;
    pairs
        .iter()
        .map(|[a, b]| digit(a) << 4 | digit(b))
        .collect()
}
/// The parts of a line in a file of test vectors. A lone `-` stands for nothing.
#[cfg(test)]
pub(crate) fn fields<const N: usize>(line: &str) -> [&str; N] {
    let parts = line.split(' ').map(|p| if p == "-" { "" } else { p });
    parts.collect::<Vec<_>>().try_into().unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secret(n: u8) -> Secret {
        Zeroizing::new([n; 32])
    }

    #[test]
    fn both_sides_finish_alike_and_nothing_can_be_changed() {
        let (c, s) = (
            Identity::from_private([1; 32]),
            Identity::from_private([2; 32]),
        );
        let mut first = [0; 96 + 5];
        let client = Client::start(&c, &s.public(), b"p", secret(3), b"hello", &mut first);
        let client = client.unwrap();
        let mut plain = [0; 200];
        for i in 0..first.len() {
            let mut bad = first;
            bad[i] ^= 1;
            assert!(Server::read(&s, b"p", &bad, &mut plain).is_none(), "{i}");
            assert!(Server::read(&s, b"p", &first[..i], &mut plain).is_none());
        }
        assert!(Server::read(&s, b"q", &first, &mut plain).is_none());
        assert!(Server::read(&c, b"p", &first, &mut plain).is_none());
        let (server, n) = Server::read(&s, b"p", &first, &mut plain).unwrap();
        assert_eq!((&plain[..n], server.peer), (&b"hello"[..], c.public()));

        let mut second = [0; 48 + 3];
        let theirs = server.answer(secret(4), b"yes", &mut second).unwrap();
        for i in 0..second.len() {
            let mut bad = second;
            bad[i] ^= 1;
            assert!(client.finish(&c, &bad, &mut plain).is_none(), "{i}");
            assert!(client.finish(&c, &second[..i], &mut plain).is_none());
        }
        let (n, ours) = client.finish(&c, &second, &mut plain).unwrap();
        assert_eq!(&plain[..n], b"yes");
        assert_eq!((*ours.up, *ours.down), (*theirs.up, *theirs.down));
        assert_eq!(ours.transcript, theirs.transcript);
        assert_ne!(*ours.up, *ours.down);
    }

    #[test]
    fn too_little_room_is_no_panic() {
        let (c, s) = (
            Identity::from_private([1; 32]),
            Identity::from_private([2; 32]),
        );
        let mut out = [0; 101];
        for n in 0..101 {
            let start = Client::start(&c, &s.public(), &[], secret(3), b"hello", &mut out[..n]);
            assert!(start.is_none());
        }
        Client::start(&c, &s.public(), &[], secret(3), b"hello", &mut out).unwrap();
        assert!(Server::read(&s, &[], &out, &mut [0; 4]).is_none());
    }

    /// A whole handshake of another implementation, and what it then sends with the keys.
    #[test]
    fn matches_a_published_handshake() {
        let mut lines = include_str!("noise/vectors/noise_ik.txt")
            .lines()
            .filter(|l| !l.starts_with('#'));
        let mut next = |name| {
            let [label, value] = fields(lines.next().unwrap());
            assert_eq!(label, name);
            hex(value)
        };
        let prologue = next("prologue");
        let mut key = |name| <[u8; 32]>::try_from(next(name)).unwrap();
        let c = Identity::from_private(key("client_static"));
        let ours = Zeroizing::new(key("client_ephemeral"));
        let server = key("server_public");
        let s = Identity::from_private(key("server_static"));
        let theirs = Zeroizing::new(key("server_ephemeral"));
        let transcript = key("transcript");
        assert_eq!(s.public(), server);
        let messages: Vec<[Vec<u8>; 2]> = lines
            .map(|l| {
                let [_, plain, sealed] = fields(l);
                [hex(plain), hex(sealed)]
            })
            .collect();
        let mut plain = [0; 100];

        let [text, sealed] = &messages[0];
        let mut out = vec![0; sealed.len()];
        let client = Client::start(&c, &server, &prologue, ours, text, &mut out).unwrap();
        assert_eq!(&out, sealed);
        let (server, n) = Server::read(&s, &prologue, &out, &mut plain).unwrap();
        assert_eq!((&plain[..n], server.peer), (&text[..], c.public()));

        let [text, sealed] = &messages[1];
        let mut out = vec![0; sealed.len()];
        let theirs = server.answer(theirs, text, &mut out).unwrap();
        assert_eq!(&out, sealed);
        let (n, ours) = client.finish(&c, &out, &mut plain).unwrap();
        assert_eq!(&plain[..n], text);
        assert_eq!(
            (ours.transcript, theirs.transcript),
            (transcript, transcript)
        );

        // The two take turns, and each counts its own messages.
        assert_eq!(messages.len(), 6);
        for (i, [text, sealed]) in messages[2..].iter().enumerate() {
            let mut nonce = [0; 12];
            nonce[4..].copy_from_slice(&(i as u64 / 2).to_le_bytes());
            let mut data = text.clone();
            let secret = [&theirs.up, &theirs.down][i % 2];
            let tag = chacha::seal(secret, &nonce, &[], &mut data);
            data.extend(tag);
            assert_eq!(&data, sealed);
        }
    }
}
