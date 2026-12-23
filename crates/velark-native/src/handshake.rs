//! Noise IK through `snow`, plus the stateless address-validation cookie.
use crate::{
    time::{Duration, Instant},
    wire::{BASE_DATAGRAM, PKT_COOKIE, PKT_INIT, PKT_RESPONSE, Reader},
};
use ring::{
    aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey},
    hmac,
};
use snow::{
    HandshakeState,
    params::DHChoice,
    resolvers::{CryptoResolver, DefaultResolver},
};
use std::{
    collections::{HashSet, VecDeque},
    hash::Hash,
    net::{IpAddr, SocketAddr},
};
use zeroize::Zeroizing;

const PATTERN: &str = "Noise_IK_25519_ChaChaPoly_BLAKE2s";
const LABEL: &[u8] = b"velark-native/2";
/// Raise both numbers and `LABEL` with every incompatible change of the wire format, so that
/// different versions ignore each other.
const MAGIC: [u8; 4] = [PKT_INIT, b'V', b'N', 3];
/// The same with a payload for the server and one from it.
const MAGIC_EXTENDED: [u8; 4] = [PKT_INIT, b'V', b'N', 4];
/// Type, magic, client connection id, random nonce.
const PREFIX: usize = 16;
/// Issue time and HMAC-SHA256.
pub(crate) const COOKIE: usize = 36;
const COOKIE_LIFETIME: u32 = 10;
/// e (32), encrypted s (48), empty payload tag (16).
const MSG1: usize = 96;
/// e (32), encrypted 4-byte connection id (20).
const MSG2: usize = 52;
pub(crate) const RESPONSE: usize = 5 + MSG2;
/// Connection id, whether early data was taken, resume token.
const EXTRA: usize = 4 + 1 + COOKIE;
const MSG2_EXTENDED: usize = 48 + EXTRA;
pub(crate) const RESPONSE_EXTENDED: usize = 5 + MSG2_EXTENDED;
/// The payload of an extended INIT fills the datagram, so its size says nothing.
const PLAIN: usize = BASE_DATAGRAM - PREFIX - COOKIE - MSG1;
/// Copy of the cookie, whether there is a message, its channel, its length, and the id of
/// the token this client started with.
const EARLY_HEAD: usize = COOKIE + 4 + NONCE_LEN;
/// Longest message that can travel with a handshake.
pub const MAX_EARLY: usize = 1000;
const _: () = assert!(EARLY_HEAD + MAX_EARLY <= PLAIN);
pub(crate) const COOKIE_REPLY: usize = 13 + COOKIE;

/// An X25519 public key, provisioned out of band.
pub type PublicKey = [u8; 32];

/// A static X25519 key pair.
#[derive(Clone)]
pub struct Identity {
    private: Zeroizing<[u8; 32]>,
    public: PublicKey,
}
impl Identity {
    /// Generate a key pair from the operating system's random source.
    pub fn generate() -> Result<Self, snow::Error> {
        let pair = snow::Builder::new(PATTERN.parse()?).generate_keypair()?;
        let bytes = Zeroizing::new(pair.private);
        let private: [u8; 32] = bytes[..].try_into().map_err(|_| snow::Error::Input)?;
        Ok(Self::from_private(private))
    }
    /// Restore an identity from its stored private key.
    pub fn from_private(private: [u8; 32]) -> Self {
        let private = Zeroizing::new(private);
        let mut dh = DefaultResolver
            .resolve_dh(&DHChoice::Curve25519)
            .expect("X25519 is compiled in");
        dh.set(&private[..]);
        let mut public = [0; 32];
        public.copy_from_slice(dh.pubkey());
        Self { private, public }
    }
    pub fn public(&self) -> PublicKey {
        self.public
    }
    /// Exposes the private key for storage. Handle with care.
    pub fn private(&self) -> &[u8; 32] {
        &self.private
    }
}
impl std::fmt::Debug for Identity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Identity").finish_non_exhaustive()
    }
}

/// Output of a finished handshake.
pub(crate) struct Keys {
    pub send: Zeroizing<[u8; 32]>,
    pub recv: Zeroizing<[u8; 32]>,
    pub transcript: Vec<u8>,
    pub remote_cid: u32,
}
fn finish(mut noise: HandshakeState, remote_cid: u32) -> Keys {
    let transcript = noise.get_handshake_hash().to_vec();
    let (a, b) = noise.dangerously_get_raw_split();
    let (a, b) = (Zeroizing::new(a), Zeroizing::new(b));
    let (send, recv) = if noise.is_initiator() { (a, b) } else { (b, a) };
    Keys {
        send,
        recv,
        transcript,
        remote_cid,
    }
}

fn prologue(prefix: &[u8]) -> Vec<u8> {
    [LABEL, prefix].concat()
}

/// Proof that a server recently reached this client, for skipping the address check
/// of the next handshake. Works once, from the same IP address, for up to an hour,
/// until the server restarts. Opaque and not secret, but worthless once seen.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ResumeToken([u8; COOKIE]);
impl ResumeToken {
    /// For storage between runs.
    pub fn to_bytes(self) -> [u8; COOKIE] {
        self.0
    }
    pub fn from_bytes(bytes: [u8; COOKIE]) -> Self {
        Self(bytes)
    }
    fn id(&self) -> TokenId {
        token_id(&self.0)
    }
}

/// The random nonce in front of a token, which names it.
pub(crate) type TokenId = [u8; NONCE_LEN];
pub(crate) fn token_id(token: &[u8; COOKIE]) -> TokenId {
    let mut id = [0; NONCE_LEN];
    id.copy_from_slice(&token[..NONCE_LEN]);
    id
}

/// What a client wants beyond a plain handshake.
pub(crate) struct Extension {
    pub token: Option<ResumeToken>,
    /// Channel and payload.
    pub early: Option<(u8, Zeroizing<Vec<u8>>)>,
}
/// What came with the server's response.
#[derive(Default)]
pub(crate) struct Granted {
    pub token: Option<ResumeToken>,
    /// An early message the server did not take.
    pub refused: Option<(u8, Zeroizing<Vec<u8>>)>,
}

pub(crate) struct Initiator {
    identity: Identity,
    peer: PublicKey,
    /// The newest attempt is last. Each cookie starts another one if it has to be
    /// part of the encrypted payload, and the server may answer any of them.
    noise: Vec<HandshakeState>,
    /// Complete padded INIT packet.
    pub packet: Box<[u8; BASE_DATAGRAM]>,
    extension: Option<Extension>,
    /// Index of the attempt that succeeded, and the server's connection id.
    done: Option<(usize, u32)>,
    granted: Granted,
}
impl Initiator {
    pub fn new(
        id: &Identity,
        peer: &PublicKey,
        cid: u32,
        nonce: [u8; 8],
        extension: Option<Extension>,
    ) -> Result<Self, snow::Error> {
        let mut packet = Box::new([0; BASE_DATAGRAM]);
        packet[..4].copy_from_slice(match extension {
            Some(_) => &MAGIC_EXTENDED,
            None => &MAGIC,
        });
        packet[4..8].copy_from_slice(&cid.to_be_bytes());
        packet[8..PREFIX].copy_from_slice(&nonce);
        if let Some(token) = extension.as_ref().and_then(|x| x.token) {
            packet[PREFIX..PREFIX + COOKIE].copy_from_slice(&token.0);
        }
        let mut this = Self {
            identity: id.clone(),
            peer: *peer,
            noise: Vec::new(),
            packet,
            extension,
            done: None,
            granted: Granted::default(),
        };
        this.start()?;
        Ok(this)
    }
    /// Write a fresh first message for the cookie now in `packet`.
    fn start(&mut self) -> Result<(), snow::Error> {
        let mut noise = snow::Builder::new(PATTERN.parse()?)
            .local_private_key(&self.identity.private[..])?
            .remote_public_key(&self.peer)?
            .prologue(&prologue(&self.packet[..PREFIX]))?
            .build_initiator()?;
        let (head, message) = self.packet.split_at_mut(PREFIX + COOKIE);
        let cookie = &head[PREFIX..];
        match &self.extension {
            None => noise.write_message(&[], message)?,
            Some(x) => {
                let mut plain = Zeroizing::new([0; PLAIN]);
                plain[..COOKIE].copy_from_slice(cookie);
                // Without a cookie the server only answers with one.
                if let Some((channel, data)) = &x.early
                    && cookie != [0; COOKIE]
                {
                    plain[COOKIE..COOKIE + 2].copy_from_slice(&[1, *channel]);
                    plain[COOKIE + 2..COOKIE + 4]
                        .copy_from_slice(&(data.len() as u16).to_be_bytes());
                    if let Some(token) = &x.token {
                        plain[COOKIE + 4..EARLY_HEAD].copy_from_slice(&token.id());
                    }
                    plain[EARLY_HEAD..][..data.len()].copy_from_slice(data);
                }
                noise.write_message(&plain[..], message)?
            }
        };
        self.noise.push(noise);
        Ok(())
    }
    /// Install a cookie if the reply echoes this attempt's nonce.
    pub fn cookie(&mut self, datagram: &[u8]) -> bool {
        if datagram.len() != COOKIE_REPLY || datagram[5..13] != self.packet[8..PREFIX] {
            return false;
        }
        self.packet[PREFIX..PREFIX + COOKIE].copy_from_slice(&datagram[13..]);
        self.extension.is_none() || self.start().is_ok()
    }
    /// The next attempt comes from another address, which needs its own cookie.
    pub fn forget_cookie(&mut self) {
        self.packet[PREFIX..PREFIX + COOKIE].fill(0);
    }
    /// A forged response leaves the handshake able to accept the real one.
    pub fn response(&mut self, datagram: &[u8]) -> bool {
        self.read_response(datagram).is_some()
    }
    fn read_response(&mut self, datagram: &[u8]) -> Option<()> {
        let expected = match self.extension {
            Some(_) => RESPONSE_EXTENDED,
            None => RESPONSE,
        };
        if datagram.len() != expected {
            return None;
        }
        let mut plain = [0; MSG2_EXTENDED];
        for (i, noise) in self.noise.iter_mut().enumerate().rev() {
            let Ok(n) = noise.read_message(&datagram[5..], &mut plain) else {
                continue;
            };
            let (cid, rest) = plain[..n].split_first_chunk()?;
            if let Some(x) = self.extension.take() {
                let (taken, token) = rest.split_first()?;
                self.granted = Granted {
                    token: Some(ResumeToken(token.try_into().ok()?)),
                    refused: x.early.filter(|_| *taken == 0),
                };
            }
            self.done = Some((i, u32::from_be_bytes(*cid)));
            return Some(());
        }
        None
    }
    pub fn finish(mut self) -> Option<(Keys, Granted)> {
        let (i, remote_cid) = self.done?;
        Some((finish(self.noise.swap_remove(i), remote_cid), self.granted))
    }
}

/// A syntactically valid INIT.
pub(crate) struct Init<'a> {
    pub cid: u32,
    pub nonce: [u8; 8],
    pub extended: bool,
    prefix: &'a [u8],
    pub cookie: &'a [u8; COOKIE],
    message: &'a [u8],
}
impl<'a> Init<'a> {
    pub fn parse(datagram: &'a [u8]) -> Option<Self> {
        // The full-size requirement keeps our replies far smaller than the request.
        if datagram.len() != BASE_DATAGRAM {
            return None;
        }
        let extended = datagram[..4] == MAGIC_EXTENDED;
        if !extended && datagram[..4] != MAGIC {
            return None;
        }
        let mut r = Reader(datagram);
        let prefix = r.bytes(PREFIX)?;
        Some(Self {
            cid: u32::from_be_bytes(prefix[4..8].try_into().ok()?),
            nonce: prefix[8..].try_into().ok()?,
            extended,
            prefix,
            cookie: r.bytes(COOKIE)?.try_into().ok()?,
            message: r.bytes(if extended { MSG1 + PLAIN } else { MSG1 })?,
        })
    }
    /// Read the client's authenticated static key. This performs two X25519 operations.
    pub fn respond(&self, id: &Identity) -> Option<Responder> {
        let mut noise = snow::Builder::new(PATTERN.parse().ok()?)
            .local_private_key(&id.private[..])
            .ok()?
            .prologue(&prologue(self.prefix))
            .ok()?
            .build_responder()
            .ok()?;
        let mut plain = Zeroizing::new([0; MSG1 + PLAIN]);
        let n = noise.read_message(self.message, &mut plain[..]).ok()?;
        // Ties an extended INIT to a cookie made for it, and so to the present.
        // Otherwise a recorded one could be sent again with a cookie obtained later.
        if self.extended && (n != PLAIN || plain[..COOKIE] != self.cookie[..]) {
            return None;
        }
        let peer = noise.get_remote_static()?.try_into().ok()?;
        Some(Responder {
            noise,
            peer,
            client_cid: self.cid,
            plain,
        })
    }
}

pub(crate) struct Responder {
    noise: HandshakeState,
    pub peer: PublicKey,
    client_cid: u32,
    plain: Zeroizing<[u8; MSG1 + PLAIN]>,
}
impl Responder {
    /// Channel and payload of the message that came along.
    pub fn early(&self) -> Option<(u8, &[u8])> {
        let [has, channel, a, b] = *self.plain[COOKIE..].first_chunk()?;
        let len = u16::from_be_bytes([a, b]) as usize;
        let data = self.plain[EARLY_HEAD..PLAIN].get(..len)?;
        (has == 1 && len <= MAX_EARLY).then_some((channel, data))
    }
    /// The token the client started with, even if this INIT shows a cookie. The server must
    /// not take it any more, or an INIT held back with it would deliver the message again.
    pub fn token(&self) -> Option<TokenId> {
        let id = *self.plain[COOKIE + 4..].first_chunk()?;
        (id != [0; NONCE_LEN]).then_some(id)
    }
    /// Answer with our connection id, and for an extended INIT with whether its
    /// message was taken and a token.
    pub fn accept(
        mut self,
        cid: u32,
        extra: Option<(bool, ResumeToken)>,
    ) -> Option<(Response, Keys)> {
        let mut plain = [0; EXTRA];
        plain[..4].copy_from_slice(&cid.to_be_bytes());
        let mut used = 4;
        if let Some((taken, token)) = extra {
            plain[4] = u8::from(taken);
            plain[5..].copy_from_slice(&token.0);
            used = EXTRA;
        }
        let mut bytes = [0; RESPONSE_EXTENDED];
        bytes[0] = PKT_RESPONSE;
        bytes[1..5].copy_from_slice(&self.client_cid.to_be_bytes());
        let n = self
            .noise
            .write_message(&plain[..used], &mut bytes[5..])
            .ok()?;
        let response = Response { bytes, len: 5 + n };
        Some((response, finish(self.noise, self.client_cid)))
    }
}

/// A server's answer, kept to repeat it if it gets lost.
pub(crate) struct Response {
    bytes: [u8; RESPONSE_EXTENDED],
    len: usize,
}
impl Response {
    pub fn copy_to(&self, out: &mut [u8]) -> usize {
        out[..self.len].copy_from_slice(&self.bytes[..self.len]);
        self.len
    }
}

/// Things that must not count twice, each remembered until it would expire anyway.
pub(crate) struct Spent<K> {
    lifetime: Duration,
    most: usize,
    known: HashSet<K>,
    order: VecDeque<(Instant, K)>,
}
impl<K: Copy + Eq + Hash> Spent<K> {
    pub fn new(lifetime: u32, most: usize) -> Self {
        Self {
            // Lifetimes are counted in whole seconds.
            lifetime: Duration::from_secs(u64::from(lifetime) + 1),
            most,
            known: HashSet::new(),
            order: VecDeque::new(),
        }
    }
    pub fn contains(&self, key: &K) -> bool {
        self.known.contains(key)
    }
    /// Whether another one can be remembered. What cannot must not be accepted.
    pub fn room(&mut self, now: Instant) -> bool {
        while let Some((at, old)) = self.order.front()
            && now.saturating_duration_since(*at) >= self.lifetime
        {
            self.known.remove(old);
            self.order.pop_front();
        }
        self.order.len() < self.most
    }
    pub fn insert(&mut self, now: Instant, key: K) {
        if self.known.insert(key) {
            self.order.push_back((now, key));
        }
    }
}

/// Issues and accepts resume tokens, which show that an IP address was reached by an
/// authenticated session.
pub(crate) struct TokenJar {
    key: LessSafeKey,
    pub spent: Spent<TokenId>,
}
impl TokenJar {
    const LIFETIME: u32 = 3600;
    /// A quarter of a megabyte.
    const MOST: usize = 4096;
    pub fn new(key: &[u8; 32]) -> Self {
        let key = UnboundKey::new(&AES_256_GCM, key).expect("the key length is right");
        Self {
            key: LessSafeKey::new(key),
            spent: Spent::new(Self::LIFETIME, Self::MOST),
        }
    }
    /// The nonce must be random. Its 96 bits suffice for far more tokens than a
    /// process can issue under one key.
    pub fn issue(&self, from: IpAddr, secs: u32, nonce: [u8; NONCE_LEN]) -> Option<ResumeToken> {
        let mut token = [0; COOKIE];
        let (head, rest) = token.split_at_mut(NONCE_LEN);
        head.copy_from_slice(&nonce);
        let (body, tag) = rest.split_at_mut(COOKIE - NONCE_LEN - 16);
        body[..4].copy_from_slice(&secs.to_be_bytes());
        let sealed = self
            .key
            .seal_in_place_separate_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(octets(from)),
                body,
            )
            .ok()?;
        tag.copy_from_slice(sealed.as_ref());
        Some(ResumeToken(token))
    }
    /// Whether the token is ours, for this address, and has not expired or been used.
    pub fn valid(&self, from: IpAddr, token: &[u8; COOKIE], secs: u32) -> bool {
        self.opens(from, token, secs) && !self.spent.contains(&token_id(token))
    }
    /// The same, but it may have been used before.
    pub fn opens(&self, from: IpAddr, token: &[u8; COOKIE], secs: u32) -> bool {
        let mut body = *token;
        let Some((nonce, body)) = body.split_first_chunk_mut::<NONCE_LEN>() else {
            return false;
        };
        let nonce = Nonce::assume_unique_for_key(*nonce);
        let plain = self
            .key
            .open_in_place(nonce, Aad::from(octets(from)), body)
            .ok()
            .and_then(|p| p.first_chunk());
        let age = plain.and_then(|t| secs.checked_sub(u32::from_be_bytes(*t)));
        age.is_some_and(|a| a <= Self::LIFETIME)
    }
}
fn octets(ip: IpAddr) -> [u8; 16] {
    match ip {
        IpAddr::V4(v4) => v4.to_ipv6_mapped().octets(),
        IpAddr::V6(v6) => v6.octets(),
    }
}

/// Issues cookies bound to a source address without storing anything per client.
pub(crate) struct CookieJar {
    key: hmac::Key,
}
impl CookieJar {
    pub fn new(key: &[u8; 32]) -> Self {
        Self {
            key: hmac::Key::new(hmac::HMAC_SHA256, key),
        }
    }
    fn input(from: SocketAddr, init: &Init<'_>, time: [u8; 4]) -> [u8; 34] {
        let mut b = [0; 34];
        b[..16].copy_from_slice(&octets(from.ip()));
        b[16..18].copy_from_slice(&from.port().to_be_bytes());
        b[18..22].copy_from_slice(&init.cid.to_be_bytes());
        b[22..30].copy_from_slice(&init.nonce);
        b[30..].copy_from_slice(&time);
        b
    }
    pub fn issue(&self, from: SocketAddr, init: &Init<'_>, secs: u32) -> [u8; COOKIE_REPLY] {
        let time = secs.to_be_bytes();
        let tag = hmac::sign(&self.key, &Self::input(from, init, time));
        let mut out = [0; COOKIE_REPLY];
        out[0] = PKT_COOKIE;
        out[1..5].copy_from_slice(&init.cid.to_be_bytes());
        out[5..13].copy_from_slice(&init.nonce);
        out[13..17].copy_from_slice(&time);
        out[17..].copy_from_slice(tag.as_ref());
        out
    }
    pub fn valid(&self, from: SocketAddr, init: &Init<'_>, secs: u32) -> bool {
        let Some((time, tag)) = init.cookie.split_first_chunk::<4>() else {
            return false;
        };
        let age = secs.checked_sub(u32::from_be_bytes(*time));
        age.is_some_and(|a| a <= COOKIE_LIFETIME)
            && hmac::verify(&self.key, &Self::input(from, init, *time), tag).is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mutual_handshake_agrees_and_survives_forgeries() {
        let (a, b) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        assert_eq!(Identity::from_private(*a.private()).public(), a.public());
        let mut i = Initiator::new(&a, &b.public(), 5, [9; 8], None).unwrap();
        let r = Init::parse(&i.packet[..]).unwrap().respond(&b).unwrap();
        assert_eq!(r.peer, a.public());
        let (response, rk) = r.accept(77, None).unwrap();
        let response = response.bytes[..response.len].to_vec();
        for byte in 5..response.len() {
            let mut bad = response.clone();
            bad[byte] ^= 1;
            assert!(!i.response(&bad));
        }
        assert!(i.response(&response));
        let (ik, _) = i.finish().unwrap();
        assert_eq!((ik.remote_cid, rk.remote_cid), (77, 5));
        assert_eq!(*ik.send, *rk.recv);
        assert_eq!(*ik.recv, *rk.send);
        assert_ne!(*ik.send, *ik.recv);
        assert_eq!(ik.transcript, rk.transcript);
    }

    #[test]
    fn wrong_server_key_or_altered_prefix_fails() {
        let (a, b) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let i = Initiator::new(&a, &a.public(), 5, [9; 8], None).unwrap();
        assert!(Init::parse(&i.packet[..]).unwrap().respond(&b).is_none());
        let mut i = Initiator::new(&a, &b.public(), 5, [9; 8], None).unwrap();
        i.packet[4] ^= 1;
        assert!(Init::parse(&i.packet[..]).unwrap().respond(&b).is_none());
        assert!(Init::parse(&i.packet[..BASE_DATAGRAM - 1]).is_none());
    }

    #[test]
    fn the_spent_are_remembered_for_their_lifetime_within_bounds() {
        let start = Instant::now();
        let mut spent = Spent::new(10, 4096);
        let name = |i: usize| {
            let mut c = [0; COOKIE];
            c[..8].copy_from_slice(&i.to_be_bytes());
            c
        };
        for i in 0..4096 {
            assert!(spent.room(start));
            spent.insert(start, name(i));
        }
        let late = start + Duration::from_secs(10);
        assert!(!spent.room(late) && spent.contains(&name(0)));
        assert!(spent.room(late + Duration::from_secs(1)));
        assert!(!spent.contains(&name(0)));
    }

    #[test]
    fn tokens_bind_address_and_time() {
        let mut jar = TokenJar::new(&[1; 32]);
        let (now, ip): (_, IpAddr) = (Instant::now(), [192, 0, 2, 1].into());
        let ResumeToken(token) = jar.issue(ip, 50, [7; NONCE_LEN]).unwrap();
        assert!(jar.valid(ip, &token, 50) && jar.valid(ip, &token, 3650));
        assert!(!jar.valid(ip, &token, 49) && !jar.valid(ip, &token, 3651));
        assert!(!jar.valid([192, 0, 2, 2].into(), &token, 50));
        assert!(!TokenJar::new(&[2; 32]).valid(ip, &token, 50));
        for i in 0..COOKIE {
            let mut bad = token;
            bad[i] ^= 1;
            assert!(!jar.valid(ip, &bad, 50));
        }
        jar.spent.insert(now, token_id(&token));
        assert!(!jar.valid(ip, &token, 50) && jar.opens(ip, &token, 50));
    }

    #[test]
    fn cookies_bind_address_attempt_and_time() {
        let (a, b) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let jar = CookieJar::new(&[1; 32]);
        let from: SocketAddr = "192.0.2.1:9".parse().unwrap();
        let mut i = Initiator::new(&a, &b.public(), 5, [9; 8], None).unwrap();
        assert!(!jar.valid(from, &Init::parse(&i.packet[..]).unwrap(), 0));
        let reply = jar.issue(from, &Init::parse(&i.packet[..]).unwrap(), 50);
        let mut stray = reply;
        stray[6] ^= 1;
        assert!(!i.cookie(&stray));
        assert!(i.cookie(&reply));
        let init = Init::parse(&i.packet[..]).unwrap();
        assert!(jar.valid(from, &init, 50) && jar.valid(from, &init, 60));
        assert!(!jar.valid(from, &init, 61) && !jar.valid(from, &init, 49));
        assert!(!jar.valid("192.0.2.1:10".parse().unwrap(), &init, 50));
        assert!(!jar.valid("192.0.2.2:9".parse().unwrap(), &init, 50));
        assert!(!CookieJar::new(&[2; 32]).valid(from, &init, 50));
    }
}
