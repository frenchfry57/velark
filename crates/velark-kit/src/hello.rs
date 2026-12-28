//! The first message of both sides: what they speak and what they accept.
use crate::wire::{MAX_ROOM_MESSAGE, Reader};
use std::time::Duration;

/// Raise it with every change of the wire format.
const VERSION: u16 = 1;
/// The oldest version this one can still speak.
const OLDEST: u16 = 1;
/// Advice on the bit rate of video, frames that say what they need, and asking for key
/// frames. Messages for these are only sent to a peer that has this bit.
pub(crate) const VIDEO_FEEDBACK: u32 = 1;
/// It accepts `MANY` segments of room messages.
pub(crate) const LONG_WAYS: u32 = 2;
/// It dials again if the server says that it stops. A node from before takes the code
/// that says so for a violation, so it is not sent one.
pub(crate) const REJOINS: u32 = 16;
/// It knows pipes and their channel.
pub(crate) const PIPES: u32 = 4;
/// It knows streams of data and their channel.
pub(crate) const DATA: u32 = 8;
/// It can be introduced to another client.
pub(crate) const DIRECT: u32 = 32;
/// Pipes from a server to its client may have `FAR` segments on the way, and grants to match.
pub(crate) const FAR_PIPES: u32 = 64;
/// It knows the channel for calls in any order.
pub(crate) const LOOSE_CALLS: u32 = 128;
/// Optional abilities, one bit each.
const FEATURES: u32 =
    VIDEO_FEEDBACK | LONG_WAYS | PIPES | DATA | REJOINS | DIRECT | FAR_PIPES | LOOSE_CALLS;
/// How long a session may last without agreement.
pub(crate) const PATIENCE: Duration = Duration::from_secs(10);

pub(crate) const HELLO: u8 = 0x01;
/// The hello of the receiver has arrived, so it may send everything now.
pub(crate) const WELCOME: u8 = 0x02;
/// In place of a hello, from a client that wants to know how its socket looks from outside.
/// Holds the number of the attempt that it is for.
pub(crate) const LOOK: u8 = 0x03;
/// The answer: an address.
pub(crate) const SEEN: u8 = 0x04;

/// What this node accepts. Every value has a bound, so that no peer can exhaust it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Limits {
    /// Sessions at the same time, 1 to 65535.
    pub sessions: usize,
    /// How long a session lasts without a word from the peer, held to 1 to 60 seconds.
    pub idle_timeout: Duration,
    /// Sessions at the same time with one key. One more ends the oldest, with
    /// `Reason::Replaced`.
    pub sessions_per_key: usize,
    /// How many of the sessions may have keys that the server does not know. The
    /// application tells them from others by the key in `Event::Connected`. 0 admits none.
    pub strangers: usize,
    /// How many of those may come from one address, or one IPv6 /64. Everybody behind one
    /// home, school or office router counts together. A higher number lets one host take
    /// more of `strangers`.
    pub strangers_per_address: usize,
    /// Largest room message in bytes, at most 64,000.
    pub message: u32,
    /// Calls that one peer may have in flight.
    pub calls: u16,
    /// Rooms that one session may be in, and joins that it may have in flight.
    pub rooms: u16,
    /// Members of one room, at most 1024.
    pub members: u16,
    /// Streams that one client may have open.
    pub streams: u16,
    /// Streams of others that a client keeps, at least 1. Each can hold 64 KiB of voice.
    pub incoming_streams: u16,
    /// Keys that one room may hold.
    pub state_keys: usize,
    /// Bytes of values that one room may hold.
    pub state_bytes: usize,
    /// Removals that one room remembers. A member that fell behind the oldest one gets
    /// the whole state again.
    pub state_removals: usize,
    /// How often a second a server sends changes of state, 1 to 1000.
    pub state_rate: u32,
    /// Clients: how long to keep dialing without a usable session after one was lost.
    /// Zero never dials again. A server does not use this.
    pub reconnect: Duration,
    /// The lowest and the highest bit rate that is advised for a video stream, in bits a
    /// second.
    pub video_floor: u64,
    /// See `video_floor`.
    pub video_ceiling: u64,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            sessions: 1024,
            idle_timeout: Duration::from_secs(15),
            sessions_per_key: 4,
            strangers: 0,
            strangers_per_address: 8,
            message: 64_000,
            calls: 64,
            rooms: 8,
            members: 256,
            streams: 8,
            incoming_streams: 128,
            state_keys: 4096,
            state_bytes: 1 << 20,
            state_removals: 4096,
            state_rate: 20,
            reconnect: Duration::from_secs(300),
            video_floor: 100_000,
            video_ceiling: 8_000_000,
        }
    }
}
impl Limits {
    /// The default for a server that anybody may connect to, up to `sessions` at the same time.
    /// At most 8 of these come from one address: for more clients behind one router, or on one
    /// computer, raise `strangers_per_address` too.
    ///
    /// Everybody has a key also then. Who may enter a room is decided for each
    /// [`JoinRequest`](crate::JoinRequest).
    pub fn anyone(sessions: usize) -> Self {
        Self {
            sessions,
            strangers: sessions,
            ..Self::default()
        }
    }
}
const _: () = assert!(MAX_ROOM_MESSAGE > 64_000);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Hello {
    pub version: u16,
    pub features: u32,
    pub message: u32,
    pub calls: u16,
    pub state_keys: u32,
    pub state_bytes: u32,
}
/// What both sides support, and what the peer accepts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) struct Agreed {
    pub version: u16,
    pub features: u32,
    pub message: u32,
    pub calls: u16,
    pub state_keys: u32,
    pub state_bytes: u32,
}
/// A limit as it goes on the wire.
pub(crate) fn wire(limit: usize) -> u32 {
    u32::try_from(limit).unwrap_or(u32::MAX)
}
impl Hello {
    pub fn new(limits: &Limits) -> Self {
        Self {
            version: VERSION,
            features: FEATURES,
            message: limits.message.min(64_000),
            calls: limits.calls,
            state_keys: wire(limits.state_keys),
            state_bytes: wire(limits.state_bytes),
        }
    }
    pub fn write(&self) -> Vec<u8> {
        let mut out = vec![HELLO];
        out.extend(self.version.to_be_bytes());
        out.extend(self.features.to_be_bytes());
        out.extend(self.message.to_be_bytes());
        out.extend(self.calls.to_be_bytes());
        out.extend(self.state_keys.to_be_bytes());
        out.extend(self.state_bytes.to_be_bytes());
        out
    }
    /// A later version may add fields at the end, which this one ignores.
    pub fn read(body: &[u8]) -> Option<Self> {
        let mut r = Reader(body);
        Some(Self {
            version: r.u16()?,
            features: r.u32()?,
            // Nothing larger fits the channel, whatever the peer claims.
            message: r.u32()?.min(64_000),
            calls: r.u16()?,
            state_keys: r.u32()?,
            state_bytes: r.u32()?,
        })
    }
    /// `None` without a common version.
    pub fn agree(&self, peer: &Self) -> Option<Agreed> {
        let version = self.version.min(peer.version);
        (version >= OLDEST).then_some(Agreed {
            version,
            features: self.features & peer.features,
            message: peer.message,
            calls: peer.calls,
            state_keys: peer.state_keys,
            state_bytes: peer.state_bytes,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hello_survives_the_wire_and_later_additions() {
        let ours = Hello::new(&Limits::default());
        let mut sent = ours.write();
        assert_eq!(sent.len(), 21);
        for n in 1..sent.len() {
            assert_eq!(Hello::read(&sent[1..n]), None, "{n} bytes");
        }
        sent.extend(b"from the future");
        assert_eq!(Hello::read(&sent[1..]), Some(ours));
    }

    #[test]
    fn no_peer_is_believed_to_take_more_than_the_channel_does() {
        let mut claim = Hello::new(&Limits::default());
        claim.message = u32::MAX;
        let read = Hello::read(&claim.write()[1..]).unwrap();
        assert_eq!(read.message, 64_000);
    }

    #[test]
    fn peers_use_the_lower_version_and_common_features() {
        let ours = Hello {
            version: 1,
            features: 0b110,
            message: 10,
            calls: 1,
            state_keys: 1,
            state_bytes: 1,
        };
        let theirs = Hello {
            version: 7,
            features: 0b011,
            message: 20,
            calls: 2,
            state_keys: 3,
            state_bytes: 4,
        };
        let expected = Agreed {
            version: 1,
            features: 0b010,
            message: 20,
            calls: 2,
            state_keys: 3,
            state_bytes: 4,
        };
        assert_eq!(ours.agree(&theirs), Some(expected));
        assert_eq!(
            ours.agree(&Hello {
                version: 0,
                ..theirs
            }),
            None
        );
    }
}
