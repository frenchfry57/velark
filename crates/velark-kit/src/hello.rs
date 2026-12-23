//! The first message of both sides: what they speak and what they accept.
use crate::wire::{MAX_ROOM_MESSAGE, Reader};
use std::time::Duration;

/// Raise it with every change of the wire format.
const VERSION: u16 = 1;
/// The oldest version this one can still speak.
const OLDEST: u16 = 1;
/// Optional abilities, one bit each. There are none yet.
const FEATURES: u32 = 0;
/// How long a session may last without agreement.
pub(crate) const PATIENCE: Duration = Duration::from_secs(10);

pub(crate) const HELLO: u8 = 0x01;
/// The hello of the receiver has arrived, so it may send everything now.
pub(crate) const WELCOME: u8 = 0x02;

/// What this node accepts. Every value has a bound, so that no peer can exhaust it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Limits {
    /// Sessions at the same time, 1 to 65535.
    pub sessions: usize,
    /// Sessions at the same time with one key.
    pub sessions_per_key: usize,
    /// Largest room message in bytes, at most 64,000.
    pub message: u32,
    /// Calls that one peer may have in flight.
    pub calls: u16,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            sessions: 1024,
            sessions_per_key: 4,
            message: 64_000,
            calls: 64,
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
}
/// What both sides support, and what the peer accepts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) struct Agreed {
    pub version: u16,
    pub features: u32,
    pub message: u32,
    pub calls: u16,
}
impl Hello {
    pub fn new(limits: &Limits) -> Self {
        Self {
            version: VERSION,
            features: FEATURES,
            message: limits.message.min(64_000),
            calls: limits.calls,
        }
    }
    pub fn write(&self) -> Vec<u8> {
        let mut out = vec![HELLO];
        out.extend(self.version.to_be_bytes());
        out.extend(self.features.to_be_bytes());
        out.extend(self.message.to_be_bytes());
        out.extend(self.calls.to_be_bytes());
        out
    }
    /// A later version may add fields at the end, which this one ignores.
    pub fn read(body: &[u8]) -> Option<Self> {
        let mut r = Reader(body);
        Some(Self {
            version: r.u16()?,
            features: r.u32()?,
            message: r.u32()?,
            calls: r.u16()?,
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
        assert_eq!(sent.len(), 13);
        for n in 1..sent.len() {
            assert_eq!(Hello::read(&sent[1..n]), None, "{n} bytes");
        }
        sent.extend(b"from the future");
        assert_eq!(Hello::read(&sent[1..]), Some(ours));
    }

    #[test]
    fn peers_use_the_lower_version_and_common_features() {
        let ours = Hello {
            version: 1,
            features: 0b110,
            message: 10,
            calls: 1,
        };
        let theirs = Hello {
            version: 7,
            features: 0b011,
            message: 20,
            calls: 2,
        };
        let expected = Agreed {
            version: 1,
            features: 0b010,
            message: 20,
            calls: 2,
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
