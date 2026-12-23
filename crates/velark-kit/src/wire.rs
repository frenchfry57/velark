//! Channels, message kinds, reading and writing.
use std::time::Duration;
use velark_native::ChannelConfig;

/// The channels of every session. Applications do not see them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) enum Channel {
    /// Hello, join, leave, errors.
    Control = 0,
    Calls = 1,
    Messages = 2,
    Voice = 3,
    State = 4,
    Video = 5,
    /// Large state snapshots.
    Bulk = 6,
}

/// Largest room message with its header.
pub(crate) const MAX_ROOM_MESSAGE: usize = 64 * 1024;

/// Both sides must use the same.
pub(crate) fn channels() -> Vec<ChannelConfig> {
    use Channel::*;
    const KB: usize = 1024;
    let ms = Duration::from_millis;
    let reliable = |c: Channel| ChannelConfig::reliable(c as u8);
    let unordered = |c: Channel, age| ChannelConfig::unordered(c as u8).max_age(ms(age));
    vec![
        reliable(Control).max_message(4 * KB).priority(0).window(64),
        reliable(Calls).max_message(MAX_ROOM_MESSAGE).priority(32),
        reliable(Messages)
            .max_message(MAX_ROOM_MESSAGE)
            .priority(64),
        unordered(Voice, 150)
            .max_message(2 * KB)
            .priority(16)
            .queue_bytes(32 * KB),
        unordered(State, 200)
            .max_message(16 * KB)
            .priority(48)
            .queue_bytes(64 * KB),
        unordered(Video, 250)
            .max_message(256 * KB)
            .priority(96)
            .queue_bytes(512 * KB),
        reliable(Bulk).max_message(MAX_ROOM_MESSAGE).priority(160),
    ]
}

/// Who handles a message. The upper half of its kind says so.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Area {
    Session,
    Rooms,
    State,
    Calls,
    Streams,
}
impl Area {
    /// The area of a kind, if it may arrive on this channel.
    pub fn of(kind: u8, channel: u8) -> Option<Self> {
        Some(match (kind >> 4, channel) {
            (0, 0) => Self::Session,
            (1, 0 | 2) => Self::Rooms,
            (2, 4 | 6) => Self::State,
            (3, 1) => Self::Calls,
            (4, 0 | 3 | 5) => Self::Streams,
            _ => return None,
        })
    }
}

/// Reads big-endian fields. Every method returns `None` when too little is left.
pub(crate) struct Reader<'a>(pub &'a [u8]);
#[allow(dead_code)] // The parts will use the rest.
impl<'a> Reader<'a> {
    pub fn bytes(&mut self, n: usize) -> Option<&'a [u8]> {
        let (head, rest) = self.0.split_at_checked(n)?;
        self.0 = rest;
        Some(head)
    }
    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        self.bytes(N)?.try_into().ok()
    }
    pub fn u8(&mut self) -> Option<u8> {
        self.array().map(u8::from_be_bytes)
    }
    pub fn u16(&mut self) -> Option<u16> {
        self.array().map(u16::from_be_bytes)
    }
    pub fn u32(&mut self) -> Option<u32> {
        self.array().map(u32::from_be_bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channels_have_the_ids_and_limits_that_the_design_promises() {
        let all = channels();
        let ids: Vec<_> = all.iter().map(|c| c.id).collect();
        assert_eq!(ids, [0, 1, 2, 3, 4, 5, 6]);
        let identity = velark_native::Identity::generate().unwrap();
        let config = velark_native::Config::new(identity, all);
        let held = config.receive_memory_per_session();
        assert!(held < 4 << 20, "a peer can make us hold {held} bytes");
    }

    #[test]
    fn kinds_are_only_valid_on_their_channels() {
        assert_eq!(Area::of(0x01, 0), Some(Area::Session));
        assert_eq!(Area::of(0x01, 1), None);
        assert_eq!(Area::of(0x10, Channel::Messages as u8), Some(Area::Rooms));
        assert_eq!(Area::of(0x20, Channel::Bulk as u8), Some(Area::State));
        assert_eq!(Area::of(0x30, Channel::Calls as u8), Some(Area::Calls));
        assert_eq!(Area::of(0x40, Channel::Video as u8), Some(Area::Streams));
        assert!((0..=255).all(|channel| Area::of(0x50, channel).is_none()));
    }
}
