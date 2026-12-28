//! Channels, message kinds, reading and writing.
use crate::{
    calls,
    part::Role,
    pipes::{CHUNK, FAR_WINDOW, MOST_WINDOW},
    state,
};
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
    /// Pipes, only with a peer that has `hello::PIPES`.
    Pipes = 7,
    /// Streams of data, only with a peer that has `hello::DATA`.
    Data = 8,
    /// Calls to and from a peer that has `hello::LOOSE_CALLS`, in place of `Calls`. A lost one
    /// holds up no other.
    LooseCalls = 9,
}

/// Largest room message with its header.
pub(crate) const MAX_ROOM_MESSAGE: usize = 64 * 1024;

/// Room messages that may be on the way to one peer. The session ends when they are more.
pub(crate) const MESSAGES_WAITING: usize = 1 << 20;

/// What the engine must be able to hold for a part that has up to `window` bytes on the way,
/// so that it never refuses one. The peer tells the part what arrived. But the engine keeps a
/// segment until it is acknowledged, and all that were sent after it. After a loss the part can
/// hear first, and then these are a whole window of `segments` that it counts no more.
const fn room(window: usize, segments: usize) -> usize {
    /// The longest that the engine makes.
    const SEGMENT: usize = 1400;
    window + segments * SEGMENT
}
const CALLS_WAITING: usize = room(calls::WINDOW, USUAL);
const SNAPSHOT_WAITING: usize = room(state::MOST_BULK, USUAL);
/// A client takes more from its server than a server from each of many clients.
const fn pipes_waiting(role: Role) -> usize {
    match role {
        Role::Server => room(FAR_WINDOW, FAR),
        Role::Client => room(MOST_WINDOW, MANY),
    }
}
/// All channels together, with what the others below may hold. If it were less, much video could
/// make the engine refuse a part of a pipe.
pub(crate) const fn session_waiting(role: Role) -> usize {
    2 * CALLS_WAITING + SNAPSHOT_WAITING + pipes_waiting(role) + MESSAGES_WAITING + 928 * 1024
}

/// Segments of room messages that every version takes, and those that a peer with
/// `hello::LONG_WAYS` takes: enough for 45 Mbit/s at 100 ms.
const USUAL: usize = 128;
pub(crate) const MANY: usize = 512;
/// Segments of pipes that a client takes from a server: enough for 135 Mbit/s at 100 ms.
/// The engine has room for 1984 packets on the way. A pipe that took all of them would make
/// calls wait for a free one.
pub(crate) const FAR: usize = 1536;

/// Packets that calls and messages let pass, so that they get through even where voices alone
/// are more than the line can carry.
const PATIENCE: u8 = 8;

/// Both sides must use the same, apart from how much may wait and be on the way.
pub(crate) fn channels(role: Role) -> Vec<ChannelConfig> {
    use Channel::*;
    const KB: usize = 1024;
    let ms = Duration::from_millis;
    let reliable = |c: Channel| ChannelConfig::reliable(c as u8);
    let unordered = |c: Channel, age| ChannelConfig::unordered(c as u8).max_age(ms(age));
    vec![
        reliable(Control).max_message(4 * KB).priority(0).window(64),
        reliable(Calls)
            .max_message(MAX_ROOM_MESSAGE)
            .priority(32)
            .queue_bytes(CALLS_WAITING)
            .window(USUAL)
            .patience(PATIENCE),
        reliable(Messages)
            .max_message(MAX_ROOM_MESSAGE)
            // As calls, to take turns with them. Else many calls would hold up every message.
            .priority(32)
            .queue_bytes(MESSAGES_WAITING)
            .patience(PATIENCE)
            .window(USUAL)
            .accept(MANY),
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
        reliable(Bulk)
            .max_message(MAX_ROOM_MESSAGE)
            // As video, to take turns with it. Else video on a tight line would keep a new member
            // waiting for the state.
            .priority(96)
            .queue_bytes(SNAPSHOT_WAITING)
            .window(USUAL),
        reliable(Pipes)
            .max_message(CHUNK + 5)
            .priority(192)
            .queue_bytes(pipes_waiting(role))
            .window(MANY)
            .accept(match role {
                Role::Server => MANY,
                Role::Client => FAR,
            }),
        unordered(Data, 150)
            .max_message(16 * KB)
            .priority(40)
            .prompt(true)
            .queue_bytes(64 * KB),
        reliable(LooseCalls)
            .ordered(false)
            .max_message(MAX_ROOM_MESSAGE)
            .priority(32)
            .queue_bytes(CALLS_WAITING)
            .window(USUAL)
            .patience(PATIENCE),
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
    Pipes,
    Direct,
}
impl Area {
    /// The area of a kind, if it may arrive on this channel.
    pub fn of(kind: u8, channel: u8) -> Option<Self> {
        Some(match (kind >> 4, channel) {
            (0, 0) => Self::Session,
            (1, 0 | 2) => Self::Rooms,
            (2, 4 | 6) => Self::State,
            (3, 1 | 9) => Self::Calls,
            // Opens and closes keep the order of joins and leaves. Frames have a channel
            // for their kind of media.
            (4, 2) if matches!(kind, 0x40 | 0x41 | 0x45 | 0x48 | 0x49 | 0x4d | 0x4e) => {
                Self::Streams
            }
            (4, 3) if matches!(kind, 0x42 | 0x4a) => Self::Streams,
            (4, 5) if matches!(kind, 0x43 | 0x44 | 0x4b | 0x4c) => Self::Streams,
            (4, 8) if matches!(kind, 0x46 | 0x4f) => Self::Streams,
            // What the reader says does not wait behind data that goes the same way.
            (5, 7) if kind <= 0x53 => Self::Pipes,
            (5, 1) if (0x54..=0x57).contains(&kind) => Self::Pipes,
            (6, 0) if kind <= 0x63 => Self::Direct,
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
    pub fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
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
    pub fn u64(&mut self) -> Option<u64> {
        self.array().map(u64::from_be_bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channels_have_the_ids_and_limits_that_the_design_promises() {
        // A server has many sessions, a client has one.
        for (role, most) in [(Role::Server, 4 << 20), (Role::Client, 5 << 20)] {
            let all = channels(role);
            let ids: Vec<_> = all.iter().map(|c| c.id).collect();
            assert_eq!(ids, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
            let identity = velark_native::Identity::generate().unwrap();
            let config = velark_native::Config::new(identity, all);
            let held = config.receive_memory_per_session();
            assert!(held < most, "a peer can make us hold {held} bytes");
        }
    }

    #[test]
    fn kinds_are_only_valid_on_their_channels() {
        assert_eq!(Area::of(0x01, 0), Some(Area::Session));
        assert_eq!(Area::of(0x01, 1), None);
        assert_eq!(Area::of(0x10, Channel::Messages as u8), Some(Area::Rooms));
        assert_eq!(Area::of(0x20, Channel::Bulk as u8), Some(Area::State));
        assert_eq!(Area::of(0x30, Channel::Calls as u8), Some(Area::Calls));
        // Every kind of the streams has exactly one channel.
        for kind in 0x40..=0x4f {
            let on: Vec<_> = (0..=255).filter(|&c| Area::of(kind, c).is_some()).collect();
            let expected: &[u8] = match kind {
                0x40 | 0x41 | 0x45 | 0x48 | 0x49 | 0x4d | 0x4e => &[Channel::Messages as u8],
                0x42 | 0x4a => &[Channel::Voice as u8],
                0x43 | 0x44 | 0x4b | 0x4c => &[Channel::Video as u8],
                0x46 | 0x4f => &[Channel::Data as u8],
                _ => &[],
            };
            assert_eq!(on, expected, "{kind:#x}");
        }
        assert_eq!(Area::of(0x51, Channel::Pipes as u8), Some(Area::Pipes));
        assert_eq!(Area::of(0x51, Channel::Calls as u8), None);
        assert_eq!(Area::of(0x57, Channel::Calls as u8), Some(Area::Pipes));
        assert_eq!(Area::of(0x57, Channel::Pipes as u8), None);
        assert_eq!(Area::of(0x63, 0), Some(Area::Direct));
        assert_eq!(Area::of(0x64, 0), None);
        assert!((0..=255).all(|channel| Area::of(0x70, channel).is_none()));
    }

    /// Else the engine could refuse what a part may send, and that ends the session.
    #[test]
    fn the_engine_holds_all_that_the_parts_may_send() {
        for (role, pipes, segments) in [
            (Role::Server, FAR_WINDOW, FAR),
            (Role::Client, MOST_WINDOW, MANY),
        ] {
            let all = channels(role);
            for (channel, window, segments) in [
                (Channel::Calls, calls::WINDOW, USUAL),
                (Channel::LooseCalls, calls::WINDOW, USUAL),
                (Channel::Bulk, state::MOST_BULK, USUAL),
                (Channel::Pipes, pipes, segments),
            ] {
                let c = all.iter().find(|c| c.id == channel as u8).unwrap();
                assert!(c.queue_bytes >= window + segments * 1400, "{channel:?}");
            }
            let sum: usize = all.iter().map(|c| c.queue_bytes).sum();
            assert_eq!(sum, session_waiting(role));
        }
    }
}
