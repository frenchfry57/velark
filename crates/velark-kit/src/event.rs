//! What the application gets to see.
use crate::{
    calls::Call,
    direct::Introduction,
    handle::{Handle, Room},
    jitter::Frame,
    part::{MemberId, PeerId, RoomId},
    pipes::PipeOffer,
    quality::Quality,
    rooms::{JoinError, JoinRequest},
    streams::{StreamId, StreamKind},
};
use velark_native::{CloseReason, PublicKey};

/// Something that happened, from `Node::next`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
#[allow(missing_docs)] // The fields say what they are, and the variants the rest.
pub enum Event {
    /// A peer proved that it owns `key` and speaks a version that we understand.
    Connected { peer: PeerId, key: PublicKey },
    /// The last event about this peer.
    Disconnected {
        peer: PeerId,
        reason: Reason,
        /// True on a client that is going to dial the server again, which it does after an
        /// accident unless `Limits::reconnect` is zero. It may still give up later, and
        /// `next` then returns `Error::Ended`. False means that no new session will come.
        /// Always false on a server.
        reconnecting: bool,
    },
    /// Server only: someone wants to join a room.
    JoinRequest(JoinRequest),
    /// On a client, `MemberId::SERVER` marks what the server says itself.
    Message {
        room: Room,
        from: MemberId,
        body: Vec<u8>,
    },
    /// Also reported on a client for those who were there when it joined. `peer` is only
    /// known on the server.
    MemberJoined {
        room: Room,
        member: MemberId,
        peer: Option<PeerId>,
    },
    /// A member left, lost its session or was put out. `peer` is only known on the server.
    MemberLeft {
        room: Room,
        member: MemberId,
        peer: Option<PeerId>,
    },
    /// Client only: the server put us out of the room. The end of the session is not
    /// reported like this, `Disconnected` says it.
    Removed { room: Room, code: u8 },
    /// Client only: we are in a room again that we were in when the session was lost, as
    /// a new member. `was` is the `Room::number` of the old one, which fails with `Gone`.
    /// Ids are no help here: after two losses in a row two old rooms may have the same.
    Rejoined { room: Room, was: u64 },
    /// Client only: the server did not let us back in, so the room of this number is forgotten.
    RejoinFailed { was: u64, error: JoinError },
    /// A value of a room changed. `None` means that the key was removed.
    State {
        room: Room,
        key: u32,
        value: Option<Vec<u8>>,
    },
    /// Client only, after `Rejoined`: the state of the room is current again. What differs
    /// from before the loss was reported before this.
    Resynced { room: Room },
    /// A peer asks for something. See `Call`.
    Call(Call),
    /// A peer wants to send bytes of any number. See `PipeOffer`.
    Pipe(PipeOffer),
    /// Client only: the server suggests a direct connection to another client. See
    /// `Node::meet`.
    Introduced(Introduction),
    /// A member started a stream. Always comes before its first frame.
    StreamOpened {
        room: Room,
        from: MemberId,
        stream: StreamId,
        kind: StreamKind,
    },
    /// A frame to play or show now. On a server only of the kinds that `Room::hear` asked for,
    /// as they come: voice did not pass a jitter buffer there. `MemberId::SERVER` marks a stream
    /// of the server.
    Stream {
        room: Room,
        from: MemberId,
        stream: StreamId,
        kind: StreamKind,
        frame: Frame,
    },
    /// The last event about this stream.
    StreamClosed {
        room: Room,
        from: MemberId,
        stream: StreamId,
    },
    /// Client only: the way takes more or less of our video stream than before. See
    /// `Stream::bitrate`.
    Bitrate {
        room: Room,
        stream: StreamId,
        bits_per_second: u64,
    },
    /// Client only: somebody who watches our video stream cannot go on without a key
    /// frame. See `Stream::push_video`.
    KeyFrameWanted { room: Room, stream: StreamId },
    /// The grade of the connection to a peer has changed. See `Node::quality`.
    Quality { peer: PeerId, quality: Quality },
}
impl Event {
    /// The room that it is about.
    pub(crate) fn room(&self) -> Option<RoomId> {
        match self {
            Self::Message { room, .. }
            | Self::MemberJoined { room, .. }
            | Self::MemberLeft { room, .. }
            | Self::Removed { room, .. }
            | Self::Rejoined { room, .. }
            | Self::State { room, .. }
            | Self::StreamOpened { room, .. }
            | Self::Stream { room, .. }
            | Self::StreamClosed { room, .. }
            | Self::Resynced { room }
            | Self::Bitrate { room, .. }
            | Self::KeyFrameWanted { room, .. } => Some(room.id),
            Self::Connected { .. }
            | Self::Disconnected { .. }
            | Self::JoinRequest(_)
            | Self::Call(_)
            | Self::Pipe(_)
            | Self::Introduced(_)
            | Self::RejoinFailed { .. }
            | Self::Quality { .. } => None,
        }
    }
    pub(crate) fn only_newest_counts(&self) -> bool {
        matches!(
            self,
            Self::Quality { .. } | Self::Bitrate { .. } | Self::KeyFrameWanted { .. }
        )
    }
    /// Whether an older event that still waits is of no use beside this one.
    pub(crate) fn replaces(&self, older: &Event) -> bool {
        match (self, older) {
            (Self::Quality { peer: a, .. }, Self::Quality { peer: b, .. }) => a == b,
            (
                Self::Bitrate {
                    room: a, stream: s, ..
                },
                Self::Bitrate {
                    room: b, stream: t, ..
                },
            )
            | (
                Self::KeyFrameWanted { room: a, stream: s },
                Self::KeyFrameWanted { room: b, stream: t },
            ) => a.id == b.id && s == t,
            _ => false,
        }
    }
    /// Bytes that it holds beside itself.
    pub(crate) fn payload(&self) -> usize {
        match self {
            Self::JoinRequest(ask) => 256 + ask.room().len() + ask.ticket().len(),
            Self::Message { body, .. } => body.len(),
            Self::State { value, .. } => value.as_ref().map_or(0, Vec::len),
            Self::Call(call) => 128 + call.body().len(),
            Self::Pipe(pipe) => 256 + pipe.label().len(),
            Self::Stream { frame, .. } => frame.data.len(),
            _ => 0,
        }
    }
    /// Parts know no handles. Give one to the events that the application can answer.
    pub(crate) fn attach(&mut self, handle: &Handle) {
        if let Self::Rejoined { room, .. } = self {
            room.handle.take_notice();
        }
        match self {
            Self::JoinRequest(ask) => ask.attach(handle),
            Self::Call(call) => call.attach(handle),
            Self::Pipe(pipe) => pipe.attach(handle),
            Self::Introduced(introduction) => introduction.attach(handle),
            Self::Rejoined { room, .. }
            | Self::Message { room, .. }
            | Self::MemberJoined { room, .. }
            | Self::MemberLeft { room, .. }
            | Self::Removed { room, .. }
            | Self::State { room, .. }
            | Self::StreamOpened { room, .. }
            | Self::Stream { room, .. }
            | Self::StreamClosed { room, .. }
            | Self::Bitrate { room, .. }
            | Self::KeyFrameWanted { room, .. }
            | Self::Resynced { room } => room.handle = handle.at(room.handle.era()),
            _ => {}
        }
    }
}

/// Why a session ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Reason {
    /// This side ended it.
    Local,
    /// The application on the other side ended it with this code.
    Remote(u8),
    /// Nothing arrived for too long.
    Lost,
    /// The two sides have no version in common.
    Version,
    /// One side broke the protocol, or did not say hello in time.
    Violation,
    /// More had to be sent than the peer took.
    Slow,
    /// A newer session of the same key took its place, see `Limits::sessions_per_key`. A client
    /// that hears this does not connect again, or it would take the place of the next one.
    Replaced,
    /// The server stopped.
    Shutdown,
}
/// The codes that the kit itself closes with. Those of the application are below 256.
const VERSION: u16 = 0xff01;
const VIOLATION: u16 = 0xff02;
const SLOW: u16 = 0xff03;
pub(crate) const SHUTDOWN: u16 = 0xff04;
const REPLACED: u16 = 0xff05;

impl Reason {
    /// What to tell the peer.
    pub(crate) fn code(self) -> u16 {
        match self {
            Self::Version => VERSION,
            Self::Violation => VIOLATION,
            Self::Slow => SLOW,
            Self::Shutdown => SHUTDOWN,
            Self::Replaced => REPLACED,
            Self::Remote(code) => code.into(),
            Self::Local | Self::Lost => 0,
        }
    }
    pub(crate) fn from_engine(reason: CloseReason) -> Self {
        match reason {
            CloseReason::Local => Self::Local,
            CloseReason::Peer(VERSION) => Self::Version,
            CloseReason::Peer(SLOW) => Self::Slow,
            CloseReason::Peer(SHUTDOWN) => Self::Shutdown,
            CloseReason::Superseded | CloseReason::Peer(REPLACED) => Self::Replaced,
            CloseReason::Peer(code) => u8::try_from(code).map_or(Self::Violation, Self::Remote),
            CloseReason::Idle | CloseReason::HandshakeTimeout => Self::Lost,
            CloseReason::Protocol => Self::Violation,
            // A reason that came after this was written.
            _ => Self::Lost,
        }
    }
}
