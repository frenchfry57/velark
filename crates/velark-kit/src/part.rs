//! What rooms, state, calls and streams have in common.
use crate::{event::Event, hello::Agreed, wire::Channel};
use std::time::Instant;

/// Names one session with a peer. It is never used again, not even for the same peer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PeerId(pub(crate) u64);

/// Names a room of the server for as long as the room exists.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RoomId(pub(crate) u16);

/// Names a member of one room. The server assigns it, and it is not used again in that room.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct MemberId(pub(crate) u32);

impl PeerId {
    /// Never 0.
    pub fn get(self) -> u64 {
        self.0
    }
}
impl From<u64> for PeerId {
    fn from(id: u64) -> Self {
        Self(id)
    }
}
// Ids may be made from numbers, so that an application can put them in its own messages.
// Nothing trusts one: every use looks it up, and no `Room` can be made from a `RoomId`. `Node::room`
// takes a number that also tells rooms of one id apart.
impl RoomId {
    /// The number behind it, for messages of your own.
    pub fn get(self) -> u16 {
        self.0
    }
}
impl From<u16> for RoomId {
    fn from(id: u16) -> Self {
        Self(id)
    }
}
impl From<RoomId> for u16 {
    fn from(id: RoomId) -> Self {
        id.0
    }
}
impl MemberId {
    /// The number behind it, for messages of your own.
    pub fn get(self) -> u32 {
        self.0
    }
}
impl From<u32> for MemberId {
    fn from(id: u32) -> Self {
        Self(id)
    }
}
impl From<MemberId> for u32 {
    fn from(id: MemberId) -> Self {
        id.0
    }
}

/// The server owns all rooms and decides. A client has one peer, which is the server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Role {
    Server,
    Client,
}

/// The peer did what a correct peer cannot do. Its session ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Violation;

/// Somebody entered or left a room. Only `rooms` reports this, and all parts hear of it.
///
/// On the server `peer` is the client that is the member. On a client `peer` is the server
/// and `member` is the client itself: these are the rooms that it is in. Other members are
/// told apart by their `MemberId` only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Membership {
    pub room: RoomId,
    pub peer: PeerId,
    pub member: MemberId,
    /// Tells rooms of one id apart, see `Rooms::stale`.
    pub era: u32,
    /// False if it left.
    pub inside: bool,
}

/// Collects what a part wants to happen.
#[derive(Default)]
pub(crate) struct Out {
    pub sends: Vec<(PeerId, Channel, Vec<u8>)>,
    pub events: Vec<Event>,
    pub moves: Vec<Membership>,
    /// Rooms that the application has left and wants to hear nothing more of.
    pub forget: Vec<RoomId>,
}
impl Out {
    /// Send a message that begins with its kind. If a reliable one finds the queue of the
    /// peer full, the session ends with `Reason::Slow`.
    pub fn send(&mut self, to: PeerId, channel: Channel, message: Vec<u8>) {
        self.sends.push((to, channel, message));
    }
    pub fn event(&mut self, event: Event) {
        self.events.push(event);
    }
    /// Tell all parts, including the caller, once the caller is done.
    pub fn moved(&mut self, membership: Membership) {
        self.moves.push(membership);
    }
}

/// A state machine without I/O, clock or task. It must bound everything that a peer can
/// make it keep.
pub(crate) trait Part {
    /// A peer can be talked to from now on.
    fn came(&mut self, _now: Instant, _peer: PeerId, _agreed: &Agreed, _out: &mut Out) {}
    /// A message of one of this part's kinds, on a channel where that is allowed.
    fn receive(
        &mut self,
        now: Instant,
        from: PeerId,
        kind: u8,
        body: &[u8],
        out: &mut Out,
    ) -> Result<(), Violation>;
    /// Somebody entered or left a room.
    fn moved(&mut self, _now: Instant, _membership: Membership, _out: &mut Out) {}
    /// Called at least at the time it returned last, and maybe earlier.
    fn tick(&mut self, _now: Instant, _out: &mut Out) -> Option<Instant> {
        None
    }
    /// The session of a peer that came has ended. Whoever was in a room is reported as
    /// having left it after this.
    fn gone(&mut self, _now: Instant, _peer: PeerId, _out: &mut Out) {}
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_survive_the_way_through_a_number() {
        for id in [0, 1, u32::MAX] {
            assert_eq!(MemberId::from(id).get(), id);
            assert_eq!(u32::from(MemberId(id)), id);
        }
        assert_eq!(RoomId::from(7u16).get(), 7);
        assert_eq!(u16::from(RoomId(7)), 7);
    }
}
