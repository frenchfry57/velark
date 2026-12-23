//! What rooms, state, calls and streams have in common.
use crate::{event::Event, hello::Agreed, wire::Channel};
use std::time::Instant;

/// Names one session with a peer. It is never used again, not even for the same peer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PeerId(pub(crate) u64);

/// The peer did what a correct peer cannot do. Its session ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Violation;

/// Collects what a part wants to happen.
#[derive(Default)]
pub(crate) struct Out {
    pub sends: Vec<(PeerId, Channel, Vec<u8>)>,
    pub events: Vec<Event>,
}
#[allow(dead_code)] // The parts will use it.
impl Out {
    /// Send a message that begins with its kind. If a reliable one finds the queue of the
    /// peer full, the session ends with `Reason::Slow`.
    pub fn send(&mut self, to: PeerId, channel: Channel, message: Vec<u8>) {
        self.sends.push((to, channel, message));
    }
    pub fn event(&mut self, event: Event) {
        self.events.push(event);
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
    /// Called at least at the time it returned last, and maybe earlier.
    fn tick(&mut self, _now: Instant, _out: &mut Out) -> Option<Instant> {
        None
    }
    /// The session of a peer that came has ended.
    fn gone(&mut self, _now: Instant, _peer: PeerId, _out: &mut Out) {}
}
