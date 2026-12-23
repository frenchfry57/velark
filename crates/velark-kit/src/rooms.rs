//! Joining, leaving and messages to everyone in a room. Not built yet, see `docs/framework.md`.
use crate::part::{Out, Part, PeerId, Violation};
use std::time::Instant;

#[derive(Default)]
pub(crate) struct Rooms;
impl Part for Rooms {
    fn receive(
        &mut self,
        _now: Instant,
        _from: PeerId,
        _kind: u8,
        _body: &[u8],
        _out: &mut Out,
    ) -> Result<(), Violation> {
        Err(Violation)
    }
}
