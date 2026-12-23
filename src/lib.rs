//! Real-time datagrams and control streams over mutually authenticated QUIC.
//!
//! Create one [transport::Client] and [transport::Listener] with separate
//! identities and explicit trust roots. After the handshake, authorize the
//! [transport::peer_leaf] and call [session::split] once on each connection.
//! Use [session::Receiver::recv_checked] with a per-peer [profile::Map].
//!
//! Prepare a replaceable state snapshot with a finite local queue budget.
//!
//! ```
//! use std::time::Instant;
//! use velark::{profile::Profile, queue::{Admission, Queue}};
//!
//! let now = Instant::now();
//! let mut q = Queue::new(8, 4096);
//! let update = Profile::GAME_STATE.packet(1, b"position", now).unwrap();
//! assert_eq!(q.push(update, now), Admission::Queued);
//! assert_eq!(q.pop(now).unwrap().payload(), b"position");
//! ```
//!
//! Use [recovery] to replace lost connections without replaying old input.
//! Use [control] for ordered records, [media] for independently decodable
//! samples and [metrics] to measure delivery. The protocol remains experimental.
#![forbid(unsafe_code)]

/// Tracks the newest update for one sequenced stream.
///
/// Use a fresh tracker when the sender resets its counter. Sequence numbers
/// must be less than half the counter range apart to determine their order.
#[derive(Debug, Default)]
pub struct LatestSequence(Option<u32>);

impl LatestSequence {
    /// Accepts the first update and subsequent newer updates, including wraparound.
    /// Duplicates, older updates, and ambiguous half-range jumps are ignored.
    pub fn accept(&mut self, sequence: u32) -> bool {
        if let Some(last) = self.0 {
            let distance = sequence.wrapping_sub(last);
            if distance == 0 || distance >= 1 << 31 {
                return false;
            }
        }
        self.0 = Some(sequence);
        true
    }
}

#[cfg(test)]
mod tests;
/// Independent sequence trackers for one connection.
pub struct Channels([LatestSequence; 256]);
impl Default for Channels {
    fn default() -> Self {
        Self(std::array::from_fn(|_| LatestSequence::default()))
    }
}
impl Channels {
    pub fn accept(&mut self, channel: u8, sequence: u32) -> bool {
        self.0[channel as usize].accept(sequence)
    }
}
/// Peer clock offset estimation with an explicit error bound.
pub mod clock;
/// Reliable, ordered control records.
pub mod control;
/// Bounded media fragmentation, assembly and sample clocks.
pub mod media;
/// Delivery counters and path measurements.
pub mod metrics;
/// Fixed-cadence audio delivery with bounded reordering.
pub mod playout;
/// Workload presets and per-peer channel policy.
pub mod profile;
/// Bounded queues, scheduling and pacing.
pub mod queue;
/// Target bitrate advice for an encoder, from path measurements.
pub mod rate;
/// Bounded reconnection and application resynchronization.
pub mod recovery;
/// Sending, receiving and policy checks for a single connection.
pub mod session;
/// Delta-compressed state snapshots against acknowledged baselines.
pub mod snapshot;
/// Certificate chains and explicit trust configuration.
pub mod tls;
/// Authenticated QUIC client and listener.
pub mod transport;
/// Versioned datagram framing and channel numbering.
pub mod wire;
