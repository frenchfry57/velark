//! Experimental, **unaudited** encrypted UDP transport for interactive traffic.
//!
//! The protocol core performs no I/O and never reads a clock: feed [`Endpoint`]
//! received datagrams plus the current time, and it returns datagrams to send.
//! [`net::Socket`] (std) and [`net::AsyncSocket`] (Tokio) drive it over UDP
//! without background tasks.
//!
//! * Handshake: `Noise_IK_25519_ChaChaPoly_BLAKE2s`, with pinned
//!   X25519 peer keys on both sides and a stateless cookie round trip when many
//!   clients arrive.
//! * Transport: AES-256-GCM and HKDF-SHA256 epoch keys, written here.
//! * Delivery: unordered, latest-wins and reliable-ordered channels sharing one
//!   congestion controller, none of which blocks another.
//!
//! See `docs/protocol.md` in this crate for the wire format and threat model.
//!
//! # Usage
#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]
#![warn(missing_docs)]

#[cfg(feature = "tokio")]
mod batch;
mod channel;
mod connection;
mod crypto;
mod endpoint;
mod fec;
mod goodbye;
mod handshake;
mod mtu;
pub mod net;
mod noise;
mod recovery;
mod repair;
mod replay;
mod shield;
mod time;
mod unreliable;
mod wire;

pub use channel::{ChannelConfig, Mode};
pub use connection::{CloseReason, SendError, Sent, Stats};
pub use endpoint::{Config, ConfigError, ConnId, Endpoint, Event};
pub use handshake::{Identity, MAX_EARLY, PublicKey, ResumeToken};
pub use wire::{MAX_DATAGRAM, MAX_FRAGMENT};

#[cfg(test)]
mod sim;
