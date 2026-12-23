//! Experimental framework for rooms, shared state, calls and streams.
#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

mod calls;
mod event;
mod hello;
mod hub;
mod node;
mod part;
mod rooms;
mod state;
mod streams;
mod wire;

#[cfg(test)]
mod sim;

pub use event::{Event, Reason};
pub use hello::Limits;
pub use node::{Error, Node};
pub use part::PeerId;
pub use velark_native::{Identity, PublicKey};
