//! Experimental framework for rooms, shared state, calls and streams.
#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod bitrate;
mod calls;
mod direct;
mod event;
mod handle;
mod hello;
mod hub;
mod jitter;
mod keys;
mod node;
mod part;
mod pipes;
mod polled;
mod quality;
mod reconnect;
mod rooms;
mod state;
mod streams;
mod video;
mod wire;

#[cfg(test)]
mod sim;
/// So that tests can tell what a server holds. It counts each thread by itself.
#[cfg(test)]
#[global_allocator]
static HEAP: velark_sys::heap::Counting = velark_sys::heap::Counting;

pub use calls::{AnswerError, Call, CallError, MAX_CALL_BODY};
pub use direct::{IntroduceError, Introduction, MeetError};
pub use event::{Event, Reason};
pub use handle::Room;
pub use hello::Limits;
pub use jitter::Frame;
pub use keys::{key_from_text, key_to_text, stored_identity};
pub use node::{Error, Node};
pub use part::{MemberId, PeerId, RoomId};
pub use pipes::{MAX_PIPE_LABEL, PipeError, PipeOffer, PipeReader, PipeWriter};
pub use polled::Polled;
pub use quality::{Grade, Quality};
pub use rooms::{JoinError, JoinRequest, RoomError};
pub use state::StateError;
pub use streams::{Hear, Route, Stream, StreamError, StreamId, StreamKind, StreamStats};
pub use velark_native::{Identity, PublicKey, Stats};
pub use video::FrameKind;

#[cfg(test)]
mod attack;

/// Runs the first program in the README of the repository, which is not part of the package.
#[cfg(doctest)]
#[doc = include_str!("../../../README.md")]
struct FirstProgram;
