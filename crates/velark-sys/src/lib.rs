//! What Velark asks of the operating system and the standard library does not offer, and the
//! cryptography that several of its crates share.
//!
//! This crate holds the only unsafe code of the workspace, so that the others can forbid
//! it. The one exception is `velark-c`, which takes pointers from other languages.
//! Everything exported here is safe to call. It declares the few system calls it needs
//! itself and depends on no other crate.
//!
//! It is a part of Velark and not a library of its own: what it exports can change with any
//! version.
mod aes;
mod erase;
pub mod heap;
mod random;
mod sha256;
pub mod terminal;
mod timer;
pub mod udp;

pub use aes::Aes256Gcm;
pub use erase::{Zeroize, Zeroizing};
pub use random::random;
pub use sha256::{Hmac, expand};
pub use timer::{FineTimer, wait_readable};
