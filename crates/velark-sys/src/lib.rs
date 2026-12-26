//! What Velark asks of the operating system and the standard library does not offer, and the
//! cryptography that several of its crates share.
//!
//! This crate holds the only unsafe code of the workspace, so that the others can forbid
//! it. Everything it exports is safe to call. It declares the few system calls it needs
//! itself and depends on no other crate.
mod aes;
mod erase;
pub mod heap;
mod prefetch;
mod random;
mod sha256;
mod timer;
pub mod udp;

pub use aes::Aes256Gcm;
pub use erase::{Zeroize, Zeroizing};
pub use prefetch::prefetch;
pub use random::random;
pub use sha256::{Hmac, expand};
pub use timer::{FineTimer, wait_readable};
