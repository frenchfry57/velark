#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod mirror;
mod punch;

pub use mirror::Mirror;
pub use punch::{Candidate, DEADLINE, Outcome, Pair, Punch, Side, Transmit};

use std::net::SocketAddr;

/// A fresh secret for one attempt. `None` if the system has no random numbers.
pub fn secret() -> Option<[u8; 32]> {
    let mut secret = [0; 32];
    velark_sys::random(&mut secret).ok()?;
    Some(secret)
}

// A directed broadcast also depends on the sender's routing table.
fn usable(addr: SocketAddr) -> bool {
    if addr.port() == 0 {
        return false;
    }
    match addr {
        SocketAddr::V4(a) => {
            let [first, _, _, last] = a.ip().octets();
            (1..224).contains(&first)
                && !a.ip().is_loopback()
                && !a.ip().is_link_local()
                && last != 255
        }
        SocketAddr::V6(a) => {
            // Global unicast and unique local. No scoped or IPv4-mapped aliases.
            a.scope_id() == 0
                && a.flowinfo() == 0
                && matches!(a.ip().octets()[0], 0x20..=0x3f | 0xfc..=0xfd)
        }
    }
}

#[cfg(test)]
mod sim;
