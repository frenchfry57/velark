//! Counters for one measurement, never to be merged.
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
pub const NAMES: [&str; 14] = [
    "reads", "skbs", "datagrams", "sent", "expired", "lost", "tracked", "window", "blocked",
    "relayed", "age_us", "copies", "gather_us", "flush_us",
];
pub static COUNTS: [AtomicU64; 14] = [const { AtomicU64::new(0) }; 14];
pub fn add(what: usize, n: u64) {
    COUNTS[what].fetch_add(n, Relaxed);
}
/// What was added since the last call.
pub fn take() -> Vec<u64> {
    COUNTS.iter().map(|c| c.swap(0, Relaxed)).collect()
}
pub fn buffer() -> usize {
    let asked = std::env::var("BENCH_BUFFER").ok();
    asked.and_then(|b| b.parse().ok()).unwrap_or(212_992)
}
