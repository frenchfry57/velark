use std::time::{Duration, Instant};
use velark::queue::Pacer;

#[test]
fn rate_change_settles_old_credit_first() {
    let n = Instant::now();
    let second = Duration::from_secs(1);
    let mut p = Pacer::new(100, 1000, n).unwrap();
    assert!(p.allow(1000, n));
    // One second at the old rate is worth 100 bytes, not 10000.
    assert!(p.set_rate(10_000, n + second));
    assert!(!p.allow(101, n + second));
    assert!(p.allow(100, n + second));
    assert_eq!(p.wait_for(100, n + second), Some(Duration::from_millis(10)));
    // Slowing down keeps credit already earned and refills at the new rate.
    assert!(p.set_rate(1, n + second * 2));
    assert!(p.allow(1000, n + second * 2));
    assert_eq!(p.wait_for(5, n + second * 2), Some(second * 5));
}

#[test]
fn rate_change_grants_no_burst() {
    let n = Instant::now();
    let mut p = Pacer::new(100, 50, n).unwrap();
    assert!(p.allow(50, n));
    assert!(p.set_rate(u64::MAX, n));
    assert!(!p.allow(1, n), "no time has passed");
    assert!(p.set_rate(1, n));
    assert!(p.set_rate(u64::MAX, n));
    assert!(!p.allow(1, n));
    let t = n + Duration::from_secs(3600);
    assert!(!p.allow(51, t), "credit stays capped at the burst");
    assert!(p.allow(50, t) && !p.allow(1, t));
}

#[test]
fn rate_change_rejects_zero_and_ignores_old_timestamps() {
    let n = Instant::now();
    let t = n + Duration::from_secs(1);
    let mut p = Pacer::new(10, 100, n).unwrap();
    assert!(p.allow(100, t));
    assert!(!p.set_rate(0, t + Duration::from_secs(1)));
    assert_eq!(p.wait_for(10, t), Some(Duration::from_secs(1)));
    // A stale `now` neither refills nor rewinds the clock.
    assert!(p.set_rate(20, n));
    assert!(!p.allow(1, t));
    assert_eq!(p.wait_for(10, t), Some(Duration::from_millis(500)));
}
