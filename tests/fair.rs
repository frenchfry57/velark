use std::time::{Duration, Instant};
use velark::{queue::*, wire::*};

mod common;

const CLASSES: [Priority; 4] = [
    Priority::Interactive,
    Priority::Audio,
    Priority::Video,
    Priority::Background,
];
const FRAME: u64 = (MAX_PAYLOAD + HEADER) as u64;

// Deterministic xorshift, so a failure replays exactly.
struct Rng(u64);
impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
    fn between(&mut self, low: usize, high: usize) -> usize {
        low + self.below((high - low + 1) as u64) as usize
    }
}

fn packet(channel: u8, priority: Priority, size: usize, deadline: Instant) -> Pending {
    Pending::new(
        channel,
        Mode::Unordered,
        priority,
        deadline,
        &[0; MAX_PAYLOAD][..size],
    )
    .unwrap()
}
// One channel per class, which makes cancel remove exactly that class.
fn class(c: usize, size: usize, deadline: Instant) -> Pending {
    packet(c as u8, CLASSES[c], size, deadline)
}
fn weighted(weights: [u16; 4]) -> Queue {
    let mut q = Queue::new(64, 1 << 20);
    q.set_shares(Shares::new(weights));
    q
}
fn later(now: Instant) -> Instant {
    now + Duration::from_secs(3600)
}
fn pop(q: &mut Queue, now: Instant) -> (usize, u64) {
    let p = q.pop(now).expect("work was queued");
    (p.priority as usize, (p.payload().len() + HEADER) as u64)
}

/// Keeps the listed classes permanently backlogged and returns the bytes each got.
/// Checks the documented pairwise bound over every interval, not only the total.
fn backlogged(
    q: &mut Queue,
    now: Instant,
    weights: [u16; 4],
    burst: u16,
    sizes: [(usize, usize); 4],
    active: &[usize],
    packets: usize,
) -> [u64; 4] {
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    for &c in active {
        q.cancel(c as u8);
        let size = rng.between(sizes[c].0, sizes[c].1);
        assert_eq!(
            q.push(class(c, size, later(now)), now),
            Admission::Queued,
            "setup"
        );
    }
    let w = weights.map(i128::from);
    let largest = sizes.map(|(_, high)| (high + HEADER) as i128);
    let mut served = [0u64; 4];
    // Range of W_i * w_j - W_j * w_i, which is the normalised lag scaled by w_i * w_j.
    let mut range = [[(0i128, 0i128); 4]; 4];
    for _ in 0..packets {
        let (c, bytes) = pop(q, now);
        assert!(active.contains(&c));
        served[c] += bytes;
        let size = rng.between(sizes[c].0, sizes[c].1);
        assert_eq!(q.push(class(c, size, later(now)), now), Admission::Queued);
        for &i in active {
            for &j in active {
                if i >= j {
                    continue;
                }
                let lag = i128::from(served[i]) * w[j] - i128::from(served[j]) * w[i];
                let (low, high) = &mut range[i][j];
                *low = (*low).min(lag);
                *high = (*high).max(lag);
                let ahead = if i == 0 { i128::from(burst) } else { 0 };
                let bound = (largest[i] + ahead) * w[j] + largest[j] * w[i];
                assert!(
                    *high - *low <= bound,
                    "classes {i} and {j} drifted {} past {bound}",
                    *high - *low
                );
            }
        }
    }
    served
}

const MIXED: [(usize, usize); 4] = [(1, 64), (80, 200), (900, 1100), (0, 1100)];

#[test]
fn byte_shares_converge_with_unequal_packet_sizes() {
    let now = Instant::now();
    for weights in [[4, 2, 3, 1], [1, 1, 1, 1], [1, 7, 11, 13]] {
        for burst in [0, FRAME as u16, u16::MAX] {
            let mut q = Queue::new(64, 1 << 20);
            q.set_shares(Shares::new(weights).map(|s| s.interactive_burst(burst)));
            let served = backlogged(&mut q, now, weights, burst, MIXED, &[0, 1, 2, 3], 100_000);
            let total: u64 = served.iter().sum();
            let sum: u64 = weights.iter().map(|&w| u64::from(w)).sum();
            for c in 0..4 {
                let share = served[c] as f64 / total as f64;
                let target = f64::from(weights[c]) / sum as f64;
                assert!(
                    (share - target).abs() < 0.005,
                    "{weights:?} burst {burst} class {c}: {share} vs {target}"
                );
            }
        }
    }
}

#[test]
fn extreme_weights_keep_the_bound_and_starve_nobody() {
    let now = Instant::now();
    let fixed = [(1000, 1000); 4];
    for weights in [
        [u16::MAX; 4],
        [65521, 65519, 65497, 65479],
        [1, u16::MAX, 1, u16::MAX],
        [u16::MAX, 1, 1, 1],
    ] {
        let mut q = weighted(weights);
        let served = backlogged(
            &mut q,
            now,
            weights,
            FRAME as u16,
            fixed,
            &[0, 1, 2, 3],
            200_000,
        );
        assert!(served.iter().all(|&b| b > 0), "{weights:?}: {served:?}");
    }
}

#[test]
fn zero_weights_are_rejected() {
    for c in 0..4 {
        let mut weights = [1; 4];
        weights[c] = 0;
        assert!(Shares::new(weights).is_none());
    }
    assert!(Shares::new([0; 4]).is_none());
    assert!(Shares::new([1; 4]).is_some() && Shares::new([u16::MAX; 4]).is_some());
}

/// Interactive work is replenished before every pop, so it never runs out.
fn overload(q: &mut Queue, now: Instant) -> [u64; 4] {
    for c in 1..4 {
        for _ in 0..8 {
            q.push(class(c, 1000, later(now)), now);
        }
    }
    let mut served = [0; 4];
    for _ in 0..800 {
        for _ in 0..2 {
            q.push(class(0, 200, later(now)), now);
        }
        let (c, bytes) = pop(q, now);
        served[c] += bytes;
        if c > 0 {
            q.push(class(c, 1000, later(now)), now);
        }
    }
    served
}

#[test]
fn interactive_overload_starves_strict_priority_but_not_shares() {
    let now = Instant::now();
    let mut strict = Queue::new(2000, 1 << 20);
    let served = overload(&mut strict, now);
    assert_eq!(&served[1..], [0; 3], "strict priority serves only input");

    let mut fair = Queue::new(2000, 1 << 20);
    fair.set_shares(Shares::new([4, 2, 3, 1]));
    let served = overload(&mut fair, now);
    let total: u64 = served.iter().sum();
    for (c, weight) in [4, 2, 3, 1].into_iter().enumerate() {
        // The queue starts with all four classes backlogged, so each is within a
        // few frames of its exact share.
        let target = total * weight / 10;
        assert!(served[c].abs_diff(target) <= 3 * FRAME, "{served:?}");
    }
}

#[test]
fn idle_shares_go_to_the_busy_classes() {
    let now = Instant::now();
    let weights = [4, 2, 3, 1];
    // A single class takes everything, whatever its weight.
    for c in 0..4 {
        let mut q = weighted(weights);
        let served = backlogged(&mut q, now, weights, FRAME as u16, MIXED, &[c], 500);
        assert!(served[c] > 0);
    }
    // Two busy classes split the link by their own weights.
    let mut q = weighted(weights);
    let served = backlogged(&mut q, now, weights, FRAME as u16, MIXED, &[1, 2], 20_000);
    let audio = served[1] as f64 / (served[1] + served[2]) as f64;
    assert!((audio - 0.4).abs() < 0.005, "{audio}");
}

#[test]
fn a_returning_class_has_no_saved_credit() {
    let now = Instant::now();
    let weights = [4, 2, 3, 1];
    let full = [(1100, 1100); 4];
    for idle in [0usize, 1] {
        let mut q = weighted(weights);
        let busy = [2, 3];
        backlogged(&mut q, now, weights, FRAME as u16, full, &busy, 10_000);
        // Video and background are still queued when the idle class floods back.
        for _ in 0..40 {
            q.push(class(idle, 1100, later(now)), now);
        }
        let mut served = [0u64; 4];
        for _ in 0..30 {
            let (c, bytes) = pop(&mut q, now);
            served[c] += bytes;
            if c != idle {
                q.push(class(c, 1100, later(now)), now);
            }
        }
        // Its share of 30 frames against weights 3 and 1, plus the burst and rounding.
        let fair = 30 * u64::from(weights[idle]) / (u64::from(weights[idle]) + 4);
        assert!(
            served[idle] <= (fair + 3) * FRAME,
            "class {idle}: {served:?}"
        );
        assert!(served[2] > 0 && served[3] > 0, "{served:?}");
    }
}

#[test]
fn a_lone_cursor_passes_a_video_backlog() {
    let now = Instant::now();
    let mut q = weighted([1, 1, 8, 1]);
    for _ in 0..60 {
        q.push(class(2, 1100, later(now)), now);
    }
    for sent in 0..20 {
        for _ in 0..sent % 4 {
            assert_eq!(pop(&mut q, now).0, 2);
            q.push(class(2, 1100, later(now)), now);
        }
        q.push(class(0, 8, later(now)), now);
        assert_eq!(pop(&mut q, now).0, 0);
    }
}

#[test]
fn precedence_covers_what_weight_alone_would_delay() {
    let now = Instant::now();
    for (burst, second) in [(0, 2), (FRAME as u16, 0)] {
        let mut q = Queue::new(8, 8192);
        q.set_shares(Shares::new([1, 1, 8, 1]).map(|s| s.interactive_burst(burst)));
        q.push(class(2, 1100, later(now)), now);
        q.push(class(2, 1100, later(now)), now);
        q.push(class(0, 100, later(now)), now);
        assert_eq!(pop(&mut q, now).0, 0);
        // Interactive is now ahead of its share while video has sent nothing.
        q.push(class(0, 100, later(now)), now);
        assert_eq!(pop(&mut q, now).0, second, "burst {burst}");
    }
}

#[test]
fn cursor_overtakes_a_frame_the_pacer_refused() {
    let now = Instant::now();
    let mut q = weighted([4, 2, 3, 1]);
    let mut pacer = Pacer::for_datagrams(1000, 1200, now).unwrap();
    assert!(pacer.allow(1150, now));
    q.push(class(2, 1100, later(now)), now);
    assert!(q.take(now, Policy::Priority, Some(&mut pacer)).is_err());
    q.push(class(0, 8, later(now)), now);
    let p = q.take(now, Policy::Priority, Some(&mut pacer)).unwrap();
    assert_eq!(p.unwrap().priority, Priority::Interactive);
}

#[test]
fn interactive_delay_is_bounded_after_it_overdraws() {
    let now = Instant::now();
    let mut rng = Rng(7);
    for weights in [[4, 2, 3, 1], [1, 1, 1, 1], [1, 9, 9, 9], [100, 1, 1, 1]] {
        for burst in [0, 300, FRAME as u16] {
            let mut q = Queue::new(64, 1 << 20);
            q.set_shares(Shares::new(weights).map(|s| s.interactive_burst(burst)));
            for c in 1..4 {
                q.push(class(c, 1100, later(now)), now);
            }
            let w = weights.map(u64::from);
            // Documented worst case for the head of the interactive class.
            let bound: u64 = (1..4).map(|c| (w[c] * FRAME).div_ceil(w[0]) + FRAME).sum();
            let mut worst = 0;
            for _ in 0..300 {
                // Let interactive use as much as the scheduler allows, then go quiet.
                q.push(class(0, 1100, later(now)), now);
                for _ in 0..rng.below(12) {
                    let c = pop(&mut q, now).0;
                    let size = if c == 0 { 1100 } else { rng.between(0, 1100) };
                    q.push(class(c, size, later(now)), now);
                }
                q.cancel(0);
                q.push(class(0, 8, later(now)), now);
                let mut ahead = 0;
                loop {
                    let (c, bytes) = pop(&mut q, now);
                    if c == 0 {
                        break;
                    }
                    ahead += bytes;
                    q.push(class(c, rng.between(0, 1100), later(now)), now);
                }
                assert!(
                    ahead <= bound,
                    "{weights:?} burst {burst}: {ahead} > {bound}"
                );
                worst = worst.max(ahead);
            }
            if weights[0] == 1 {
                assert!(worst > 0, "the overdrawn case was never exercised");
            }
        }
    }
}

#[test]
fn earliest_deadline_first_within_a_class() {
    let now = Instant::now();
    let mut q = weighted([4, 2, 3, 1]);
    for (channel, ms) in [(1, 30), (2, 10), (3, 20), (4, 10)] {
        let deadline = now + Duration::from_millis(ms);
        q.push(packet(channel, Priority::Video, 100, deadline), now);
    }
    for channel in [2, 4, 3, 1] {
        assert_eq!(q.pop(now).unwrap().channel, channel);
    }
    assert!(q.pop(now).is_none());
    assert_eq!((q.depth(), q.bytes()), (0, 0));
}

fn same(a: &Pending, b: &Pending) {
    assert_eq!(
        (a.channel, a.priority, a.deadline, a.payload().len()),
        (b.channel, b.priority, b.deadline, b.payload().len())
    );
}
fn random_packet(rng: &mut Rng, now: Instant) -> Pending {
    let priority = CLASSES[rng.below(4) as usize];
    let mode = if rng.below(3) == 0 {
        Mode::Latest
    } else {
        Mode::Unordered
    };
    let size = rng.between(0, 1100);
    let mut p = packet(
        rng.below(12) as u8,
        priority,
        size,
        now + Duration::from_millis(1 + rng.below(900)),
    );
    p.mode = mode;
    p
}

#[test]
fn wake_after_agrees_with_take_in_random_states() {
    let mut rng = Rng(0xfeed_beef);
    let (mut sent, mut waited, mut expired) = (0, 0, 0);
    for round in 0..300 {
        let mut now = Instant::now();
        let weights = [(); 4].map(|_| 1 + rng.below(20) as u16);
        let burst = rng.below(3000) as u16;
        let shares = Shares::new(weights).map(|s| s.interactive_burst(burst));
        // The shadow queue never meets a pacer, so it records the unrefused choice.
        let mut q = Queue::new(12, 8000);
        let mut shadow = Queue::new(12, 8000);
        q.set_shares(shares);
        shadow.set_shares(shares);
        let rate = 200 + rng.below(8_000);
        let capacity = 1200 + rng.below(3000) as u32;
        let mut pacer = Pacer::for_datagrams(rate, capacity, now).unwrap();
        let mut mirror = Pacer::for_datagrams(rate, capacity, now).unwrap();
        for _ in 0..200 {
            now += Duration::from_micros(rng.below(30_000));
            // Arrivals outpace sends, so several classes usually compete.
            for _ in 0..rng.below(4) {
                let p = random_packet(&mut rng, now);
                assert_eq!(q.push(p.clone(), now), shadow.push(p, now));
            }
            if rng.below(10) == 0 {
                let channel = rng.below(12) as u8;
                assert_eq!(q.cancel(channel), shadow.cancel(channel));
            }
            let wait = q.wake_after(now, Policy::Priority, &mut pacer);
            let Some(wait) = wait else {
                assert!(matches!(
                    q.take(now, Policy::Priority, Some(&mut pacer)),
                    Ok(None)
                ));
                continue;
            };
            let mut at = now;
            let taken = match q.take(now, Policy::Priority, Some(&mut pacer)) {
                Ok(p) => {
                    assert_eq!(wait, Duration::ZERO, "round {round}");
                    p
                }
                Err(Paced) => {
                    assert!(wait > Duration::ZERO, "round {round}");
                    for _ in 0..3 {
                        assert!(q.take(now, Policy::Priority, Some(&mut pacer)).is_err());
                    }
                    at = now + wait - Duration::from_nanos(1);
                    assert!(q.take(at, Policy::Priority, Some(&mut pacer)).is_err());
                    at = now + wait;
                    let depth = q.depth();
                    match q.take(at, Policy::Priority, Some(&mut pacer)) {
                        Ok(p) => {
                            // Either the pacer is ready or an expiry ended the sleep.
                            if q.depth() + usize::from(p.is_some()) == depth {
                                waited += 1;
                            } else {
                                expired += 1;
                            }
                            p
                        }
                        Err(Paced) => {
                            assert!(q.depth() < depth, "woke early in round {round}");
                            expired += 1;
                            None
                        }
                    }
                }
            };
            if let Some(p) = taken {
                sent += 1;
                let bytes = (p.payload().len() + HEADER) as u32;
                // Without an expiry, the wait was computed for this very packet.
                if at > now && wait == at - now {
                    let want = mirror.wait_for(bytes, now).unwrap();
                    assert!(want <= wait, "round {round}: {want:?} > {wait:?}");
                }
                assert!(mirror.allow(bytes, at), "round {round}");
                same(&p, &shadow.select(at, Policy::Priority).unwrap());
            }
            now = at;
            shadow.expire(now);
            assert_eq!((q.depth(), q.bytes()), (shadow.depth(), shadow.bytes()));
        }
    }
    assert!(
        sent > 5000 && waited > 1000 && expired > 10,
        "{sent} {waited} {expired}"
    );
}

#[test]
fn refused_sends_charge_nothing() {
    let now = Instant::now();
    let order = |refusals: usize| {
        let mut q = weighted([1, 1, 1, 1]);
        for size in [1000, 900, 800] {
            q.push(class(2, size, later(now)), now);
            q.push(class(3, size - 1, later(now)), now);
        }
        let mut pacer = Pacer::for_datagrams(1, 1106, now).unwrap();
        assert!(pacer.allow(1106, now));
        for _ in 0..refusals {
            assert!(q.take(now, Policy::Priority, Some(&mut pacer)).is_err());
        }
        (0..6)
            .map(|_| pop(&mut q, now))
            .collect::<Vec<(usize, u64)>>()
    };
    for refusals in [1, 2, 7] {
        assert_eq!(order(refusals), order(0), "{refusals} refusals");
    }
}

#[test]
fn wake_after_waits_for_the_packet_take_will_choose() {
    let now = Instant::now();
    let mut q = weighted([1, 1, 1, 1]);
    let mut pacer = Pacer::for_datagrams(1000, 1200, now).unwrap();
    assert!(pacer.allow(1200, now));
    q.push(class(2, 1100, later(now)), now);
    q.push(class(3, 94, later(now)), now);
    // Video ties with background and wins, so the sleep covers its full frame.
    let wait = q.wake_after(now, Policy::Priority, &mut pacer).unwrap();
    assert_eq!(wait, Duration::from_millis(1106));
    let p = q.take(now + wait, Policy::Priority, Some(&mut pacer));
    assert_eq!(p.unwrap().unwrap().priority, Priority::Video);
    // Video has now used its turn, so the next sleep is for the small packet.
    q.push(class(2, 1100, later(now)), now);
    let at = now + wait;
    let next = q.wake_after(at, Policy::Priority, &mut pacer).unwrap();
    assert_eq!(next, Duration::from_millis(100));
}

struct Model {
    channel: u8,
    mode: Mode,
    priority: Priority,
    deadline: Instant,
    bytes: usize,
}

#[test]
fn churn_keeps_state_consistent() {
    let mut now = Instant::now();
    let mut rng = Rng(42);
    let weights = [4, 2, 3, 1];
    let mut q = weighted(weights);
    let mut model: Vec<Model> = Vec::new();
    let mut replaced = 0;
    for _ in 0..50_000 {
        now += Duration::from_micros(rng.below(20_000));
        model.retain(|m| m.deadline > now);
        q.expire(now);
        match rng.below(8) {
            0..=3 => {
                let p = random_packet(&mut rng, now);
                let new = Model {
                    channel: p.channel,
                    mode: p.mode,
                    priority: p.priority,
                    deadline: p.deadline,
                    bytes: p.payload().len(),
                };
                let old = (p.mode == Mode::Latest)
                    .then(|| {
                        model
                            .iter()
                            .position(|m| m.mode == Mode::Latest && m.channel == p.channel)
                    })
                    .flatten();
                match q.push(p, now) {
                    Admission::Queued => model.push(new),
                    Admission::Replaced => {
                        replaced += 1;
                        model[old.unwrap()] = new;
                    }
                    Admission::Full => {}
                    Admission::Expired => panic!("deadline was in the future"),
                }
            }
            4 => {
                let channel = rng.below(12) as u8;
                let before = model.len();
                model.retain(|m| m.channel != channel);
                assert_eq!(q.cancel(channel), before - model.len());
            }
            _ => match q.pop(now) {
                None => assert!(model.is_empty(), "idle with work queued"),
                Some(p) => {
                    let earliest = model
                        .iter()
                        .filter(|m| m.priority == p.priority)
                        .map(|m| m.deadline)
                        .min();
                    assert_eq!(Some(p.deadline), earliest);
                    let i = model
                        .iter()
                        .position(|m| {
                            m.priority == p.priority
                                && m.deadline == p.deadline
                                && m.channel == p.channel
                                && m.bytes == p.payload().len()
                        })
                        .unwrap();
                    model.remove(i);
                }
            },
        }
        q.expire(now);
        assert_eq!(q.depth(), model.len());
        assert_eq!(q.bytes(), model.iter().map(|m| m.bytes).sum::<usize>());
    }
    assert!(replaced > 100, "{replaced}");
    // The history above must not leave any class owed or owing more than the bound.
    q.expire(now + Duration::from_secs(10));
    assert_eq!(q.depth(), 0);
    now += Duration::from_secs(10);
    // The history sent full frames in every class, so the bound uses that size.
    backlogged(
        &mut q,
        now,
        weights,
        FRAME as u16,
        [(0, 1100); 4],
        &[0, 1, 2, 3],
        20_000,
    );
}

#[test]
fn cancel_expiry_and_replacement_neither_grant_nor_charge_credit() {
    let now = Instant::now();
    let soon = now + Duration::from_millis(1);
    let mut q = weighted([1, 1, 1, 1]);
    q.push(class(2, 1100, later(now)), now);
    assert_eq!(pop(&mut q, now).0, 2);
    // Cancelling and queueing again does not clear what video already used.
    q.push(class(2, 1100, later(now)), now);
    q.cancel(2);
    q.push(class(2, 1100, later(now)), now);
    q.push(class(3, 1100, later(now)), now);
    assert_eq!(pop(&mut q, now).0, 3);
    assert_eq!(pop(&mut q, now).0, 2);
    // Work that expires or is cancelled unsent is never charged.
    q.push(class(1, 1100, soon), now);
    q.push(class(3, 1100, later(now)), now);
    q.cancel(3);
    assert_eq!(q.expire(soon), 1);
    q.push(class(1, 8, later(now)), now);
    q.push(class(3, 8, later(now)), now);
    assert_eq!(pop(&mut q, now).0, 1);
    q.cancel(3);
    // A replaced snapshot is charged at the size actually sent.
    let mut q = weighted([1, 1, 1, 1]);
    let mut p = class(2, 1100, later(now));
    p.mode = Mode::Latest;
    q.push(p, now);
    let mut p = class(2, 0, later(now));
    p.mode = Mode::Latest;
    assert_eq!(q.push(p, now), Admission::Replaced);
    assert_eq!(pop(&mut q, now), (2, HEADER as u64));
    q.push(class(3, 100, later(now)), now);
    q.push(class(3, 100, later(now)), now);
    q.push(class(2, 100, later(now)), now);
    let order: Vec<_> = (0..3).map(|_| pop(&mut q, now).0).collect();
    assert_eq!(order, [3, 2, 3]);
}

#[test]
fn strict_and_deadline_orders_are_unchanged() {
    let now = Instant::now();
    let mut rng = Rng(99);
    for _ in 0..200 {
        let mut plain = Queue::new(64, 1 << 20);
        let mut opted_out = weighted([1, 9, 2, 5]);
        opted_out.set_shares(None);
        let mut shared = weighted([1, 9, 2, 5]);
        let mut items = Vec::new();
        for channel in 0..40 {
            let priority = CLASSES[rng.below(4) as usize];
            let deadline = now + Duration::from_millis(1 + rng.below(5));
            let p = packet(channel, priority, rng.between(0, 200), deadline);
            plain.push(p.clone(), now);
            opted_out.push(p.clone(), now);
            shared.push(p.clone(), now);
            items.push(p);
        }
        // Stable sorts keep insertion order on ties, as the queue does.
        let mut strict = items.clone();
        strict.sort_by_key(|p| (p.priority, p.deadline));
        for want in &strict {
            same(want, &plain.pop(now).unwrap());
            same(want, &opted_out.pop(now).unwrap());
        }
        items.sort_by_key(|p| (p.deadline, p.priority));
        for want in &items {
            same(want, &shared.select(now, Policy::Deadline).unwrap());
        }
    }
}

#[test]
fn deadline_sends_are_not_charged() {
    let now = Instant::now();
    let mut q = weighted([1, 1, 1, 1]);
    q.push(class(2, 1100, later(now)), now);
    assert!(q.select(now, Policy::Deadline).is_some());
    q.push(class(3, 1100, later(now)), now);
    q.push(class(2, 1100, later(now)), now);
    assert_eq!(pop(&mut q, now).0, 2);
}

#[test]
fn reconfiguring_restarts_accounting_only_on_change() {
    let now = Instant::now();
    for (next, first) in [([1, 1, 1, 1], 3), ([1, 1, 2, 2], 2)] {
        let mut q = weighted([1, 1, 1, 1]);
        q.push(class(2, 1100, later(now)), now);
        assert_eq!(pop(&mut q, now).0, 2);
        q.push(class(2, 1100, later(now)), now);
        q.push(class(3, 1100, later(now)), now);
        q.set_shares(Shares::new(next));
        assert_eq!(pop(&mut q, now).0, first, "{next:?}");
    }
}

#[test]
fn the_interactive_reserve_still_applies() {
    let now = Instant::now();
    let mut q = Queue::new(4, 40);
    q.set_shares(Shares::new([1, 1, 1, 1]));
    assert!(q.reserve_interactive(1, 8));
    for _ in 0..3 {
        assert_eq!(q.push(class(2, 8, later(now)), now), Admission::Queued);
    }
    assert_eq!(q.push(class(2, 1, later(now)), now), Admission::Full);
    assert_eq!(q.push(class(0, 8, later(now)), now), Admission::Queued);
    assert_eq!(pop(&mut q, now).0, 0);
}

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

#[tokio::test]
async fn flush_follows_shares_and_pacing() {
    use velark::{session::Sender, transport};
    let (c, s) = (common::identity(), common::identity());
    let (client_roots, server_roots) = (c.chain.clone(), s.chain.clone());
    let addr = "127.0.0.1:0".parse().unwrap();
    let client = transport::Client::bind(addr, c, server_roots).unwrap();
    let listener = transport::Listener::bind(addr, s, client_roots).unwrap();
    let (a, b) = tokio::join!(
        client.connect(listener.local_addr().unwrap(), "localhost"),
        tokio::time::timeout(Duration::from_secs(8), listener.accept())
    );
    let (mut tx, _peer) = (Sender::new(a.unwrap()), b.unwrap().unwrap());

    let now = Instant::now();
    let mut q = Queue::new(8, 8192);
    q.set_shares(Shares::new([1, 1, 1, 1]).map(|s| s.interactive_burst(0)));
    for _ in 0..3 {
        q.push(class(0, 500, later(now)), now);
        q.push(class(2, 500, later(now)), now);
    }
    // A very slow refill leaves room for exactly the initial burst of two packets.
    let mut pacer = Pacer::for_datagrams(1, 1106, now).unwrap();
    let tick = tx
        .flush(&mut q, Policy::Priority, &mut pacer, 6)
        .await
        .unwrap();
    assert_eq!((tick.sent, tick.blocked, q.depth()), (2, true, 4));
    // One of each went out. Strict priority would have left video whole.
    let left: Vec<_> = (0..4).map(|_| pop(&mut q, now).0).collect();
    assert_eq!(left.iter().filter(|&&c| c == 0).count(), 2, "{left:?}");
}
