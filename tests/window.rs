use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};
use velark::{
    media::{BODY, Chunk, MAX_PARTS, Reassembler, ReassemblyBudget, Sample},
    window::{Admission, Event, FrameWindow, MAX_FRAMES, RESYNC_FRAMES, Stats},
};

const TTL: Duration = Duration::from_millis(100);
const HOUR: Duration = Duration::from_secs(3600);

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}
/// Payload byte identifies the frame and part, so assembly order is checked.
fn payload(frame: u32, index: u16) -> [u8; 3] {
    let f = frame.to_le_bytes();
    [f[0], f[1], index as u8]
}
fn whole(frame: u32, count: u16) -> Vec<u8> {
    (0..count).flat_map(|i| payload(frame, i)).collect()
}
fn push(
    w: &mut FrameWindow,
    frame: u32,
    index: u16,
    count: u16,
    now: Instant,
) -> (Admission, Vec<Event>) {
    let data = payload(frame, index);
    let p = w.push(
        Chunk {
            frame,
            timestamp: frame.wrapping_mul(3),
            index,
            count,
            data: &data,
        },
        now,
    );
    (p.admission, p.events)
}
fn sample(frame: u32, count: u16) -> Event {
    Event::Frame(Sample {
        frame,
        timestamp: frame.wrapping_mul(3),
        data: whole(frame, count),
    })
}
fn skipped(first: u32, count: u32) -> Event {
    Event::Skipped { first, count }
}
fn budget() -> ReassemblyBudget {
    ReassemblyBudget::new(MAX_FRAMES * ReassemblyBudget::cost(MAX_PARTS).unwrap())
}
fn window(ttl: Duration, depth: usize) -> FrameWindow {
    FrameWindow::new(ttl, depth, budget()).unwrap()
}
fn delivered(events: &[Event]) -> Vec<u32> {
    events
        .iter()
        .filter_map(|e| match e {
            Event::Frame(s) => Some(s.frame),
            _ => None,
        })
        .collect()
}

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
    fn shuffle<T>(&mut self, v: &mut [T]) {
        for i in (1..v.len()).rev() {
            v.swap(i, self.below(i as u64 + 1) as usize);
        }
    }
}

#[test]
fn configuration() {
    for depth in [0, MAX_FRAMES + 1, usize::MAX] {
        assert!(FrameWindow::new(TTL, depth, budget()).is_none());
    }
    assert!(FrameWindow::new(Duration::ZERO, 1, budget()).is_none());
    assert!(FrameWindow::new(TTL, MAX_FRAMES, budget()).is_some());
    // An unrepresentable deadline admits nothing and does not set the start.
    let mut w = window(Duration::MAX, 2);
    let n = Instant::now();
    assert_eq!(push(&mut w, 7, 0, 1, n), (Admission::Invalid, vec![]));
    assert_eq!(w.next_deadline(), None);
}

/// Each frame's last part arrives after the next frame's first.
#[test]
fn keeps_what_the_single_frame_reassembler_loses() {
    let n = Instant::now();
    let frames = 50u32;
    let mut order = Vec::new();
    for f in 0..frames {
        order.push((f, 0));
        if f > 0 {
            order.push((f - 1, 1));
        }
    }
    order.push((frames - 1, 1));

    let mut single = Reassembler::new(TTL);
    let mut multi = window(TTL, 2);
    let (mut from_single, mut from_multi) = (Vec::new(), Vec::new());
    for (i, &(frame, index)) in order.iter().enumerate() {
        let now = n + ms(i as u64);
        let data = payload(frame, index);
        let chunk = Chunk {
            frame,
            timestamp: frame * 3,
            index,
            count: 2,
            data: &data,
        };
        from_single.extend(single.push(chunk, now).map(|s| s.frame));
        from_multi.extend(multi.push(chunk, now).events);
    }
    assert_eq!(from_single, [frames - 1]);
    let expected: Vec<_> = (0..frames).map(|f| sample(f, 2)).collect();
    assert_eq!(from_multi, expected);
    assert_eq!(multi.stats().completed, u64::from(frames));
    assert_eq!(multi.stats().skipped, 0);
}

#[test]
fn a_later_complete_frame_waits_for_an_earlier_one() {
    let n = Instant::now();
    let mut w = window(TTL, 4);
    assert_eq!(push(&mut w, 10, 0, 2, n).1, []);
    assert_eq!(
        push(&mut w, 11, 0, 1, n + ms(1)),
        (Admission::Buffered, vec![])
    );
    assert_eq!(push(&mut w, 11, 0, 1, n + ms(2)).0, Admission::Duplicate);
    assert_eq!(
        push(&mut w, 10, 1, 2, n + ms(3)).1,
        [sample(10, 2), sample(11, 1)]
    );
    assert_eq!(push(&mut w, 10, 1, 2, n + ms(4)).0, Admission::Late);
    assert_eq!(w.next_deadline(), None);
}

#[test]
fn starting_frame() {
    let n = Instant::now();
    let mut learnt = window(TTL, 4);
    assert_eq!(push(&mut learnt, 1, 0, 1, n).1, [sample(1, 1)]);
    assert_eq!(push(&mut learnt, 0, 0, 1, n).0, Admission::Late);

    // It cannot renumber a window that already started.
    let mut learnt = learnt.starting_at(0);
    assert_eq!(push(&mut learnt, 0, 0, 1, n).0, Admission::Late);

    let mut fixed = window(TTL, 4).starting_at(0);
    assert_eq!(push(&mut fixed, 1, 0, 1, n).1, []);
    assert_eq!(push(&mut fixed, 0, 0, 1, n).1, [sample(0, 1), sample(1, 1)]);
}

#[test]
fn own_deadline() {
    let n = Instant::now();
    let budget = budget();
    let full = budget.available();
    let mut w = FrameWindow::new(TTL, 4, budget.clone()).unwrap();
    push(&mut w, 0, 0, 2, n);
    push(&mut w, 1, 0, 2, n + ms(40));
    assert_eq!(w.next_deadline(), Some(n + TTL));
    assert_eq!(w.poll(n + TTL - ms(1)), []);
    assert_eq!(w.poll(n + TTL), [skipped(0, 1)]);
    assert_eq!(w.next_deadline(), Some(n + ms(40) + TTL));
    // Later parts neither revive the frame nor extend a deadline.
    assert_eq!(push(&mut w, 0, 1, 2, n + TTL).0, Admission::Late);
    assert_eq!(push(&mut w, 1, 1, 2, n + ms(40) + TTL).0, Admission::Late);
    assert_eq!(w.next_deadline(), None);
    assert_eq!(budget.available(), full);
    assert_eq!((w.stats().expired, w.stats().skipped), (2, 2));
}

#[test]
fn a_frame_behind_the_head_expires_and_returns_credit_at_once() {
    let n = Instant::now();
    let budget = budget();
    let full = budget.available();
    let one = ReassemblyBudget::cost(2).unwrap();
    let mut w = FrameWindow::new(TTL, 4, budget.clone())
        .unwrap()
        .starting_at(0);
    push(&mut w, 1, 0, 2, n);
    push(&mut w, 0, 0, 2, n + ms(30));
    assert_eq!(budget.available(), full - 2 * one);
    // Frame 1 expires first, out of order. It is reported after frame 0.
    assert_eq!(w.poll(n + TTL), []);
    assert_eq!(budget.available(), full - one);
    assert_eq!(push(&mut w, 1, 1, 2, n + TTL).0, Admission::Late);
    assert_eq!(w.next_deadline(), Some(n + ms(30) + TTL));
    assert_eq!(
        push(&mut w, 0, 1, 2, n + TTL).1,
        [sample(0, 2), skipped(1, 1)]
    );
    assert_eq!(budget.available(), full);
}

#[test]
fn a_missing_frame_stops_blocking_at_a_later_deadline() {
    let n = Instant::now();
    let mut w = window(TTL, 4).starting_at(0);
    push(&mut w, 2, 0, 1, n);
    assert_eq!(w.next_deadline(), Some(n + TTL));
    assert_eq!(w.poll(n + TTL - ms(1)), []);
    assert_eq!(w.poll(n + TTL), [skipped(0, 2), sample(2, 1)]);
    assert_eq!(w.stats().expired, 0);

    // An incomplete later frame also proves that the gap is overdue.
    let mut w = window(TTL, 4).starting_at(0);
    push(&mut w, 1, 0, 2, n);
    assert_eq!(w.poll(n + TTL), [skipped(0, 2)]);
    assert_eq!(w.stats().expired, 1);
}

/// A head that starts late cannot hold a complete frame past its lifetime.
#[test]
fn no_complete_frame_waits_longer_than_its_lifetime() {
    let n = Instant::now();
    let mut w = window(TTL, 4).starting_at(0);
    push(&mut w, 2, 0, 1, n);
    push(&mut w, 1, 0, 2, n + ms(60));
    push(&mut w, 0, 0, 2, n + ms(90));
    assert_eq!(w.next_deadline(), Some(n + TTL));
    assert_eq!(w.poll(n + TTL), [skipped(0, 2), sample(2, 1)]);
    assert_eq!(w.stats().expired, 2);
}

#[test]
fn eviction_releases_complete_frames_in_order() {
    let n = Instant::now();
    let budget = budget();
    let full = budget.available();
    let mut w = FrameWindow::new(TTL, 4, budget.clone()).unwrap();
    push(&mut w, 0, 0, 2, n);
    push(&mut w, 1, 0, 1, n);
    push(&mut w, 2, 0, 2, n);
    push(&mut w, 3, 0, 1, n);
    assert_eq!(push(&mut w, 4, 0, 2, n).1, [skipped(0, 1), sample(1, 1)]);
    assert_eq!(push(&mut w, 6, 0, 2, n).1, [skipped(2, 1), sample(3, 1)]);
    assert_eq!(
        w.stats(),
        Stats {
            completed: 2,
            evicted: 2,
            skipped: 2,
            ..Stats::default()
        }
    );
    drop(w);
    assert_eq!(budget.available(), full);
}

#[test]
fn depth_one_supersedes_like_the_single_frame_reassembler() {
    let n = Instant::now();
    let mut w = window(TTL, 1);
    push(&mut w, 0, 0, 2, n);
    assert_eq!(push(&mut w, 1, 0, 2, n).1, [skipped(0, 1)]);
    assert_eq!(push(&mut w, 0, 1, 2, n).0, Admission::Late);
    assert_eq!(push(&mut w, 1, 1, 2, n).1, [sample(1, 2)]);
}

#[test]
fn wraparound() {
    let n = Instant::now();
    let first = u32::MAX - 1;
    let mut w = window(TTL, 4).starting_at(first);
    for f in [0, u32::MAX, 1] {
        assert_eq!(push(&mut w, f, 0, 1, n).1, []);
    }
    assert_eq!(
        push(&mut w, first, 0, 1, n).1,
        [first, u32::MAX, 0, 1].map(|f| sample(f, 1))
    );

    // Skip ranges and eviction cross the boundary too.
    let mut w = window(TTL, 2).starting_at(first);
    push(&mut w, u32::MAX, 0, 1, n);
    assert_eq!(
        push(&mut w, 3, 0, 1, n).1,
        [skipped(first, 1), sample(u32::MAX, 1), skipped(0, 2)]
    );
    assert_eq!(w.poll(n + TTL), [skipped(2, 1), sample(3, 1)]);
}

#[test]
fn huge_jumps_are_one_bounded_report() {
    let n = Instant::now();
    let mut w = window(TTL, 4);
    push(&mut w, 0, 0, 2, n);
    let far = (1 << 31) - 1;
    let (admission, events) = push(&mut w, far, 0, 1, n);
    assert_eq!(admission, Admission::Buffered);
    assert_eq!(events, [skipped(0, far - 3)]);
    assert_eq!(w.stats().skipped, u64::from(far - 3));
    assert_eq!(w.stats().evicted, 1);
    assert_eq!(w.poll(n + TTL), [skipped(far - 3, 3), sample(far, 1)]);

    // Half the number space is ambiguous and counts as behind.
    let mut w = window(TTL, 4).starting_at(5);
    assert_eq!(
        push(&mut w, 5 + (1 << 31), 0, 1, n),
        (Admission::Late, vec![])
    );
    assert_eq!(push(&mut w, 5, 0, 1, n).1, [sample(5, 1)]);
}

#[test]
fn hostile_metadata_is_ignored() {
    let n = Instant::now();
    let budget = budget();
    let full = budget.available();
    let mut w = FrameWindow::new(TTL, 4, budget.clone()).unwrap();
    let big = [0; BODY + 1];
    for (index, count, data) in [
        (0, 0, &big[..1]),
        (2, 2, &big[..1]),
        (0, MAX_PARTS + 1, &big[..1]),
        (0, u16::MAX, &big[..1]),
        (0, 1, &big[..]),
        (0, 1, &big[..0]),
    ] {
        let p = w.push(
            Chunk {
                frame: 1 << 30,
                timestamp: 0,
                index,
                count,
                data,
            },
            n,
        );
        assert_eq!((p.admission, p.events), (Admission::Invalid, vec![]));
    }
    assert_eq!(budget.available(), full);

    // None of those fixed the starting frame. The first fragment's metadata wins.
    push(&mut w, 9, 0, 2, n);
    assert_eq!(push(&mut w, 9, 1, 3, n).0, Admission::Invalid);
    let data = payload(9, 1);
    let skewed = Chunk {
        frame: 9,
        timestamp: 1,
        index: 1,
        count: 2,
        data: &data,
    };
    assert_eq!(w.push(skewed, n).admission, Admission::Invalid);
    assert_eq!(push(&mut w, 9, 1, 2, n).1, [sample(9, 2)]);
    assert_eq!(budget.available(), full);
}

#[test]
fn flood_of_new_frames_stays_within_the_window() {
    let n = Instant::now();
    let one = ReassemblyBudget::cost(MAX_PARTS).unwrap();
    let budget = ReassemblyBudget::new(one * MAX_FRAMES);
    let mut w = FrameWindow::new(TTL, 8, budget.clone()).unwrap();
    let mut jump = 0u32;
    for i in 0..10_000u32 {
        jump = jump.wrapping_add(if i % 7 == 0 { 100_000 } else { 1 });
        let events = push(&mut w, jump, 0, MAX_PARTS, n).1;
        assert!(events.len() <= 2);
        assert!(budget.available() >= one * (MAX_FRAMES - 8));
    }
    // Only the frames since the last jump remain.
    assert_eq!(budget.available(), one * (MAX_FRAMES - 4));
    assert_eq!(w.stats().over_budget, 0);
    drop(w);
    assert_eq!(budget.available(), one * MAX_FRAMES);
}

#[test]
fn over_budget_frames_are_refused_once_and_skipped() {
    let n = Instant::now();
    let one = ReassemblyBudget::cost(2).unwrap();
    let budget = ReassemblyBudget::new(one);
    let mut w = FrameWindow::new(TTL, 4, budget.clone())
        .unwrap()
        .starting_at(0);
    push(&mut w, 0, 0, 2, n);
    assert_eq!(
        push(&mut w, 1, 0, 2, n + ms(1)),
        (Admission::OverBudget, vec![])
    );
    assert_eq!(push(&mut w, 1, 1, 2, n + ms(2)).0, Admission::OverBudget);
    assert_eq!(
        push(&mut w, 0, 1, 2, n + ms(3)).1,
        [sample(0, 2), skipped(1, 1)]
    );
    // Credit is back, but the refused frame is gone.
    assert_eq!(push(&mut w, 1, 0, 2, n + ms(4)).0, Admission::Late);
    assert_eq!(budget.available(), one);
    assert_eq!(w.stats().over_budget, 1);

    // A refused head is skipped at once rather than waited for.
    let (admission, events) = push(&mut w, 2, 0, 3, n);
    assert_eq!(admission, Admission::OverBudget);
    assert_eq!(events, [skipped(2, 1)]);
    assert_eq!(budget.available(), one);
}

#[test]
fn a_refused_frame_still_bounds_the_gap_before_it() {
    let n = Instant::now();
    let budget = ReassemblyBudget::new(0);
    let mut w = FrameWindow::new(TTL, 4, budget).unwrap().starting_at(0);
    assert_eq!(push(&mut w, 2, 0, 1, n), (Admission::OverBudget, vec![]));
    assert_eq!(w.next_deadline(), Some(n + TTL));
    assert_eq!(w.poll(n + TTL), [skipped(0, 3)]);
    assert_eq!(w.next_deadline(), None);
}

#[test]
fn eviction_frees_credit_for_the_frame_that_caused_it() {
    let n = Instant::now();
    let budget = ReassemblyBudget::new(ReassemblyBudget::cost(2).unwrap());
    let mut w = FrameWindow::new(TTL, 1, budget).unwrap();
    push(&mut w, 0, 0, 2, n);
    assert_eq!(push(&mut w, 1, 0, 2, n).0, Admission::Buffered);
}

/// One wrong number moves the window. Advancing traffic brings it back.
#[test]
fn recovers_from_a_hostile_frame_number() {
    let n = Instant::now();
    let budget = budget();
    let full = budget.available();
    let mut w = FrameWindow::new(TTL, 4, budget.clone()).unwrap();
    push(&mut w, 100, 0, 1, n);
    push(&mut w, 100 + (1 << 30), 0, 2, n);
    let mut out = Vec::new();
    for i in 0..20 {
        let (admission, events) = push(&mut w, 101 + i, 0, 1, n + ms(10 + 20 * u64::from(i)));
        if i < 5 {
            assert_eq!(admission, Admission::Late, "frame {i}");
        }
        out.extend(events);
    }
    // The run starts at 10 ms, so 110 ms is the first arrival a lifetime later.
    let resync = out
        .iter()
        .position(|e| *e == Event::Resync { first: 106 })
        .unwrap();
    assert_eq!(delivered(&out[resync..]), (106..121).collect::<Vec<_>>());
    assert_eq!(w.stats().resyncs, 1);
    assert_eq!(budget.available(), full);
}

#[test]
fn follows_a_counter_reset() {
    let n = Instant::now();
    let mut w = window(TTL, 4);
    push(&mut w, 5000, 0, 1, n);
    let mut out = Vec::new();
    for i in 0..10 {
        out.extend(push(&mut w, i, 0, 1, n + TTL * (i + 1)).1);
    }
    let last = u32::from(RESYNC_FRAMES) - 1;
    assert_eq!(out[0], Event::Resync { first: last });
    assert_eq!(delivered(&out), (last..10).collect::<Vec<_>>());
}

#[test]
fn stragglers_do_not_move_the_window_back() {
    let n = Instant::now();
    let run = u32::from(RESYNC_FRAMES);
    // Too few frames, however long they take.
    let mut w = window(TTL, 4).starting_at(1000);
    for i in 1..run {
        assert_eq!(push(&mut w, i, 0, 1, n + HOUR * i).0, Admission::Late);
    }
    // Repeating or reordering old numbers does not count as advancing.
    for i in [1, 2, 1, 2, 3, 2, 1, 3] {
        assert_eq!(push(&mut w, i, 0, 1, n + HOUR * 10).0, Admission::Late);
    }
    // Enough frames, but within one lifetime.
    let mut w = window(TTL, 4).starting_at(1000);
    for i in 0..3 * run {
        assert_eq!(push(&mut w, i, 0, 1, n + ms(1)).0, Admission::Late);
    }
    // Numbers within reach of the window never count, however many there are.
    let near = 1000 - MAX_FRAMES as u32;
    let mut w = window(TTL, 4).starting_at(1000);
    for f in near..1000 {
        assert_eq!(push(&mut w, f, 0, 1, n + TTL * f).0, Admission::Late);
    }
    assert_eq!(w.stats().resyncs, 0);
    // One further out does.
    let mut w = window(TTL, 4).starting_at(1000);
    let far = 1000 - MAX_FRAMES as u32 - run;
    for i in 0..run {
        push(&mut w, far + i, 0, 1, n + TTL * i);
    }
    assert_eq!(w.stats().resyncs, 1);
    // Any admitted fragment restarts the evidence.
    let mut w = window(TTL, 4).starting_at(1000);
    for i in 0..20 {
        let now = n + TTL * i;
        assert_eq!(push(&mut w, i, 0, 1, now).0, Admission::Late);
        if i % (run - 1) == 0 {
            assert_eq!(
                push(&mut w, 1000 + i / (run - 1), 0, 1, now).0,
                Admission::Buffered
            );
        }
    }
    assert_eq!(w.stats().resyncs, 0);
}

/// Any arrival order yields each number at most once, ascending, with no holes
/// in the account of what happened.
#[test]
fn any_permutation_stays_in_order() {
    let n = Instant::now();
    let first = u32::MAX - 100;
    for seed in 1..200 {
        let mut rng = Rng(seed);
        let depth = 1 + rng.below(9) as usize;
        let mut chunks = Vec::new();
        for f in 0..200u32 {
            let count = 1 + rng.below(4) as u16;
            chunks.extend((0..count).map(|i| (first.wrapping_add(f), i, count)));
        }
        rng.shuffle(&mut chunks);
        let mut w = window(HOUR, depth).starting_at(first);
        let mut events = Vec::new();
        for (f, i, count) in chunks {
            events.extend(push(&mut w, f, i, count, n).1);
        }
        events.extend(w.poll(n + HOUR));
        let mut next = first;
        for event in &events {
            match event {
                Event::Frame(s) => {
                    assert_eq!(s.frame, next, "seed {seed}");
                    assert_eq!(s.data, whole(next, s.data.len() as u16 / 3));
                    next = next.wrapping_add(1);
                }
                Event::Skipped { first, count } => {
                    assert_eq!(*first, next, "seed {seed}");
                    next = next.wrapping_add(*count);
                }
                Event::Resync { .. } => panic!("seed {seed}"),
            }
        }
        assert_eq!(next, first.wrapping_add(200), "seed {seed}");
        let stats = w.stats();
        assert_eq!(delivered(&events).len() as u64, stats.completed);
    }
}

/// With room for every frame, exactly the frames whose parts all survive are
/// delivered, whatever the order and duplication.
#[test]
fn loss_and_duplication_deliver_exactly_the_whole_frames() {
    let n = Instant::now();
    for seed in 1..200 {
        let mut rng = Rng(seed);
        let budget = budget();
        let full = budget.available();
        let mut w = FrameWindow::new(HOUR, MAX_FRAMES, budget.clone())
            .unwrap()
            .starting_at(0);
        let mut chunks = Vec::new();
        let mut whole_frames = BTreeSet::new();
        for f in 0..MAX_FRAMES as u32 {
            let count = 1 + rng.below(4) as u16;
            let mut lost = false;
            for i in 0..count {
                if rng.below(8) == 0 {
                    lost = true;
                    continue;
                }
                for _ in 0..1 + rng.below(3) {
                    chunks.push((f, i, count));
                }
            }
            if !lost {
                whole_frames.insert(f);
            }
        }
        rng.shuffle(&mut chunks);
        let mut events = Vec::new();
        for (f, i, count) in chunks {
            events.extend(push(&mut w, f, i, count, n).1);
        }
        events.extend(w.poll(n + HOUR));
        let got: BTreeSet<_> = delivered(&events).into_iter().collect();
        assert_eq!(got, whole_frames, "seed {seed}");
        assert_eq!(budget.available(), full, "seed {seed}");
    }
}

/// A second, naive statement of the release rules.
#[derive(Default)]
struct Model {
    next: u64,
    frames: BTreeMap<u64, ModelFrame>,
    out: Vec<(u64, bool)>,
}
struct ModelFrame {
    count: u16,
    parts: BTreeSet<u16>,
    deadline: u64,
}
impl ModelFrame {
    fn complete(&self) -> bool {
        self.parts.len() == usize::from(self.count)
    }
}
impl Model {
    fn take_head(&mut self) {
        let done = self.frames.remove(&self.next).is_some_and(|f| f.complete());
        self.out.push((self.next, done));
        self.next += 1;
    }
    fn drain(&mut self, now: u64) {
        loop {
            let overdue = |f: &ModelFrame| now >= f.deadline;
            let ready = match self.frames.get(&self.next) {
                Some(f) => {
                    f.complete()
                        || overdue(f)
                        || self.frames.values().any(|f| f.complete() && overdue(f))
                }
                None => self.frames.values().any(overdue),
            };
            if !ready {
                return;
            }
            self.take_head();
        }
    }
    fn push(&mut self, frame: u64, index: u16, count: u16, now: u64, depth: u64, ttl: u64) {
        self.drain(now);
        if frame < self.next {
            return;
        }
        while frame >= self.next + depth {
            self.take_head();
        }
        let entry = self.frames.entry(frame).or_insert(ModelFrame {
            count,
            parts: BTreeSet::new(),
            deadline: now + ttl,
        });
        if now < entry.deadline || entry.complete() {
            entry.parts.insert(index);
        }
        self.drain(now);
    }
}

#[test]
fn matches_a_simple_model_under_reordering_loss_and_time() {
    let start = Instant::now();
    let first = u32::MAX - 150;
    let mut totals = Stats::default();
    for seed in 1..300 {
        let mut rng = Rng(seed);
        let depth = 1 + rng.below(8) as usize;
        let ttl = 5 + rng.below(60);
        let spread = 1 + rng.below(40);
        let mut chunks = Vec::new();
        for f in 0..300u64 {
            let count = 1 + rng.below(4) as u16;
            for i in 0..count {
                if rng.below(20) != 0 {
                    for _ in 0..1 + u64::from(rng.below(20) == 0) {
                        chunks.push((f * 4 + rng.below(spread), f, i, count));
                    }
                }
            }
        }
        chunks.sort_unstable();
        let budget = budget();
        let full = budget.available();
        let mut w = FrameWindow::new(ms(ttl), depth, budget.clone())
            .unwrap()
            .starting_at(first);
        let mut model = Model::default();
        let mut out = Vec::new();
        let mut base = first;
        let mut record = |events: Vec<Event>, out: &mut Vec<(u64, bool)>| {
            for event in events {
                let (from, count, done) = match event {
                    Event::Frame(s) => (s.frame, 1, true),
                    Event::Skipped { first, count } => (first, count, false),
                    Event::Resync { .. } => panic!("seed {seed}"),
                };
                assert_eq!(from, base);
                for _ in 0..count {
                    out.push((u64::from(base.wrapping_sub(first)), done));
                    base = base.wrapping_add(1);
                }
            }
        };
        let mut now = 0;
        for (_, f, i, count) in chunks {
            now += rng.below(3) / 2 + u64::from(rng.below(100) == 0) * rng.below(ttl);
            let wire = first.wrapping_add(f as u32);
            record(push(&mut w, wire, i, count, start + ms(now)).1, &mut out);
            model.push(f, i, count, now, depth as u64, ttl);
            assert_eq!(out, model.out, "seed {seed}");
            if let Some(deadline) = w.next_deadline() {
                assert!(deadline > start + ms(now), "seed {seed}");
            }
        }
        // Following the advertised deadlines alone empties the window.
        while let Some(deadline) = w.next_deadline() {
            let ms_now = deadline.duration_since(start).as_millis() as u64;
            record(w.poll(deadline), &mut out);
            model.drain(ms_now);
            assert_eq!(out, model.out, "seed {seed}");
        }
        assert!(model.frames.is_empty(), "seed {seed}");
        assert_eq!(budget.available(), full, "seed {seed}");
        let s = w.stats();
        totals.completed += s.completed;
        totals.expired += s.expired;
        totals.evicted += s.evicted;
        totals.skipped += s.skipped;
    }
    // The traffic reaches every path the model is meant to check.
    assert!(totals.completed > 1000);
    assert!(totals.expired > 1000);
    assert!(totals.evicted > 1000);
    assert!(totals.skipped > totals.expired + totals.evicted);
}

#[test]
fn shared_budget_returns_in_full_under_hostile_traffic() {
    let n = Instant::now();
    let budget = ReassemblyBudget::new(5 * ReassemblyBudget::cost(3).unwrap());
    let full = budget.available();
    let mut rng = Rng(1);
    let mut windows = [
        FrameWindow::new(TTL, 4, budget.clone()).unwrap(),
        FrameWindow::new(TTL, MAX_FRAMES, budget.clone()).unwrap(),
    ];
    let mut now = n;
    let mut base = 0u32;
    for _ in 0..50_000 {
        base = match rng.below(1000) {
            0 => rng.below(u64::from(u32::MAX)) as u32,
            1..300 => base.wrapping_add(1),
            _ => base,
        };
        now += ms(rng.below(3));
        let frame = base.wrapping_add(rng.below(12) as u32).wrapping_sub(6);
        let count = 1 + rng.below(5) as u16;
        let w = &mut windows[rng.below(2) as usize];
        let events = push(w, frame, rng.below(5) as u16, count, now).1;
        assert!(events.len() <= 2 * MAX_FRAMES + 3);
        assert!(delivered(&events).len() <= MAX_FRAMES);
        if let Some(deadline) = w.next_deadline() {
            assert!(deadline > now && deadline <= now + TTL);
        }
        assert!(budget.available() <= full);
    }
    for w in &mut windows {
        let s = w.stats();
        assert!(
            s.completed > 0 && s.over_budget > 0 && s.resyncs > 0,
            "{s:?}"
        );
        w.poll(now + TTL);
        assert_eq!(w.next_deadline(), None);
    }
    assert_eq!(budget.available(), full);
}

#[test]
fn documented_memory_bound() {
    let slot = std::mem::size_of::<Option<Box<[u8]>>>();
    let largest = ReassemblyBudget::cost(MAX_PARTS).unwrap();
    assert_eq!(largest, 256 * (2 * 1088 + slot));
    if cfg!(target_pointer_width = "64") {
        assert_eq!(
            (largest, 8 * largest, MAX_FRAMES * largest),
            (561_152, 4_489_216, 35_913_728)
        );
    }
    // A window never reserves more than its depth of largest frames.
    let budget = budget();
    let full = budget.available();
    let mut w = FrameWindow::new(TTL, 8, budget.clone()).unwrap();
    for f in 0..100 {
        push(&mut w, f, 0, MAX_PARTS, Instant::now());
    }
    assert_eq!(full - budget.available(), 8 * largest);
}

#[test]
fn debug_hides_payload() {
    let n = Instant::now();
    let mut w = window(TTL, 2).starting_at(0);
    let secret = Chunk {
        frame: 1,
        timestamp: 0,
        index: 0,
        count: 1,
        data: b"secret",
    };
    let held = w.push(secret, n);
    let out = w.poll(n + TTL);
    let text = format!("{w:?} {held:?} {out:?}");
    assert!(
        !text.contains("secret") && !text.contains("115, 101"),
        "{text}"
    );
}
