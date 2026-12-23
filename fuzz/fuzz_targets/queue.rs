//! Arbitrary queue operations with the limits checked after each one.
#![no_main]
use libfuzzer_sys::{
    arbitrary::{self, Arbitrary},
    fuzz_target,
};
use std::time::{Duration, Instant};
use velark::{
    queue::{Pacer, Pending, Policy, Priority, Queue},
    wire::Mode,
};

#[derive(Arbitrary, Debug)]
enum Op {
    Push {
        channel: u8,
        latest: bool,
        priority: u8,
        life: i8,
        len: u16,
    },
    Pop,
    Take(bool),
    Wake(bool),
    Expire,
    Cancel(u8),
    Reserve(u8, u16),
    Advance(u8),
}

fn policy(by_deadline: bool) -> Policy {
    if by_deadline {
        Policy::Deadline
    } else {
        Policy::Priority
    }
}

fuzz_target!(|input: (u8, u16, u32, u16, Vec<Op>)| {
    let (slots, budget, rate, burst, ops) = input;
    let (slots, budget) = (usize::from(slots % 32), usize::from(budget % 8192));
    let start = Instant::now();
    let mut now = start;
    let mut q = Queue::new(slots, budget);
    let Some(mut pacer) = Pacer::new(rate.into(), burst.into(), start) else {
        return;
    };
    let mut reserve = (0, 0);
    for op in ops {
        match op {
            Op::Push {
                channel,
                latest,
                priority,
                life,
                len,
            } => {
                let priority = [
                    Priority::Interactive,
                    Priority::Audio,
                    Priority::Video,
                    Priority::Background,
                ][usize::from(priority % 4)];
                let mode = if latest {
                    Mode::Latest
                } else {
                    Mode::Unordered
                };
                let life_ms = Duration::from_millis(life.unsigned_abs().into());
                let deadline = if life < 0 {
                    now.checked_sub(life_ms).unwrap_or(now)
                } else {
                    now + life_ms
                };
                let data = [0; 1101];
                let data = &data[..usize::from(len) % data.len()];
                if let Some(item) = Pending::new(channel % 8, mode, priority, deadline, data) {
                    q.push(item, now);
                }
            }
            Op::Pop => {
                assert!(q.pop(now).is_none_or(|p| p.deadline > now));
            }
            Op::Take(d) => {
                if let Ok(Some(p)) = q.take(now, policy(d), Some(&mut pacer)) {
                    assert!(p.deadline > now);
                }
            }
            Op::Wake(d) => {
                q.wake_after(now, policy(d), &mut pacer);
            }
            Op::Expire => {
                let before = q.depth();
                assert_eq!(q.expire(now), before - q.depth());
            }
            Op::Cancel(channel) => {
                let before = q.depth();
                assert_eq!(q.cancel(channel % 8), before - q.depth());
            }
            Op::Reserve(s, b) => {
                let (s, b) = (usize::from(s), usize::from(b));
                let ok = q.depth() == 0 && s <= slots && b <= budget;
                assert_eq!(q.reserve_interactive(s, b), ok);
                if ok {
                    reserve = (s, b);
                }
            }
            Op::Advance(ms) => now += Duration::from_millis(ms.into()),
        }
        assert!(q.depth() <= slots && q.bytes() <= budget);
    }
    // Every queued deadline is after the start, so this drains everything.
    let (depth, bytes) = (q.depth(), q.bytes());
    let (mut count, mut total, mut others, mut other_bytes) = (0, 0, 0, 0);
    while let Some(p) = q.pop(start) {
        count += 1;
        total += p.payload().len();
        if p.priority != Priority::Interactive {
            others += 1;
            other_bytes += p.payload().len();
        }
    }
    assert_eq!((count, total), (depth, bytes));
    assert_eq!((q.depth(), q.bytes()), (0, 0));
    if reserve != (0, 0) {
        assert!(others <= slots - reserve.0 && other_bytes <= budget - reserve.1);
    }
});
