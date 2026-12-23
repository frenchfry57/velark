//! Chunk parsing, reassembly under a shared budget and playout.
#![no_main]
use libfuzzer_sys::{
    arbitrary::{self, Arbitrary},
    fuzz_target,
};
use std::time::{Duration, Instant};
use velark::{
    media::{BODY, Chunk, MAX_PARTS, Reassembler, ReassemblyBudget},
    playout::Playout,
};

#[derive(Arbitrary, Debug)]
enum Op {
    /// Bytes as a peer would send them.
    Raw {
        reader: u8,
        bytes: Vec<u8>,
    },
    /// A well formed envelope, so that frames get far enough to complete.
    Part {
        reader: u8,
        frame: i8,
        timestamp: bool,
        index: u8,
        count: u16,
        len: u16,
    },
    Advance(u8),
    Expire(u8),
    Recreate(u8),
}

/// The media envelope in docs/wire.md.
fn specified(v: &[u8]) -> bool {
    let field = |at: usize| u16::from_be_bytes([v[at], v[at + 1]]);
    (13..=12 + 1088).contains(&v.len()) && (1..=256).contains(&field(10)) && field(8) < field(10)
}

const READERS: usize = 3;
const TTL: Duration = Duration::from_millis(40);

fuzz_target!(|input: (u32, u32, Vec<Op>)| {
    let (capacity, first, ops) = input;
    let largest = ReassemblyBudget::cost(MAX_PARTS).unwrap();
    let capacity = capacity as usize % (2 * largest);
    let budget = ReassemblyBudget::new(capacity);
    let fresh = || Reassembler::with_budget(TTL, budget.clone());
    let mut readers: [_; READERS] = std::array::from_fn(|_| fresh());
    let mut delivered = [None::<u32>; READERS];
    let mut now = Instant::now();
    let mut playout = Playout::new(first, now, Duration::from_millis(10), 8).unwrap();
    let mut ticked = None::<u32>;
    for op in ops {
        let (reader, bytes) = match op {
            Op::Raw { reader, bytes } => (reader, bytes),
            Op::Part {
                reader,
                frame,
                timestamp,
                index,
                count,
                len,
            } => {
                let mut bytes = first
                    .wrapping_add_signed(frame.into())
                    .to_be_bytes()
                    .to_vec();
                bytes.extend(u32::from(timestamp).to_be_bytes());
                bytes.extend(u16::from(index).to_be_bytes());
                bytes.extend((count % (MAX_PARTS + 2)).to_be_bytes());
                bytes.resize(12 + usize::from(len) % (BODY + 2), index);
                (reader, bytes)
            }
            Op::Advance(ms) => {
                now += Duration::from_millis(ms.into());
                if let Some(tick) = playout.poll(now) {
                    if let Some(last) = ticked {
                        let step = (tick.skipped as u32).wrapping_add(1);
                        assert_eq!(tick.frame, last.wrapping_add(step));
                    }
                    assert!(tick.sample.is_none_or(|s| s.frame == tick.frame));
                    ticked = Some(tick.frame);
                }
                continue;
            }
            Op::Expire(reader) => {
                readers[usize::from(reader) % READERS].expire(now);
                continue;
            }
            Op::Recreate(reader) => {
                let reader = usize::from(reader) % READERS;
                readers[reader] = fresh();
                delivered[reader] = None;
                continue;
            }
        };
        let part = Chunk::parse(&bytes);
        assert_eq!(part.is_some(), specified(&bytes));
        let Some(part) = part else { continue };
        assert_eq!(part.encode().as_deref(), Some(&bytes[..]));
        let reader = usize::from(reader) % READERS;
        playout.insert(part, now);
        if let Ok(Some(sample)) = readers[reader].try_push(part, now) {
            assert_eq!(
                (sample.frame, sample.timestamp),
                (part.frame, part.timestamp)
            );
            assert!(sample.data.len() <= usize::from(part.count) * BODY);
            // One delivery per frame, and never an older frame afterwards.
            let last = delivered[reader].replace(sample.frame);
            assert!(last.is_none_or(|l| sample.frame.wrapping_sub(l) as i32 > 0));
        }
        assert!(budget.available() <= capacity);
    }
    for reader in &mut readers {
        reader.expire(now + TTL);
    }
    assert_eq!(budget.available(), capacity);
    drop(readers);
    assert_eq!(budget.available(), capacity);
});
