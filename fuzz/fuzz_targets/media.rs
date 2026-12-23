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
        count: u8,
        len: u16,
    },
    Advance(u8),
    Expire(u8),
    Recreate(u8),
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
        let data;
        let (reader, part) = match &op {
            Op::Raw { reader, bytes } => {
                let part = Chunk::parse(bytes);
                if let Some(part) = part {
                    assert_eq!(part.encode().as_deref(), Some(&bytes[..]));
                }
                (usize::from(*reader) % READERS, part)
            }
            &Op::Part {
                reader,
                frame,
                timestamp,
                index,
                count,
                len,
            } => {
                data = vec![index; usize::from(len) % (BODY + 2)];
                let part = Chunk {
                    frame: first.wrapping_add_signed(frame.into()),
                    timestamp: timestamp.into(),
                    index: index.into(),
                    count: count.into(),
                    data: &data,
                };
                (usize::from(reader) % READERS, Some(part))
            }
            Op::Advance(ms) => {
                now += Duration::from_millis((*ms).into());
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
                readers[usize::from(*reader) % READERS].expire(now);
                continue;
            }
            Op::Recreate(reader) => {
                let reader = usize::from(*reader) % READERS;
                readers[reader] = fresh();
                delivered[reader] = None;
                continue;
            }
        };
        let Some(part) = part else { continue };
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
