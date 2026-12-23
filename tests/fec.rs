use std::time::{Duration, Instant};
use velark::fec::*;
use velark::media::{self, BudgetExhausted, MAX_PARTS, ReassemblyBudget, Sample};
use velark::wire::{self, MAX_PAYLOAD};

const TTL: Duration = Duration::from_millis(80);

fn bytes(len: usize, salt: usize) -> Vec<u8> {
    (0..len)
        .map(|i| (i * 31 + i / 251 + salt * 17 + 1) as u8)
        .collect()
}

fn encoded(frame: u32, data: &[u8], limit: usize, groups: u16) -> Vec<Vec<u8>> {
    encode(frame, 90, data, limit, groups).unwrap().collect()
}

fn deliver<'a>(
    rx: &mut Reassembler,
    payloads: impl IntoIterator<Item = &'a Vec<u8>>,
    now: Instant,
) -> Vec<Sample> {
    payloads
        .into_iter()
        .filter_map(|p| rx.push(Packet::parse(p).unwrap(), now))
        .collect()
}

/// Deliver one frame to a fresh receiver without the payloads at `lost`.
fn without(packets: &[Vec<u8>], lost: impl Fn(usize) -> bool) -> Option<Sample> {
    let kept = packets
        .iter()
        .enumerate()
        .filter(|(n, _)| !lost(*n))
        .map(|(_, p)| p);
    let mut out = deliver(&mut Reassembler::new(TTL), kept, Instant::now());
    assert!(out.len() <= 1);
    out.pop()
}

fn rng(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

#[test]
fn byte_layout() {
    // Three bytes in fragments of two, one group. These are the docs/fec.md vectors.
    let packets = encoded(0x0102_0304, &[0x11, 0x22, 0x44], HEADER + 2, 1);
    let head = |kind, index| {
        [
            1, kind, 0, 1, 1, 2, 3, 4, 0, 0, 0, 90, 0, 0, 0, 3, 0, 2, 0, index,
        ]
    };
    assert_eq!(packets.len(), 3);
    assert_eq!(packets[0], [&head(0, 0)[..], &[0x11, 0x22]].concat());
    assert_eq!(packets[1], [&head(0, 1)[..], &[0x44]].concat());
    assert_eq!(packets[2], [&head(1, 0)[..], &[0x55, 0x22]].concat());
    for payload in &packets {
        let p = Packet::parse(payload).unwrap();
        assert_eq!(p.count(), Some(2));
        assert_eq!(&p.encode().unwrap(), payload);
    }
}

#[test]
fn hostile_headers_are_rejected() {
    let data = bytes(25, 0);
    let packets = encoded(1, &data, HEADER + 10, 2);
    for payload in &packets {
        // Every truncation, and one byte too many, contradicts the header.
        for n in 0..payload.len() {
            assert!(Packet::parse(&payload[..n]).is_none());
        }
        assert!(Packet::parse(&[&payload[..], &[0]].concat()).is_none());
    }
    let good = Packet::parse(&packets[0]).unwrap();
    let full = [0; BODY + 1];
    let bad = [
        Packet { size: 0, ..good },
        Packet {
            size: BODY as u16 + 1,
            length: BODY as u32 + 1,
            data: &full,
            ..good
        },
        Packet { length: 0, ..good },
        Packet {
            length: u32::MAX,
            ..good
        },
        Packet {
            length: 10 * u32::from(MAX_PARTS) + 1,
            ..good
        },
        Packet { groups: 0, ..good },
        Packet { groups: 4, ..good },
        Packet {
            groups: u16::MAX,
            ..good
        },
        Packet { index: 3, ..good },
        Packet {
            index: u16::MAX,
            ..good
        },
        Packet {
            parity: true,
            index: 2,
            ..good
        },
        Packet {
            data: &[0; 9],
            ..good
        },
        // The last fragment holds five bytes, not a full ten.
        Packet { index: 2, ..good },
    ];
    let budget = ReassemblyBudget::new(1 << 20);
    let mut rx = Reassembler::with_budget(TTL, budget.clone());
    for p in bad {
        assert!(!p.valid(), "{p:?}");
        assert!(p.encode().is_none());
        assert_eq!(rx.try_push(p, Instant::now()), Ok(None));
        assert_eq!(budget.available(), 1 << 20);
    }
    for (offset, value) in [(0, 0), (0, 2), (1, 2), (1, 255)] {
        let mut v = packets[0].clone();
        v[offset] = value;
        assert!(Packet::parse(&v).is_none());
    }
    // Rejected packets left no sequence state behind.
    assert_eq!(deliver(&mut rx, &packets, Instant::now())[0].data, data);
}

#[test]
fn mutated_and_random_input_never_panics_or_leaks_budget() {
    let now = Instant::now();
    let budget = ReassemblyBudget::new(1 << 22);
    let mut rx = Reassembler::with_budget(TTL, budget.clone());
    let packets = encoded(5, &bytes(25, 1), HEADER + 10, 2);
    for payload in &packets {
        for offset in 0..HEADER {
            for value in 0..=255 {
                let mut v = payload.clone();
                v[offset] = value;
                if let Some(p) = Packet::parse(&v) {
                    let _ = rx.try_push(p, now);
                }
            }
        }
    }
    // Small random fields, so that many headers are consistent but disagree.
    let mut state = 0x1234_5678_9abc_def0;
    let mut roll = |below: u64| (rng(&mut state) % below) as u8;
    let mut accepted = 0;
    for _ in 0..200_000 {
        let mut v = vec![1, roll(3), 0, roll(5), 0, 0, 0, roll(64), 0, 0, 0, 90];
        v.extend([0, 0, 0, roll(14), 0, roll(5), 0, roll(5)]);
        v.resize(HEADER + usize::from(roll(5)), roll(255));
        if let Some(p) = Packet::parse(&v) {
            accepted += 1;
            let _ = rx.try_push(p, now);
        }
    }
    assert!(accepted > 1000, "{accepted}");
    drop(rx);
    assert_eq!(budget.available(), 1 << 22);
}

#[test]
fn encoder_limits() {
    for bad in [
        (&[][..], 1100, 1),
        (&[1][..], HEADER, 1),
        (&[1][..], 0, 1),
        (&[1][..], 1100, 0),
    ] {
        assert!(encode(0, 0, bad.0, bad.1, bad.2).is_none());
    }
    let largest = bytes(BODY * usize::from(MAX_PARTS), 2);
    assert!(encode(0, 0, &[largest.clone(), vec![0]].concat(), 1100, 1).is_none());
    let all = encode(0, 0, &largest, usize::MAX, u16::MAX).unwrap();
    assert_eq!(all.len(), 512);
    for payload in all {
        assert_eq!(payload.len(), MAX_PAYLOAD);
        assert!(Packet::parse(&payload).is_some());
    }
    // A smaller path limit bounds every payload, parity included.
    for payload in encoded(0, &largest[..5000], 200, 3) {
        assert!(payload.len() <= 200);
    }
    // Groups beyond the fragment count are not sent.
    assert_eq!(encode(0, 0, b"x", 1100, 9).unwrap().len(), 2);
    assert_eq!(
        encode(0, 0, &largest[..BODY * 3], 1100, 2).unwrap().len(),
        5
    );
}

#[test]
fn every_single_loss_recovers_every_small_shape() {
    for size in 1..=4 {
        for len in 1..=40 {
            for groups in 1..=9 {
                let data = bytes(len, size);
                let packets = encoded(3, &data, HEADER + size, groups);
                for lost in 0..packets.len() {
                    let sample = without(&packets, |n| n == lost).unwrap();
                    assert_eq!((sample.frame, sample.timestamp), (3, 90));
                    assert_eq!(sample.data, data, "{size} {len} {groups} {lost}");
                }
            }
        }
    }
}

#[test]
fn every_single_loss_recovers_at_full_size() {
    let max = BODY * usize::from(MAX_PARTS);
    let lengths = [
        1,
        BODY - 1,
        BODY,
        BODY + 1,
        2 * BODY - 1,
        2 * BODY,
        2 * BODY + 1,
        max - BODY + 1,
        max - 1,
        max,
    ];
    for len in lengths {
        let data = bytes(len, len);
        // One group XORs the whole frame; every third loss keeps the largest quick.
        for (groups, stride) in [(1, 3), (4, 1), (u16::MAX, 1)] {
            let packets = encoded(3, &data, MAX_PAYLOAD, groups);
            let stride = if len > 8 * BODY { stride } else { 1 };
            let last_data = len.div_ceil(BODY) - 1;
            let picks = (0..packets.len())
                .step_by(stride)
                .chain([last_data, packets.len() - 1]);
            for lost in picks {
                let sample = without(&packets, |n| n == lost).unwrap();
                assert!(sample.data == data, "{len} {groups} {lost}");
            }
        }
    }
}

#[test]
fn bursts_up_to_the_group_count_recover_and_longer_ones_yield_nothing() {
    for count in 1..=17 {
        let data = bytes(count * 3 - 1, count);
        for groups in 1..=count as u16 {
            let packets = encoded(1, &data, HEADER + 3, groups);
            let g = usize::from(groups);
            for start in 0..packets.len() {
                for burst in 1..=g.min(packets.len() - start) {
                    let sample = without(&packets, |n| (start..start + burst).contains(&n));
                    assert_eq!(sample.unwrap().data, data, "{count} {g} {start} {burst}");
                }
                if start + g < packets.len() {
                    let sample = without(&packets, |n| (start..=start + g).contains(&n));
                    assert_eq!(sample, None, "{count} {g} {start}");
                }
            }
        }
    }
}

/// All subsets of losses: a frame completes exactly when no group lost two data
/// fragments, or one data fragment and its parity. Nothing else ever comes out.
#[test]
fn every_loss_pattern_gives_the_exact_frame_or_nothing() {
    for (len, groups) in [(17, 1), (17, 2), (19, 3), (22, 4), (9, 3)] {
        let data = bytes(len, len);
        let packets = encoded(1, &data, HEADER + 3, groups);
        let heads: Vec<_> = packets.iter().map(|p| Packet::parse(p).unwrap()).collect();
        for mask in 0..1u32 << packets.len() {
            let recoverable = (0..groups).all(|group| {
                let (mut data_lost, mut parity_lost) = (0, 0);
                for (n, p) in heads.iter().enumerate() {
                    let mine = if p.parity { p.index } else { p.index % groups };
                    if mine == group && mask & 1 << n != 0 {
                        *(if p.parity {
                            &mut parity_lost
                        } else {
                            &mut data_lost
                        }) += 1;
                    }
                }
                data_lost == 0 || (data_lost == 1 && parity_lost == 0)
            });
            let sample = without(&packets, |n| mask & 1 << n != 0);
            assert_eq!(sample.map(|s| s.data), recoverable.then(|| data.clone()));
        }
    }
}

#[test]
fn any_order_and_duplicates_produce_one_sample() {
    let now = Instant::now();
    let data = bytes(95, 4);
    let mut state = 99;
    for groups in [1, 3, 10] {
        let packets = encoded(8, &data, HEADER + 10, groups);
        for round in 0..300 {
            let mut order: Vec<_> = packets.iter().chain(&packets).collect();
            for i in (1..order.len()).rev() {
                order.swap(i, rng(&mut state) as usize % (i + 1));
            }
            if round == 0 {
                // Parity first, then data backwards.
                order = packets.iter().rev().chain(&packets).collect();
            }
            let out = deliver(&mut Reassembler::new(TTL), order, now);
            assert_eq!(out.len(), 1);
            assert_eq!(out[0].data, data);
        }
    }
}

#[test]
fn inconsistent_metadata_cannot_join_or_replace_a_frame() {
    let now = Instant::now();
    let data = bytes(25, 5);
    let packets = encoded(1, &data, HEADER + 10, 2);
    let mut rx = Reassembler::new(TTL);
    assert!(deliver(&mut rx, [&packets[0]], now).is_empty());
    let second = Packet::parse(&packets[1]).unwrap();
    let junk = [0xee; 10];
    for other in [
        Packet {
            timestamp: 91,
            data: &junk,
            ..second
        },
        Packet {
            length: 26,
            data: &junk,
            ..second
        },
        Packet {
            groups: 3,
            data: &junk,
            ..second
        },
        Packet {
            size: 9,
            data: &junk[..9],
            ..second
        },
    ] {
        assert!(other.valid());
        assert_eq!(rx.push(other, now), None);
    }
    // A repeated index keeps the first bytes, for data and for parity.
    let first = Packet::parse(&packets[0]).unwrap();
    assert_eq!(
        rx.push(
            Packet {
                data: &junk,
                ..first
            },
            now
        ),
        None
    );
    assert_eq!(deliver(&mut rx, &packets[1..], now)[0].data, data);
}

#[test]
fn deadline_is_fixed_by_the_first_packet() {
    let now = Instant::now();
    let data = bytes(25, 6);
    let packets = encoded(1, &data, HEADER + 10, 1);
    let late = now + TTL;
    for (arrival, complete) in [(late - Duration::from_nanos(1), true), (late, false)] {
        let mut rx = Reassembler::new(TTL);
        assert!(deliver(&mut rx, &packets[..1], now).is_empty());
        assert!(deliver(&mut rx, &packets[2..3], now + TTL / 2).is_empty());
        // Fragment 1 is lost; only the parity can finish the frame.
        assert_eq!(
            deliver(&mut rx, &packets[3..], arrival).len(),
            complete as _
        );
        assert!(deliver(&mut rx, &packets, late).is_empty());
    }
    for ttl in [Duration::ZERO, Duration::MAX] {
        let mut rx = Reassembler::new(ttl);
        assert!(deliver(&mut rx, &packets, now).is_empty());
    }
}

#[test]
fn newer_frames_supersede_across_wraparound() {
    let now = Instant::now();
    let numbers = [u32::MAX - 1, u32::MAX, 0, 1];
    let frames: Vec<_> = numbers
        .iter()
        .enumerate()
        .map(|(i, &n)| encoded(n, &bytes(25, i), HEADER + 10, 2))
        .collect();
    let mut rx = Reassembler::new(TTL);
    for (i, packets) in frames.iter().enumerate() {
        let out = deliver(&mut rx, &packets[1..], now);
        assert_eq!(out.len(), 1);
        assert_eq!((out[0].frame, &out[0].data), (numbers[i], &bytes(25, i)));
        // Neither this frame nor an older one can come back.
        for old in &frames[..=i] {
            assert!(deliver(&mut rx, old, now).is_empty());
        }
    }
    let mut rx = Reassembler::new(TTL);
    assert!(deliver(&mut rx, &frames[1][..1], now).is_empty());
    assert!(deliver(&mut rx, &frames[2][..1], now).is_empty());
    assert!(deliver(&mut rx, &frames[1][1..], now).is_empty());
    assert_eq!(deliver(&mut rx, &frames[2][1..], now)[0].frame, 0);
}

#[test]
fn budget_covers_data_and_parity_and_is_returned() {
    let now = Instant::now();
    let cost = ReassemblyBudget::cost(3).unwrap();
    let data = bytes(3 * BODY, 7);
    let one = encoded(1, &data, MAX_PAYLOAD, u16::MAX);
    let two = encoded(2, &data, MAX_PAYLOAD, 3);

    let budget = ReassemblyBudget::new(cost - 1);
    let mut rx = Reassembler::with_budget(TTL, budget.clone());
    let first = Packet::parse(&one[0]).unwrap();
    assert_eq!(rx.try_push(first, now), Err(BudgetExhausted));
    // The refused frame stays refused.
    assert!(deliver(&mut rx, &one, now).is_empty());
    assert_eq!(budget.available(), cost - 1);

    let budget = ReassemblyBudget::new(cost);
    let mut rx = Reassembler::with_budget(TTL, budget.clone());
    let mut plain = media::Reassembler::with_budget(TTL, budget.clone());
    assert!(deliver(&mut rx, &one[..1], now).is_empty());
    assert_eq!(budget.available(), 0);
    // Shared with plain media reassembly.
    let chunk = media::chunks(1, 0, &data, MAX_PAYLOAD)
        .unwrap()
        .next()
        .unwrap();
    assert_eq!(plain.try_push(chunk, now), Err(BudgetExhausted));
    // Supersede, complete, expire and drop each return the credit once.
    assert!(deliver(&mut rx, &two[..1], now).is_empty());
    assert_eq!(budget.available(), 0);
    assert_eq!(deliver(&mut rx, &two[1..], now).len(), 1);
    assert_eq!(budget.available(), cost);
    assert!(deliver(&mut rx, &encoded(3, &data, MAX_PAYLOAD, 1)[..1], now).is_empty());
    rx.expire(now + TTL);
    rx.expire(now + TTL);
    assert_eq!(budget.available(), cost);
    assert!(deliver(&mut rx, &encoded(4, &data, MAX_PAYLOAD, 1)[..1], now).is_empty());
    drop(rx);
    assert_eq!(budget.available(), cost);
}

#[test]
fn payloads_queue_in_send_order() {
    use velark::queue::{Admission, Pending, Priority, Queue};
    let now = Instant::now();
    let data = bytes(5000, 8);
    let mut queue = Queue::new(16, 16 * MAX_PAYLOAD);
    for payload in encode(1, 90, &data, MAX_PAYLOAD, 2).unwrap() {
        let mode = wire::Mode::Unordered;
        let item = Pending::new(4, mode, Priority::Video, now + TTL, &payload).unwrap();
        assert_eq!(queue.push(item, now), Admission::Queued);
    }
    let mut rx = Reassembler::new(TTL);
    let mut samples = Vec::new();
    for n in 0.. {
        let Some(item) = queue.pop(now) else { break };
        let p = Packet::parse(item.payload()).unwrap();
        assert_eq!(p.parity, n >= 5);
        if !(2..4).contains(&n) {
            samples.extend(rx.push(p, now));
        }
    }
    assert_eq!(samples[0].data, data);
}

/// Loss applied to each datagram in send order, in units of 1 / 100,000.
#[derive(Clone, Copy)]
struct Link {
    /// Chance of starting to lose, from the good state.
    enter: u64,
    /// Chance of staying in the loss state after a loss.
    stay: u64,
}

struct Losses {
    link: Link,
    state: u64,
    losing: bool,
}
impl Losses {
    fn next(&mut self) -> bool {
        let chance = if self.losing {
            self.link.stay
        } else {
            self.link.enter
        };
        self.losing = rng(&mut self.state) % 100_000 < chance;
        self.losing
    }
}

const FRAMES: u32 = 2000;
const FRAME_BYTES: usize = 12_000;

/// Complete frames, datagrams sent, datagrams lost and Velark bytes sent.
/// Zero groups means plain media chunks without parity.
fn simulate(link: Link, groups: u16) -> (u32, u64, u64, u64) {
    let now = Instant::now();
    let mut losses = Losses {
        link,
        state: 0x9e37_79b9_7f4a_7c15,
        losing: false,
    };
    let mut plain = media::Reassembler::new(TTL);
    let mut fec = Reassembler::new(TTL);
    let (mut complete, mut sent, mut lost, mut total) = (0, 0, 0, 0);
    for frame in 0..FRAMES {
        let data = bytes(FRAME_BYTES, frame as usize);
        let payloads: Vec<Vec<u8>> = if groups == 0 {
            media::chunks(frame, 90, &data, MAX_PAYLOAD)
                .unwrap()
                .map(|c| c.encode().unwrap())
                .collect()
        } else {
            encoded(frame, &data, MAX_PAYLOAD, groups)
        };
        for payload in &payloads {
            sent += 1;
            total += (payload.len() + wire::HEADER) as u64;
            if losses.next() {
                lost += 1;
                continue;
            }
            let sample = if groups == 0 {
                plain.push(media::Chunk::parse(payload).unwrap(), now)
            } else {
                fec.push(Packet::parse(payload).unwrap(), now)
            };
            if let Some(sample) = sample {
                assert!(sample.frame == frame && sample.data == data);
                complete += 1;
            }
        }
    }
    (complete, sent, lost, total)
}

/// Run with `-- --nocapture` for the table quoted in docs/fec.md.
#[test]
fn loss_simulation() {
    let independent = |p| Link { enter: p, stay: p };
    let links = [
        ("independent 1%", independent(1000)),
        ("independent 3%", independent(3000)),
        ("independent 5%", independent(5000)),
        // Stationary loss 3%, mean run three datagrams.
        (
            "bursty 3%",
            Link {
                enter: 1031,
                stay: 66_667,
            },
        ),
    ];
    let mut complete = Vec::new();
    for (name, link) in links {
        let mut row = [0; 4];
        let base = simulate(link, 0);
        for (slot, groups) in row.iter_mut().zip([0, 1, 2, 4]) {
            let (ok, sent, lost, total) = simulate(link, groups);
            println!(
                "{name}, groups {groups}: complete {ok}/{FRAMES}, loss {:.2}%, datagrams {sent}, \
                 bytes {total} (+{:.1}%)",
                lost as f64 * 100.0 / sent as f64,
                (total as f64 / base.3 as f64 - 1.0) * 100.0
            );
            *slot = ok;
        }
        assert!(row[0] < row[1] && row[1] < row[2] && row[2] < row[3]);
        complete.push(row);
    }
    // Pinned so that docs/fec.md cannot drift from the code.
    let pinned = [
        [1760, 1979, 1994, 1997],
        [1385, 1886, 1937, 1968],
        [1074, 1725, 1828, 1908],
        [1724, 1800, 1863, 1937],
    ];
    assert_eq!(complete, pinned);
}
