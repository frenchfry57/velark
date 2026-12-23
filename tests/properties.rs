//! Properties of everything that parses or tracks peer input, mostly checked
//! against small independent models. The seed is fixed, so a run is
//! repeatable. See docs/fuzzing.md to explore further.
mod common;

use bytes::Bytes;
use proptest::{collection::vec, prelude::*, sample::select, test_runner::RngSeed};
use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    time::{Duration, Instant},
};

fn config(cases: u32) -> ProptestConfig {
    let mut c = ProptestConfig::default();
    if std::env::var_os("PROPTEST_CASES").is_none() {
        c.cases = cases;
    }
    if std::env::var_os("PROPTEST_RNG_SEED").is_none() {
        c.rng_seed = RngSeed::Fixed(0x7665_6c61_726b);
    }
    // The seed replays a failure, so no regression file is written.
    c.failure_persistence = None;
    c
}

/// Serial number arithmetic: newer means one to 2^31 - 1 steps ahead.
fn newer(last: Option<u32>, next: u32) -> bool {
    last.is_none_or(|last| next.wrapping_sub(last) as i32 > 0)
}

/// Steps from the last value, weighted toward the wrap and half-range edges.
fn step() -> impl Strategy<Value = u32> {
    prop_oneof![
        4 => 0..4u32,
        2 => (1..4u32).prop_map(u32::wrapping_neg),
        1 => select(vec![(1 << 31) - 1, 1 << 31, (1 << 31) + 1]),
        1 => any::<u32>(),
    ]
}

fn start() -> impl Strategy<Value = u32> {
    prop_oneof![
        (0..4u32).prop_map(|n| u32::MAX - n),
        0..4u32,
        select(vec![(1u32 << 31) - 1, 1 << 31]),
        any::<u32>(),
    ]
}

/// Token bucket from its definition, in byte-nanoseconds.
struct Bucket {
    rate: u64,
    capacity: u128,
    credit: u128,
    last: u64,
}
const SECOND: u128 = 1_000_000_000;
impl Bucket {
    fn new(rate: u64, burst: u32, now: u64) -> Self {
        let capacity = u128::from(burst) * SECOND;
        Self {
            rate,
            capacity,
            credit: capacity,
            last: now,
        }
    }
    fn allow(&mut self, bytes: u32, now: u64) -> bool {
        let earned = u128::from(now.saturating_sub(self.last)) * u128::from(self.rate);
        self.last = self.last.max(now);
        self.credit = self.capacity.min(self.credit.saturating_add(earned));
        let cost = u128::from(bytes) * SECOND;
        let ok = cost <= self.credit;
        if ok {
            self.credit -= cost;
        }
        ok
    }
    fn wait(&mut self, bytes: u32, now: u64) -> Option<u64> {
        self.allow(0, now);
        let cost = u128::from(bytes) * SECOND;
        (cost <= self.capacity).then(|| {
            cost.saturating_sub(self.credit)
                .div_ceil(u128::from(self.rate)) as u64
        })
    }
}

mod wire {
    use super::*;
    use velark::wire::*;

    fn mode() -> impl Strategy<Value = Mode> {
        select(vec![Mode::Unordered, Mode::Latest])
    }

    /// The accept set of docs/wire.md, written from its table.
    fn specified(d: &[u8]) -> Result<Header, Invalid> {
        if d.len() > 6 + 1100 {
            return Err(Invalid::Oversize);
        }
        if d.len() < 6 {
            return Err(Invalid::Short);
        }
        let mode = match d[0] {
            0x10 => Mode::Unordered,
            0x11 => Mode::Latest,
            t if t >> 4 == 1 => return Err(Invalid::Mode),
            _ => return Err(Invalid::Version),
        };
        Ok(Header {
            mode,
            channel: d[1],
            sequence: u32::from_be_bytes([d[2], d[3], d[4], d[5]]),
        })
    }

    fn datagram() -> impl Strategy<Value = Vec<u8>> {
        let tag = prop_oneof![select(vec![0x10u8, 0x11, 0x12, 0x00, 0x20]), any::<u8>()];
        let len = prop_oneof![4 => 0..16usize, 1 => 1102..1111usize, 1 => 0..1300usize];
        (tag, len.prop_flat_map(|n| vec(any::<u8>(), n))).prop_map(|(tag, mut d)| {
            if let Some(first) = d.first_mut() {
                *first = tag;
            }
            d
        })
    }

    proptest! {
        #![proptest_config(config(512))]

        #[test]
        fn parse_accepts_exactly_the_specified_set(d in datagram()) {
            match (Frame::parse(&d), specified(&d)) {
                (Ok(frame), Ok(header)) => {
                    prop_assert_eq!(frame.header, header);
                    prop_assert_eq!(frame.payload, &d[6..]);
                    let mut out = Vec::new();
                    header.write(frame.payload, &mut out).unwrap();
                    prop_assert_eq!(out, d);
                }
                (got, want) => prop_assert_eq!(got.map(|f| f.header), want),
            }
        }

        #[test]
        fn written_frames_match_the_table_and_parse_back(
            mode in mode(),
            channel: u8,
            sequence: u32,
            payload in prop_oneof![0..32usize, 1090..1110usize]
                .prop_flat_map(|n| vec(any::<u8>(), n)),
        ) {
            let header = Header { mode, channel, sequence };
            let mut out = vec![0xaa; 3];
            let written = header.write(&payload, &mut out);
            if payload.len() > 1100 {
                prop_assert_eq!(written, Err(Invalid::Oversize));
                prop_assert_eq!(out, [0xaa; 3]);
            } else {
                prop_assert_eq!(written, Ok(()));
                prop_assert_eq!(out[0], 0x10 | u8::from(mode == Mode::Latest));
                prop_assert_eq!(out[1], channel);
                prop_assert_eq!(&out[2..6], &sequence.to_be_bytes()[..]);
                prop_assert_eq!(&out[6..], &payload[..]);
                let frame = Frame::parse(&out).unwrap();
                prop_assert_eq!((frame.header, frame.payload), (header, &payload[..]));
            }
        }
    }

    #[test]
    fn record_prefixes_over_the_whole_range() {
        use velark::control::{length, prefix};
        for n in 0..=u16::MAX {
            let ok = usize::from(n) <= 16384;
            assert_eq!(length(n.to_be_bytes()), ok.then_some(usize::from(n)));
            assert_eq!(prefix(usize::from(n)), ok.then_some(n.to_be_bytes()));
        }
        assert_eq!(prefix(usize::MAX), None);
    }
}

mod sequence {
    use super::*;
    use velark::{
        Channels, LatestSequence,
        metrics::{Delivery, Gaps},
        profile::{Map, Profile},
        session::{Decoder, Event, Reject},
        wire::{Header, Invalid, Mode},
    };

    const CHANNELS: [u8; 5] = [0, 1, 127, 128, 255];

    proptest! {
        #![proptest_config(config(512))]

        #[test]
        fn trackers_follow_serial_arithmetic(
            first in start(),
            steps in vec((select(CHANNELS.to_vec()), step()), 1..64),
        ) {
            let mut channels = Channels::default();
            let mut singles: [LatestSequence; 256] = std::array::from_fn(|_| Default::default());
            let mut gaps: [Gaps; 256] = std::array::from_fn(|_| Default::default());
            let mut model = BTreeMap::<u8, (u32, u64)>::new();
            for (channel, step) in steps {
                let last = model.get(&channel).map(|m| m.0);
                let next = last.unwrap_or(first).wrapping_add(step);
                let accept = newer(last, next);
                if accept {
                    let entry = model.entry(channel).or_insert((next, 0));
                    if let Some(last) = last {
                        entry.1 += u64::from(next.wrapping_sub(last) - 1);
                    }
                    entry.0 = next;
                }
                let i = usize::from(channel);
                prop_assert_eq!(channels.accept(channel, next), accept);
                prop_assert_eq!(singles[i].accept(next), accept);
                prop_assert_eq!(gaps[i].observe(next), model[&channel].1);
            }
            // Traffic on some channels leaves every other one without history.
            for channel in (0..=255u8).filter(|c| !model.contains_key(c)) {
                prop_assert!(channels.accept(channel, first));
            }
        }

        #[test]
        fn decoders_reject_stale_and_forbidden_datagrams(
            first in start(),
            mut allowed in vec(proptest::option::of(any::<bool>()), CHANNELS.len()),
            input in vec(
                (
                    select(CHANNELS.to_vec()),
                    any::<bool>(),
                    step(),
                    0..8usize,
                    0..24u8,
                    // Now and then the policy for this channel changes first.
                    proptest::option::weighted(0.15, proptest::option::of(any::<bool>())),
                ),
                1..48,
            ),
        ) {
            let mode_of = |latest| if latest { Mode::Latest } else { Mode::Unordered };
            let mut map = Map::default();
            let profile = |latest: Option<bool>| {
                latest.map(|l| Profile { mode: mode_of(l), ..Profile::VOICE })
            };
            for (channel, latest) in CHANNELS.iter().zip(&allowed) {
                map.set(*channel, profile(*latest));
            }
            let (mut open, mut checked) = (Decoder::default(), Decoder::default());
            let (mut open_last, mut checked_last) = (BTreeMap::new(), BTreeMap::new());
            let mut delivery = Delivery::default();
            let mut want = [0u64; 4];
            for (channel, latest, step, len, damage, change) in input {
                let slot = CHANNELS.iter().position(|c| *c == channel).unwrap();
                if let Some(change) = change {
                    allowed[slot] = change;
                    map.set(channel, profile(change));
                }
                let last = checked_last.get(&channel).or(open_last.get(&channel));
                let sequence = last.copied().unwrap_or(first).wrapping_add(step);
                let header = Header { channel, sequence, mode: mode_of(latest) };
                let mut raw = header.encode().to_vec();
                raw.resize(6 + len, len as u8);
                let malformed = match damage {
                    0 => { raw.truncate(len.min(5)); Some(Invalid::Short) }
                    1 => { raw[0] = 0x20; Some(Invalid::Version) }
                    2 => { raw[0] = 0x1f; Some(Invalid::Mode) }
                    3 => { raw.resize(1107, 0); Some(Invalid::Oversize) }
                    _ => None,
                };
                let raw = Bytes::from(raw);
                if let Some(kind) = malformed {
                    prop_assert!(matches!(open.decode(raw.clone()), Err(e) if e == kind));
                    prop_assert!(
                        matches!(checked.checked(raw, &map), Err(Reject::Invalid(e)) if e == kind)
                    );
                    delivery.observe(&Event::Malformed(kind));
                    want[2] += 1;
                    continue;
                }
                let fresh = |seen: &mut BTreeMap<u8, u32>| {
                    let ok = !latest || newer(seen.get(&channel).copied(), sequence);
                    if latest && ok {
                        seen.insert(channel, sequence);
                    }
                    ok
                };
                let message = open.decode(raw.clone()).unwrap();
                prop_assert_eq!(message.is_some(), fresh(&mut open_last));

                let permitted = allowed[slot] == Some(latest);
                let event = match checked.checked(raw.clone(), &map) {
                    Ok(Some(m)) => {
                        prop_assert!(permitted && fresh(&mut checked_last));
                        prop_assert_eq!(m.header, header);
                        prop_assert_eq!(&m.payload[..], &raw[6..]);
                        want[0] += 1;
                        want[3] += len as u64;
                        Event::Data(m)
                    }
                    Ok(None) => {
                        prop_assert!(permitted && !fresh(&mut checked_last));
                        want[1] += 1;
                        Event::Stale
                    }
                    Err(reject) => {
                        // A forbidden datagram must leave the history untouched.
                        prop_assert!(!permitted && reject == Reject::Forbidden);
                        Event::Forbidden
                    }
                };
                delivery.observe(&event);
            }
            prop_assert_eq!(
                [delivery.accepted, delivery.stale, delivery.malformed, delivery.bytes],
                want
            );
        }
    }
}

mod media {
    use super::*;
    use velark::media::*;

    const BODY_BYTES: usize = 1088;

    fn chunk_bytes() -> impl Strategy<Value = Vec<u8>> {
        let count = prop_oneof![0..5u16, 254..260u16, any::<u16>()];
        let index = prop_oneof![0..5u16, 254..258u16, any::<u16>()];
        let len = prop_oneof![0..5usize, 1086..1092usize];
        let structured = (any::<[u8; 8]>(), index, count, len, 0..16usize).prop_map(
            |(head, index, count, len, cut)| {
                let mut v = head.to_vec();
                v.extend(index.to_be_bytes());
                v.extend(count.to_be_bytes());
                v.resize(12 + len, 7);
                // Now and then cut into the prefix.
                if cut < 4 {
                    v.truncate(cut * 4);
                }
                v
            },
        );
        prop_oneof![structured, vec(any::<u8>(), 0..32)]
    }

    proptest! {
        #![proptest_config(config(512))]

        #[test]
        fn chunk_parsing_matches_the_envelope(v in chunk_bytes()) {
            let field = |at: usize| u16::from_be_bytes([v[at], v[at + 1]]);
            let want = (13..=12 + BODY_BYTES).contains(&v.len())
                && (1..=256).contains(&field(10))
                && field(8) < field(10);
            let got = Chunk::parse(&v);
            prop_assert_eq!(got.is_some(), want);
            if let Some(c) = got {
                prop_assert_eq!((c.index, c.count, c.data), (field(8), field(10), &v[12..]));
                prop_assert_eq!(c.frame.to_be_bytes(), &v[..4]);
                prop_assert_eq!(c.timestamp.to_be_bytes(), &v[4..8]);
                prop_assert_eq!(c.encode(), Some(v.clone()));
            }
        }

        #[test]
        fn splitting_covers_the_input_within_the_limit(
            frame: u32,
            timestamp: u32,
            len in prop_oneof![0..64usize, 0..4000usize],
            limit in prop_oneof![0..24usize, 1095..1110usize, any::<usize>()],
        ) {
            let data: Vec<u8> = (0..len).map(|i| i as u8).collect();
            let size = limit.min(1100).saturating_sub(12);
            let count = if size == 0 { 0 } else { len.div_ceil(size) };
            let got = chunks(frame, timestamp, &data, limit);
            prop_assert_eq!(got.is_some(), (1..=256).contains(&count));
            let Some(parts) = got else { return Ok(()) };
            prop_assert_eq!(parts.len(), count);
            let mut joined = Vec::new();
            for (i, p) in parts.enumerate() {
                prop_assert_eq!(
                    (p.frame, p.timestamp, usize::from(p.index), usize::from(p.count)),
                    (frame, timestamp, i, count)
                );
                prop_assert!(p.encode().unwrap().len() <= limit.min(1100));
                joined.extend_from_slice(p.data);
            }
            prop_assert_eq!(&joined, &data);
        }
    }

    /// Part numbers as they arrive: shuffled, repeated and sometimes lost.
    fn arrivals() -> impl Strategy<Value = (usize, Vec<usize>)> {
        prop_oneof![8 => 1..12usize, 1 => Just(256usize)].prop_flat_map(|count| {
            let lost = prop_oneof![2 => Just(0..1), 1 => Just(1..3)]
                .prop_flat_map(move |n| vec(0..count, n));
            (vec(0..count, 0..8), lost).prop_flat_map(move |(extra, lost)| {
                let order: Vec<usize> = (0..count)
                    .chain(extra)
                    .filter(|i| !lost.contains(i))
                    .collect();
                (Just(count), Just(order).prop_shuffle())
            })
        })
    }

    proptest! {
        #![proptest_config(config(256))]

        #[test]
        fn reassembly_returns_the_original_or_nothing(
            (count, order) in arrivals(),
            size in 1..20usize,
            short in 0..20usize,
            frame in start(),
        ) {
            let len = count * size - short % size;
            let data: Vec<u8> = (0..len).map(|i| (i * 31 + i / 256) as u8).collect();
            let parts: Vec<_> = chunks(frame, 9, &data, 12 + size).unwrap().collect();
            prop_assert_eq!(parts.len(), count);
            let n = Instant::now();
            let budget = ReassemblyBudget::new(ReassemblyBudget::cost(256).unwrap());
            let mut r = Reassembler::with_budget(Duration::from_secs(1), budget.clone());
            let mut assembly: Option<Assembly> = None;
            let mut seen = BTreeSet::new();
            let mut outputs = 0;
            for i in order {
                let part = parts[i];
                let new = seen.insert(i);
                let done = new && seen.len() == count;
                let sample = r.try_push(part, n).unwrap();
                prop_assert_eq!(sample.is_some(), done);
                if let Some(s) = sample {
                    prop_assert_eq!((s.frame, s.timestamp, s.data), (frame, 9, data.clone()));
                    outputs += 1;
                }
                match &mut assembly {
                    None => assembly = Assembly::start(part),
                    Some(a) => {
                        let want = if !new {
                            Part::Duplicate
                        } else if done {
                            Part::Complete
                        } else {
                            Part::Added
                        };
                        prop_assert_eq!(a.insert(part), want);
                    }
                }
            }
            let complete = seen.len() == count;
            prop_assert_eq!(outputs, usize::from(complete));
            if let Some(a) = assembly {
                let bytes: usize = seen.iter().map(|&i| parts[i].data.len()).sum();
                prop_assert_eq!(a.buffered(), bytes);
                prop_assert_eq!(a.finish(), complete.then_some(data));
            }
            drop(r);
            prop_assert_eq!(budget.available(), ReassemblyBudget::cost(256).unwrap());
        }
    }

    #[derive(Clone, Debug)]
    enum Op {
        /// Fields are relative to the frame in progress so most parts fit it.
        Push {
            step: u32,
            other_time: bool,
            count: Option<u16>,
            index: u16,
            len: usize,
        },
        Expire,
        Recreate,
    }

    fn op() -> impl Strategy<Value = Op> {
        let count = prop_oneof![
            6 => Just(None),
            3 => (1..5u16).prop_map(Some),
            1 => select(vec![0u16, 256, 257]).prop_map(Some),
        ];
        let step = prop_oneof![6 => Just(0u32), 2 => Just(1u32), 1 => step()];
        let index = prop_oneof![8 => 0..4u16, 1 => select(vec![255u16, 256])];
        let len = prop_oneof![8 => 1..6usize, 1 => select(vec![0usize, 1088, 1089])];
        let other = prop::bool::weighted(0.1);
        prop_oneof![
            12 => (step, other, count, index, len).prop_map(
                |(step, other_time, count, index, len)| Op::Push {
                    step, other_time, count, index, len,
                }
            ),
            1 => Just(Op::Expire),
            1 => Just(Op::Recreate),
        ]
    }

    struct Frame {
        frame: u32,
        timestamp: u32,
        count: u16,
        parts: BTreeMap<u16, Vec<u8>>,
        deadline: u64,
    }
    #[derive(Default)]
    struct Channel {
        last: Option<u32>,
        live: Option<Frame>,
    }

    proptest! {
        #![proptest_config(config(512))]

        #[test]
        fn shared_budget_matches_a_model(
            first in start(),
            // Capacity in worst-case parts, sometimes one byte short.
            units in prop_oneof![8 => 0..12usize, 1 => 256..262usize],
            short: bool,
            ttl in prop_oneof![9 => Just(20u64), 1 => Just(0u64)],
            ops in vec((0..3usize, 0..8u64, op()), 1..80),
        ) {
            let unit = ReassemblyBudget::cost(1).unwrap();
            prop_assert!(unit >= 2 * BODY_BYTES);
            let capacity = (units * unit).saturating_sub(usize::from(short));
            let budget = ReassemblyBudget::new(capacity);
            let ttl_ms = Duration::from_millis(ttl);
            let fresh = || Reassembler::with_budget(ttl_ms, budget.clone());
            let mut real = [fresh(), fresh(), fresh()];
            let mut model: [Channel; 3] = Default::default();
            let held = |model: &[Channel; 3]| -> usize {
                model.iter().filter_map(|c| c.live.as_ref())
                    .map(|f| usize::from(f.count) * unit)
                    .sum()
            };
            let start = Instant::now();
            let mut clock = 0;
            for (tag, (r, dt, op)) in ops.into_iter().enumerate() {
                clock += dt;
                let now = start + Duration::from_millis(clock);
                match op {
                    Op::Expire => {
                        real[r].expire(now);
                        model[r].live.take_if(|f| clock >= f.deadline);
                    }
                    Op::Recreate => {
                        real[r] = fresh();
                        model[r] = Channel::default();
                    }
                    Op::Push { step, other_time, count, index, len } => {
                        let m = &model[r];
                        let frame = m.last.unwrap_or(first).wrapping_add(step);
                        let current = m.live.as_ref();
                        let count = count.unwrap_or(current.map_or(2, |f| f.count));
                        let timestamp =
                            current.map_or(5, |f| f.timestamp) ^ u32::from(other_time);
                        let data = vec![tag as u8; len];
                        let got = real[r].try_push(
                            Chunk { frame, timestamp, index, count, data: &data },
                            now,
                        );
                        model[r].live.take_if(|f| clock >= f.deadline);
                        let valid = index < count
                            && count <= 256
                            && (1..=BODY_BYTES).contains(&len);
                        let mut admitted = true;
                        if valid && newer(model[r].last, frame) {
                            model[r].last = Some(frame);
                            model[r].live = None;
                            admitted = usize::from(count) * unit <= capacity - held(&model);
                            if admitted && ttl > 0 {
                                model[r].live = Some(Frame {
                                    frame,
                                    timestamp,
                                    count,
                                    parts: [(index, data)].into(),
                                    deadline: clock + ttl,
                                });
                            }
                        } else if valid && let Some(f) = &mut model[r].live
                            && (f.frame, f.timestamp, f.count) == (frame, timestamp, count)
                        {
                            f.parts.entry(index).or_insert(data);
                        }
                        let done = model[r]
                            .live
                            .take_if(|f| valid && f.parts.len() == usize::from(f.count))
                            .map(|f| {
                                let data = f.parts.into_values().flatten().collect::<Vec<u8>>();
                                (f.frame, f.timestamp, data)
                            });
                        prop_assert_eq!(got.is_ok(), admitted);
                        let got = got.ok().flatten().map(|s| (s.frame, s.timestamp, s.data));
                        prop_assert_eq!(got, done);
                    }
                }
                prop_assert_eq!(budget.available(), capacity - held(&model));
            }
            for r in &mut real {
                r.expire(start + Duration::from_millis(clock + ttl));
            }
            prop_assert_eq!(budget.available(), capacity);
            drop(real);
            prop_assert_eq!(budget.available(), capacity);
        }
    }
}

mod queue {
    use super::*;
    use velark::{queue::*, wire::Mode};

    #[derive(Clone, Debug)]
    enum Op {
        Push {
            channel: u8,
            latest: bool,
            priority: Priority,
            life: i64,
            len: usize,
        },
        Pop,
        Select(bool),
        Take(bool),
        Wake(bool),
        Expire,
        Cancel(u8),
        Reserve(usize, usize),
    }

    fn priority() -> impl Strategy<Value = Priority> {
        use Priority::*;
        select(vec![Interactive, Audio, Video, Background])
    }

    /// Stated here so the model does not lean on the derived ordering.
    fn rank(p: Priority) -> u8 {
        match p {
            Priority::Interactive => 0,
            Priority::Audio => 1,
            Priority::Video => 2,
            Priority::Background => 3,
        }
    }

    fn op() -> impl Strategy<Value = Op> {
        let len = prop_oneof![8 => 0..24usize, 1 => 0..1101usize];
        let push = (0..6u8, any::<bool>(), priority(), -5..60i64, len).prop_map(
            |(channel, latest, priority, life, len)| Op::Push {
                channel,
                latest,
                priority,
                life,
                len,
            },
        );
        prop_oneof![
            12 => push,
            1 => Just(Op::Pop),
            1 => any::<bool>().prop_map(Op::Select),
            2 => any::<bool>().prop_map(Op::Take),
            1 => any::<bool>().prop_map(Op::Wake),
            1 => Just(Op::Expire),
            1 => (0..6u8).prop_map(Op::Cancel),
            1 => prop_oneof![
                (0..10usize, 0..200usize),
                Just((0, 0)),
            ].prop_map(|(s, b)| Op::Reserve(s, b)),
        ]
    }

    #[derive(Debug)]
    struct Item {
        channel: u8,
        latest: bool,
        priority: Priority,
        deadline: u64,
        data: Vec<u8>,
    }

    fn view(p: &Pending, start: Instant) -> (u8, bool, Priority, u64, &[u8]) {
        let deadline = p.deadline.duration_since(start).as_nanos() as u64;
        let latest = p.mode == Mode::Latest;
        (p.channel, latest, p.priority, deadline, p.payload())
    }

    fn best(items: &[Item], by_deadline: bool) -> Option<usize> {
        (0..items.len()).min_by_key(|&i| {
            let (p, d) = (u64::from(rank(items[i].priority)), items[i].deadline);
            if by_deadline { (d, p, i) } else { (p, d, i) }
        })
    }

    fn policy(by_deadline: bool) -> Policy {
        if by_deadline {
            Policy::Deadline
        } else {
            Policy::Priority
        }
    }

    const MS: u64 = 1_000_000;

    proptest! {
        #![proptest_config(config(512))]

        #[test]
        fn queue_matches_a_model(
            slots in 0..9usize,
            budget in prop_oneof![4 => 0..200usize, 1 => Just(4000usize)],
            reserve in proptest::option::of((0..5usize, 0..100usize)),
            rate in 100..20_000u64,
            burst in 1..1500u32,
            // Time advances, and now and then a caller passes an older instant.
            ops in vec((0..6u64, prop_oneof![9 => Just(0u64), 1 => 1..30u64], op()), 1..96),
        ) {
            let start = Instant::now();
            let mut q = Queue::new(slots, budget);
            let mut pacer = Pacer::new(rate, burst, start).unwrap();
            let mut bucket = Bucket::new(rate, burst, 0);
            let mut items: Vec<Item> = Vec::new();
            let mut reserved = None;
            if let Some((s, b)) = reserve {
                let ok = s <= slots && b <= budget;
                prop_assert_eq!(q.reserve_interactive(s, b), ok);
                reserved = (ok && (s, b) != (0, 0)).then_some((s, b));
            }
            let mut clock = 0;
            for (tag, (dt, lag, op)) in ops.into_iter().enumerate() {
                clock += dt * MS;
                let at = clock.saturating_sub(lag * MS);
                let now = start + Duration::from_nanos(at);
                match op {
                    Op::Push { channel, latest, priority, life, len } => {
                        let deadline = at.saturating_add_signed(life * MS as i64);
                        let data = vec![tag as u8; len];
                        let mode = if latest { Mode::Latest } else { Mode::Unordered };
                        let pending = Pending::new(
                            channel, mode, priority,
                            start + Duration::from_nanos(deadline), &data,
                        ).unwrap();
                        let got = q.push(pending, now);
                        items.retain(|i| i.deadline > at);
                        let old = latest
                            .then(|| items.iter().position(|i| i.latest && i.channel == channel))
                            .flatten();
                        // Apply the change, then ask whether every limit holds.
                        let mut after: Vec<(Priority, usize)> =
                            items.iter().map(|i| (i.priority, i.data.len())).collect();
                        match old {
                            Some(i) => after[i] = (priority, len),
                            None => after.push((priority, len)),
                        }
                        let total: usize = after.iter().map(|a| a.1).sum();
                        let others = after.iter().filter(|a| a.0 != Priority::Interactive);
                        let fits = after.len() <= slots
                            && total <= budget
                            && reserved.is_none_or(|(s, b)| {
                                priority == Priority::Interactive
                                    || (others.clone().count() <= slots - s
                                        && others.map(|a| a.1).sum::<usize>() <= budget - b)
                            });
                        let want = if deadline <= at {
                            Admission::Expired
                        } else if !fits {
                            Admission::Full
                        } else {
                            let item = Item { channel, latest, priority, deadline, data };
                            match old {
                                Some(i) => { items[i] = item; Admission::Replaced }
                                None => { items.push(item); Admission::Queued }
                            }
                        };
                        prop_assert_eq!(got, want);
                    }
                    Op::Pop | Op::Select(_) | Op::Take(_) => {
                        items.retain(|i| i.deadline > at);
                        let by_deadline = matches!(op, Op::Select(true) | Op::Take(true));
                        let index = best(&items, by_deadline);
                        let paced = matches!(op, Op::Take(_))
                            && index.is_some_and(|i| {
                                !bucket.allow(items[i].data.len() as u32 + 6, at)
                            });
                        let got = match op {
                            Op::Pop => Ok(q.pop(now)),
                            Op::Select(d) => Ok(q.select(now, policy(d))),
                            Op::Take(d) => q.take(now, policy(d), Some(&mut pacer)),
                            _ => unreachable!(),
                        };
                        prop_assert_eq!(got.is_err(), paced);
                        if let Ok(got) = got {
                            prop_assert_eq!(got.is_some(), index.is_some());
                            if let (Some(got), Some(i)) = (got, index) {
                                prop_assert!(got.deadline > now, "popped an expired item");
                                let m = items.remove(i);
                                prop_assert_eq!(
                                    view(&got, start),
                                    (m.channel, m.latest, m.priority, m.deadline, &m.data[..])
                                );
                            }
                        }
                    }
                    Op::Wake(d) => {
                        let got = q.wake_after(now, policy(d), &mut pacer);
                        items.retain(|i| i.deadline > at);
                        let want = best(&items, d).map(|i| {
                            let expiry = items.iter().map(|i| i.deadline).min().unwrap() - at;
                            let wait = bucket.wait(items[i].data.len() as u32 + 6, at);
                            Duration::from_nanos(wait.unwrap_or(expiry).min(expiry))
                        });
                        prop_assert_eq!(got, want);
                    }
                    Op::Expire => {
                        let before = items.len();
                        items.retain(|i| i.deadline > at);
                        prop_assert_eq!(q.expire(now), before - items.len());
                    }
                    Op::Cancel(channel) => {
                        let before = items.len();
                        items.retain(|i| i.channel != channel);
                        prop_assert_eq!(q.cancel(channel), before - items.len());
                    }
                    Op::Reserve(s, b) => {
                        let ok = items.is_empty() && s <= slots && b <= budget;
                        prop_assert_eq!(q.reserve_interactive(s, b), ok);
                        if ok {
                            reserved = (s != 0 || b != 0).then_some((s, b));
                        }
                    }
                }
                let bytes: usize = items.iter().map(|i| i.data.len()).sum();
                prop_assert_eq!((q.depth(), q.bytes()), (items.len(), bytes));
                prop_assert!(q.depth() <= slots && q.bytes() <= budget);
                if let Some((s, b)) = reserved {
                    let others = items.iter().filter(|i| i.priority != Priority::Interactive);
                    prop_assert!(others.clone().count() <= slots - s);
                    prop_assert!(others.map(|i| i.data.len()).sum::<usize>() <= budget - b);
                }
            }
        }
    }
}

mod pacing {
    use super::*;
    use velark::{queue::Pacer, session::Ingress};

    fn rate() -> impl Strategy<Value = u64> {
        prop_oneof![1..10u64, 1..10_000_000u64, 1..u64::MAX, Just(u64::MAX)]
    }
    fn burst() -> impl Strategy<Value = u32> {
        prop_oneof![1..8u32, 1..5000u32, 1..u32::MAX, Just(u32::MAX)]
    }
    /// Nanoseconds between calls.
    fn gap() -> impl Strategy<Value = u64> {
        prop_oneof![
            Just(0u64),
            1..1000u64,
            1..20_000_000u64,
            1..10_000_000_000u64,
            1..100_000_000_000_000u64,
        ]
    }

    /// No window admits more than the burst plus what the rate earns in it.
    fn bounded(admitted: &[(u64, u64)], rate: u64, burst: u32) -> Result<(), TestCaseError> {
        for i in 0..admitted.len() {
            let mut sum = 0;
            for &(at, amount) in &admitted[i..] {
                sum += u128::from(amount);
                let earned = u128::from(at - admitted[i].0) * u128::from(rate);
                prop_assert!(sum * SECOND <= u128::from(burst) * SECOND + earned);
            }
        }
        Ok(())
    }

    proptest! {
        #![proptest_config(config(512))]

        #[test]
        fn pacer_is_an_exact_token_bucket(
            rate in rate(),
            burst in burst(),
            ops in vec(
                (gap(), prop_oneof![8 => Just(0u64), 1 => gap()], any::<u32>(), 0..8u8),
                1..48,
            ),
        ) {
            let start = Instant::now();
            let at = |ns| start + Duration::from_nanos(ns);
            let mut pacer = Pacer::new(rate, burst, start).unwrap();
            let mut bucket = Bucket::new(rate, burst, 0);
            let mut admitted = Vec::new();
            let (mut clock, mut latest) = (0u64, 0u64);
            for (gap, lag, raw, kind) in ops {
                clock += gap;
                let now = clock.saturating_sub(lag);
                latest = latest.max(now);
                let bytes = match kind {
                    0 => raw,
                    1 => burst.saturating_add(raw % 2),
                    _ => raw % burst.saturating_add(1),
                };
                if kind == 7 {
                    let wait = pacer.wait_for(bytes, at(now));
                    prop_assert_eq!(wait, bucket.wait(bytes, now).map(Duration::from_nanos));
                    // The wait is enough, and one nanosecond less is not.
                    let Some(wait) = wait else { continue };
                    let ready = latest + wait.as_nanos() as u64;
                    if wait > Duration::ZERO {
                        prop_assert!(!pacer.allow(bytes, at(ready - 1)));
                        prop_assert!(!bucket.allow(bytes, ready - 1));
                    }
                    prop_assert!(pacer.allow(bytes, at(ready)));
                    prop_assert!(bucket.allow(bytes, ready));
                    clock = ready;
                    latest = ready;
                    admitted.push((latest, u64::from(bytes)));
                    continue;
                }
                let ok = pacer.allow(bytes, at(now));
                prop_assert_eq!(ok, bucket.allow(bytes, now));
                if ok {
                    admitted.push((latest, u64::from(bytes)));
                }
            }
            bounded(&admitted, rate, burst)?;
        }

        #[test]
        fn ingress_holds_both_rate_limits(
            packet_rate in rate(),
            packet_burst in prop_oneof![1..8u32, 1..100u32],
            byte_rate in rate(),
            byte_burst in burst(),
            ops in vec(
                (gap(), prop_oneof![
                    0..2000usize,
                    select(vec![usize::MAX, (u32::MAX as usize).saturating_add(1), u32::MAX as usize]),
                ]),
                1..48,
            ),
        ) {
            let start = Instant::now();
            let mut ingress =
                Ingress::new(packet_rate, packet_burst, byte_rate, byte_burst, start).unwrap();
            let mut packets = Bucket::new(packet_rate, packet_burst, 0);
            let mut bytes = Bucket::new(byte_rate, byte_burst, 0);
            let (mut seen_packets, mut seen_bytes) = (Vec::new(), Vec::new());
            let (mut now, mut dropped) = (0, 0);
            for (gap, len) in ops {
                now += gap;
                let want = packets.allow(1, now)
                    && u32::try_from(len).is_ok_and(|len| bytes.allow(len, now));
                prop_assert_eq!(ingress.admit(len, start + Duration::from_nanos(now)), want);
                if want {
                    seen_packets.push((now, 1));
                    seen_bytes.push((now, len as u64));
                } else {
                    dropped += 1;
                }
                prop_assert_eq!(ingress.dropped(), dropped);
            }
            bounded(&seen_packets, packet_rate, packet_burst)?;
            bounded(&seen_bytes, byte_rate, byte_burst)?;
        }
    }
}

mod playout {
    use super::*;
    use velark::{
        media::Chunk,
        playout::{Admission, Playout},
    };

    #[derive(Clone, Debug)]
    enum Op {
        /// A frame offset from the next tick, arriving `due` periods after
        /// the next deadline, give or take a nanosecond.
        Insert {
            offset: u32,
            count: u16,
            len: usize,
            due: i64,
            nudge: i64,
        },
        /// Poll this many periods after the next deadline.
        Poll { periods: i64, nudge: i64 },
    }

    fn op() -> impl Strategy<Value = Op> {
        let offset = prop_oneof![
            6 => 0..6u32,
            1 => 0..260u32,
            1 => step(),
        ];
        let count = prop_oneof![10 => Just(1u16), 1 => select(vec![0u16, 2])];
        let len = prop_oneof![10 => 1..5usize, 1 => select(vec![0usize, 1088, 1089])];
        // Relative to the frame's own slot, so both sides of the edge appear.
        let due = prop_oneof![4 => -4..1i64, 1 => -4..300i64];
        let periods = prop_oneof![
            8 => -2..5i64,
            2 => 250..262i64,
            1 => ((1i64 << 32) - 2)..((1i64 << 32) + 4),
        ];
        let nudge = select(vec![-1i64, 0, 1, 1000]);
        prop_oneof![
            3 => (offset, count, len, due, nudge.clone()).prop_map(
                |(offset, count, len, due, nudge)| Op::Insert { offset, count, len, due, nudge }
            ),
            1 => (periods, nudge).prop_map(|(periods, nudge)| Op::Poll { periods, nudge }),
        ]
    }

    fn after(start: Instant, ns: u128) -> Instant {
        start + Duration::new((ns / SECOND) as u64, (ns % SECOND) as u32)
    }

    proptest! {
        #![proptest_config(config(384))]

        #[test]
        fn playout_matches_a_model(
            first in start(),
            period_ms in prop_oneof![1..30u64, Just(1000u64)],
            slots in prop_oneof![8 => 1..9usize, 1 => Just(256usize)],
            ops in vec(op(), 1..96),
        ) {
            let start = Instant::now();
            let period = u128::from(period_ms) * 1_000_000;
            let mut deadline = 8 * period;
            let mut real = Playout::new(
                first,
                after(start, deadline),
                Duration::from_millis(period_ms),
                slots,
            ).unwrap();
            let mut next = first;
            let mut held = BTreeMap::<u32, (u32, Vec<u8>)>::new();
            let at = |deadline: u128, periods: i64, nudge: i64| {
                deadline
                    .saturating_add_signed(i128::from(periods) * period as i128)
                    .saturating_add_signed(i128::from(nudge))
            };
            // Drain with on-time polls at the end to see every stored block.
            let drain = std::iter::repeat_n(Op::Poll { periods: 0, nudge: 0 }, slots);
            for (tag, op) in ops.into_iter().chain(drain).enumerate() {
                match op {
                    Op::Insert { offset, count, len, due, nudge } => {
                        let frame = next.wrapping_add(offset);
                        let arrival = at(deadline, due + i64::from(offset.min(300)), nudge);
                        let data = vec![tag as u8; len];
                        let chunk = Chunk {
                            frame, timestamp: tag as u32, index: 0, count, data: &data,
                        };
                        let got = real.insert(chunk, after(start, arrival));
                        let want = if count != 1 || !(1..=1088).contains(&len) {
                            Admission::Invalid
                        } else if offset as usize >= slots {
                            Admission::OutsideWindow
                        } else if arrival >= deadline + u128::from(offset) * period {
                            Admission::Late
                        } else if let Entry::Vacant(free) = held.entry(frame) {
                            free.insert((tag as u32, data));
                            Admission::Buffered
                        } else {
                            Admission::Duplicate
                        };
                        prop_assert_eq!(got, want);
                        prop_assert!(held.len() <= slots);
                    }
                    Op::Poll { periods, nudge } => {
                        let now = at(deadline, periods, nudge);
                        let got = real.poll(after(start, now));
                        if now < deadline {
                            prop_assert!(got.is_none());
                            continue;
                        }
                        let tick = got.unwrap();
                        let skipped = (now - deadline) / period;
                        let frame = next.wrapping_add(skipped as u32);
                        prop_assert_eq!(tick.frame, frame);
                        prop_assert_eq!(u128::from(tick.skipped), skipped);
                        let sample = held.remove(&frame).filter(|_| skipped < slots as u128);
                        let got = tick.sample.map(|s| {
                            assert_eq!(s.frame, frame);
                            (s.timestamp, s.data)
                        });
                        prop_assert_eq!(got, sample);
                        // Blocks for skipped ticks are gone for good.
                        held.retain(|k, _| u128::from(k.wrapping_sub(next)) > skipped);
                        next = frame.wrapping_add(1);
                        deadline += (skipped + 1) * period;
                        prop_assert_eq!(real.next_deadline(), Some(after(start, deadline)));
                    }
                }
            }
            prop_assert!(held.is_empty());
        }
    }
}

/// The record parser sits behind a QUIC stream, so these cases feed raw bytes
/// through loopback sessions.
mod records {
    use super::*;
    use proptest::test_runner::TestRunner;
    use std::num::NonZeroUsize;
    use velark::{
        control::{ControlPolicy, Reader, StreamLimits},
        recovery::{Host, is_transient},
        tls::Error,
        transport::{Client, Listener},
    };

    struct Ends {
        client: Client,
        server: Listener,
    }
    impl Ends {
        fn bind() -> Result<Self, Error> {
            let addr = "127.0.0.1:0".parse()?;
            let (a, b) = (common::identity(), common::identity());
            let (ac, bc) = (a.chain.clone(), b.chain.clone());
            Ok(Self {
                client: Client::bind(addr, a, bc)?,
                server: Listener::bind(addr, b, ac)?,
            })
        }

        async fn pair(&self) -> Result<(quinn::Connection, quinn::Connection), Error> {
            let addr = self.server.local_addr()?;
            Ok(tokio::try_join!(
                self.client.connect(addr, "localhost"),
                self.server.accept()
            )?)
        }
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    async fn write(conn: &quinn::Connection, bytes: &[u8]) {
        let mut stream = conn.open_uni().await.unwrap();
        // A receiver that rejects the stream stops it mid-write.
        let _ = stream.write_all(bytes).await;
        let _ = stream.finish();
    }

    #[derive(Debug, Clone)]
    struct Stream {
        bytes: Vec<u8>,
        /// Maximum record, total bytes and record count. None skips the policy.
        limits: Option<(usize, usize, usize)>,
        revoked: bool,
    }

    fn stream() -> impl Strategy<Value = Stream> {
        let record = |len: usize| {
            let mut v = (len as u16).to_be_bytes().to_vec();
            v.resize(2 + len, len as u8);
            v
        };
        let segment = prop_oneof![
            8 => (0..24usize).prop_map(record),
            1 => (16383..16386usize).prop_map(record),
            2 => vec(any::<u8>(), 0..6),
        ];
        let max = prop_oneof![0..24usize, 16382..16385usize];
        let limits = proptest::option::weighted(0.8, (max, 0..40_000usize, 1..6usize));
        (
            prop_oneof![8 => Just(3u8), 1 => any::<u8>()],
            vec(segment, 0..5),
            proptest::option::of(any::<prop::sample::Index>()),
            limits,
            prop::bool::weighted(0.05),
        )
            .prop_map(|(channel, segments, cut, limits, revoked)| {
                let mut bytes = vec![channel];
                bytes.extend(segments.concat());
                if let Some(cut) = cut {
                    bytes.truncate(cut.index(bytes.len() + 1));
                }
                Stream {
                    bytes,
                    limits,
                    revoked,
                }
            })
    }

    /// Records docs/wire.md allows before the stream ends or is retired, and
    /// whether it ended cleanly. None means the stream is never accepted.
    fn specified(s: &Stream) -> Option<(Vec<Vec<u8>>, bool)> {
        let (&channel, mut rest) = s.bytes.split_first()?;
        if s.limits.is_some() && (channel != 3 || s.revoked) {
            return None;
        }
        let (max, mut total, mut count) = s.limits.unwrap_or((16384, usize::MAX, usize::MAX));
        let mut records = Vec::new();
        while !rest.is_empty() {
            let Some((head, body)) = rest.split_at_checked(2) else {
                return Some((records, false));
            };
            let len = usize::from(u16::from_be_bytes([head[0], head[1]]));
            if len > 16384 || len > max || len > total || count == 0 || len > body.len() {
                return Some((records, false));
            }
            total -= len;
            count -= 1;
            records.push(body[..len].to_vec());
            rest = &body[len..];
        }
        Some((records, true))
    }

    async fn run(
        a: &quinn::Connection,
        b: &quinn::Connection,
        s: &Stream,
    ) -> Option<(Vec<Vec<u8>>, bool)> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let receive = async {
            let mut reader = match s.limits {
                None => Reader::accept_until(b, deadline).await.ok()?,
                Some((max, total, count)) => {
                    let mut policy = ControlPolicy::default();
                    policy.allow(3, StreamLimits::new(max, total, count).unwrap());
                    if s.revoked {
                        policy.deny(3);
                    }
                    policy.accept_until(b, deadline).await.ok()?
                }
            };
            assert_eq!(reader.channel(), s.bytes[0]);
            let mut records = Vec::new();
            let clean = loop {
                match reader.recv().await {
                    Ok(Some(r)) => records.push(r),
                    Ok(None) => break true,
                    Err(_) => break false,
                }
            };
            assert!(reader.recv().await.is_err(), "a retired stream was reused");
            Some((records, clean))
        };
        let both = async { tokio::join!(write(a, &s.bytes), receive).1 };
        tokio::time::timeout_at(deadline, both)
            .await
            .expect("stream stalled")
    }

    #[test]
    fn readers_accept_exactly_the_specified_records() {
        let rt = runtime();
        // The endpoints have to outlive the session.
        let (_ends, a, b) = rt.block_on(async {
            let ends = Ends::bind().unwrap();
            let (a, b) = ends.pair().await.unwrap();
            (ends, a, b)
        });
        TestRunner::new(config(256))
            .run(&stream(), |s| {
                prop_assert_eq!(rt.block_on(run(&a, &b, &s)), specified(&s));
                Ok(())
            })
            .unwrap();
    }

    /// A returning client's snapshot is exactly one record on its first stream.
    /// Each case needs a fresh connection, so there are fewer of them.
    #[test]
    fn hosts_accept_exactly_one_snapshot_record() {
        let rt = runtime();
        let ends = rt.block_on(async { Ends::bind().unwrap() });
        TestRunner::new(config(48))
            .run(
                &(stream(), prop_oneof![0..24usize, 16382..16385usize]),
                |(mut s, limit)| {
                    // The host applies its own policy, on channel 3.
                    (s.limits, s.revoked) = (Some((limit, limit, 1)), false);
                    let want = specified(&s)
                        .filter(|(records, clean)| *clean && records.len() == 1)
                        .map(|(mut records, _)| records.remove(0));
                    let got = rt.block_on(async {
                        let host = Host::new(NonZeroUsize::MIN, 3, limit).unwrap();
                        let (a, b) = ends.pair().await.unwrap();
                        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
                        let (_, returning) =
                            tokio::join!(write(&a, &s.bytes), host.accept(b, deadline));
                        returning.ok().map(|r| r.state().to_vec())
                    });
                    prop_assert_eq!(got, want);
                    Ok(())
                },
            )
            .unwrap();
    }

    proptest! {
        #![proptest_config(config(256))]

        /// The peer chooses the close code, and only three of them are final.
        #[test]
        fn peer_close_codes_decide_reconnection(
            code in prop_oneof![0..8u64, 0..(1u64 << 62)],
        ) {
            let close = quinn::ApplicationClose {
                error_code: quinn::VarInt::from_u64(code).unwrap(),
                reason: Bytes::new(),
            };
            let reason = quinn::ConnectionError::ApplicationClosed(close);
            prop_assert_eq!(is_transient(&reason), !(1..=3).contains(&code));
        }
    }
}
