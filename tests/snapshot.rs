mod common;

use std::collections::HashMap;
use velark::snapshot::{
    Ack, Config, Decoder, Encoder, MAX_SNAPSHOT, MAX_WINDOW, Oversize, Rejected, Update,
};
use velark::wire::MAX_PAYLOAD;

/// xorshift64*, so every run sees the same sequence.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }
}

/// Overwrite, grow, shrink, insert or remove at random.
fn edit(state: &mut Vec<u8>, max: usize, rng: &mut Rng) {
    for _ in 0..rng.below(6) {
        let len = state.len();
        match rng.below(10) {
            0 => state.truncate(rng.below(len + 1)),
            1 => {
                for _ in 0..rng.below(40) {
                    state.push(rng.next() as u8);
                }
            }
            2 if len > 0 => {
                state.remove(rng.below(len));
            }
            3 => state.insert(rng.below(len + 1), rng.next() as u8),
            _ if len > 0 => {
                let at = rng.below(len);
                for byte in state[at..].iter_mut().take(1 + rng.below(8)) {
                    *byte = rng.next() as u8;
                }
            }
            _ => state.push(1),
        }
    }
    state.truncate(max);
}

fn config(window: usize, max: usize) -> Config {
    Config::new(window, max).unwrap()
}

fn fnv(data: &[u8]) -> u32 {
    data.iter().fold(0x811c_9dc5, |h, &b| {
        (h ^ u32::from(b)).wrapping_mul(0x0100_0193)
    })
}

fn full(id: u32, state: &[u8]) -> Vec<u8> {
    [&[0x10], &id.to_be_bytes()[..], state].concat()
}

fn delta(id: u32, distance: u16, len: u16, sum: u32, ops: &[u8]) -> Vec<u8> {
    [
        &[0x11],
        &id.to_be_bytes()[..],
        &distance.to_be_bytes(),
        &len.to_be_bytes(),
        &sum.to_be_bytes(),
        ops,
    ]
    .concat()
}

fn deliver(tx: &mut Encoder, rx: &mut Decoder, state: &[u8]) -> Update {
    let out = tx.encode(state).unwrap();
    let got = rx.decode(out.payload()).unwrap();
    assert_eq!(got.state, state);
    assert_eq!(got.id, out.id());
    assert_eq!(tx.acknowledge(&got.ack), Ack::Advanced);
    got
}

#[test]
fn configuration_limits() {
    assert!(Config::new(0, 1).is_none());
    assert!(Config::new(1, 0).is_none());
    assert!(Config::new(MAX_WINDOW + 1, 1).is_none());
    assert!(Config::new(1, MAX_SNAPSHOT + 1).is_none());
    let c = config(MAX_WINDOW, MAX_SNAPSHOT);
    assert_eq!((c.window(), c.max_size()), (MAX_WINDOW, MAX_SNAPSHOT));
}

#[test]
fn documented_bytes() {
    let c = config(8, 64);
    let (mut tx, mut rx) = (Encoder::new(c), Decoder::new(c));
    let mut state = vec![0; 32];
    let first = tx.encode(&state).unwrap();
    assert_eq!(first.payload(), full(0, &state));
    let got = rx.decode(first.payload()).unwrap();
    let mut ack = vec![0x12, 0, 0, 0, 0];
    ack.extend(fnv(&state).to_be_bytes());
    assert_eq!(got.ack[..], ack[..]);
    tx.acknowledge(&got.ack);
    state[2] = 0x58;
    let next = tx.encode(&state).unwrap();
    assert_eq!(
        next.payload(),
        delta(1, 1, 32, fnv(&state), &[2, 1, 0x58, 29])
    );
    assert_eq!(rx.decode(next.payload()).unwrap().state, state);
}

#[test]
fn random_edits_round_trip() {
    for seed in 1..=8 {
        let mut rng = Rng(seed);
        let c = config(4, 3000);
        let (mut tx, mut rx) = (Encoder::new(c), Decoder::new(c));
        let mut state = Vec::new();
        let mut deltas = 0;
        for _ in 0..600 {
            edit(&mut state, 3000, &mut rng);
            let out = tx.encode(&state).unwrap();
            assert!(out.payload().len() <= 5 + state.len(), "worse than full");
            deltas += usize::from(out.baseline().is_some());
            let got = rx.decode(out.payload()).unwrap();
            assert_eq!(got.state, state);
            tx.acknowledge(&got.ack);
        }
        assert!(deltas > 200, "seed {seed} only {deltas}");
    }
}

#[test]
fn extreme_sizes_round_trip() {
    let c = config(2, MAX_SNAPSHOT);
    let (mut tx, mut rx) = (Encoder::new(c), Decoder::new(c));
    let mut state = vec![3; MAX_SNAPSHOT];
    deliver(&mut tx, &mut rx, &state);
    // Unchanged: one copy run with a three byte length.
    let same = tx.encode(&state).unwrap();
    assert_eq!(same.payload().len(), 16);
    rx.decode(same.payload()).unwrap();
    // Every byte changed: a delta would not be smaller.
    state.fill(4);
    let all = tx.encode(&state).unwrap();
    assert_eq!(all.baseline(), None);
    assert_eq!(rx.decode(all.payload()).unwrap().state, state);
    for len in [0, 1, 127, 128, 16383, 16384, MAX_SNAPSHOT, 0] {
        state.resize(len, 9);
        deliver(&mut tx, &mut rx, &state);
    }
}

#[test]
fn oversize_is_reported_not_truncated() {
    let c = config(4, 4000);
    let (mut tx, mut rx) = (Encoder::new(c), Decoder::new(c));
    assert_eq!(
        tx.encode(&[0; 4001]).unwrap_err(),
        Oversize {
            len: 4001,
            limit: 4000
        }
    );
    assert_eq!(tx.retained(), 0);
    let state = vec![5; 4000];
    let big = tx.encode(&state).unwrap();
    assert_eq!(big.id(), 0, "a refused state consumes no id");
    let over = Oversize {
        len: 4005,
        limit: MAX_PAYLOAD,
    };
    assert_eq!(big.datagram(usize::MAX), Err(over));
    assert_eq!(big.payload().len(), 4005);
    let profile = velark::profile::Profile::GAME_STATE;
    let now = std::time::Instant::now();
    assert!(profile.packet(1, big.payload(), now).is_none());
    // The same bytes over a reliable path establish the baseline.
    let got = rx.decode(big.payload()).unwrap();
    assert_eq!(tx.acknowledge(&got.ack), Ack::Advanced);
    let small = tx.encode(&state).unwrap();
    let bytes = small.datagram(MAX_PAYLOAD).unwrap();
    assert!(profile.packet(1, bytes, now).is_some());
    assert_eq!(rx.decode(bytes).unwrap().state, state);
    // The limit is exact.
    let n = small.payload().len();
    assert!(small.datagram(n).is_ok());
    assert!(small.datagram(n - 1).is_err());
}

/// Game-like traffic that deltas well: small overwrites, an occasional length
/// change at the end and, rarely, an arbitrary edit that shifts everything.
fn drift(state: &mut Vec<u8>, max: usize, rng: &mut Rng) {
    if rng.chance(2) {
        edit(state, max, rng);
    }
    if rng.chance(10) {
        let len = (state.len() + rng.below(41)).saturating_sub(20);
        state.resize(len.clamp(100, max), rng.next() as u8);
    }
    for _ in 0..1 + rng.below(4) {
        let at = rng.below(state.len().max(1));
        for byte in state.iter_mut().skip(at).take(1 + rng.below(4)) {
            *byte = rng.next() as u8;
        }
    }
}

struct Link {
    queue: Vec<(usize, Vec<u8>)>,
    loss: usize,
}
impl Link {
    fn send(&mut self, tick: usize, bytes: &[u8], rng: &mut Rng) {
        // Up to two copies, each delayed independently, so they reorder.
        for _ in 0..1 + usize::from(rng.chance(15)) {
            if !rng.chance(self.loss) {
                self.queue.push((tick + rng.below(9), bytes.to_vec()));
            }
        }
    }
    fn arrived(&mut self, tick: usize) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        self.queue.retain(|(at, bytes)| {
            if *at <= tick {
                out.push(bytes.clone());
                false
            } else {
                true
            }
        });
        out
    }
}

/// Runs lossy traffic with blackouts, then heals the link and checks convergence.
fn simulate(seed: u64, window: usize, loss: usize, first: u32) -> (usize, usize) {
    let mut rng = Rng(seed);
    let c = config(window, 600);
    let (mut tx, mut rx) = (Encoder::with_first_id(c, first), Decoder::new(c));
    let mut down = Link {
        queue: Vec::new(),
        loss,
    };
    let mut up = Link {
        queue: Vec::new(),
        loss,
    };
    let mut state = vec![0; 200];
    let mut sent = HashMap::new();
    // Accepted snapshots, and how many of those arrived as deltas.
    let (mut accepted, mut deltas, mut last) = (0, 0, None::<u32>);
    // The last ten ticks send nothing and drain what is still in flight.
    for tick in 0..6010 {
        // Blackouts of one or both directions, longer than the window.
        let phase = tick % 1500;
        down.loss = if (300..450).contains(&phase) {
            100
        } else {
            loss
        };
        up.loss = if (350..700).contains(&phase) {
            100
        } else {
            loss
        };
        if tick >= 5900 {
            (down.loss, up.loss) = (0, 0);
        }
        if tick < 6000 {
            drift(&mut state, 600, &mut rng);
            let out = tx.encode(&state).unwrap();
            sent.insert(out.id(), state.clone());
            down.send(tick, out.payload(), &mut rng);
        }
        for bytes in down.arrived(tick) {
            match rx.decode(&bytes) {
                Ok(got) => {
                    assert_eq!(got.state, sent[&got.id], "seed {seed} desync");
                    if let Some(last) = last {
                        assert!((1..1 << 31).contains(&got.id.wrapping_sub(last)));
                    }
                    last = Some(got.id);
                    deltas += usize::from(bytes[0] == 0x11);
                    accepted += 1;
                    up.send(tick, &got.ack, &mut rng);
                }
                // With equal windows, loss alone never loses a baseline.
                Err(e) => assert_eq!(e, Rejected::Stale, "seed {seed} tick {tick}"),
            }
        }
        for bytes in up.arrived(tick) {
            assert!(!matches!(
                tx.acknowledge(&bytes),
                Ack::Malformed | Ack::Resync
            ));
        }
        assert!(tx.retained() <= window && tx.retained_bytes() <= window * 600);
        assert!(rx.retained() <= window && rx.retained_bytes() <= window * 600);
    }
    let newest = first.wrapping_add(5999);
    assert_eq!(last, Some(newest), "did not recover");
    (accepted, deltas)
}

#[test]
fn heavy_loss_reorder_and_duplication() {
    for seed in 1..=4 {
        for (window, loss) in [(1, 10), (8, 40), (32, 10), (64, 70)] {
            let (accepted, deltas) = simulate(seed, window, loss, 0);
            println!("window={window} loss={loss} accepted={accepted} deltas={deltas}");
            assert!(accepted > 1000, "{seed} {window} {loss}: {accepted}");
            // Smaller windows cannot span the delay and mostly send full.
            if window >= 32 {
                assert!(
                    deltas > accepted / 2,
                    "{seed} {window} {loss}: {deltas}/{accepted}"
                );
            }
        }
    }
}

#[test]
fn heavy_loss_across_wraparound() {
    for seed in 5..=8 {
        let (accepted, deltas) = simulate(seed, 32, 30, u32::MAX - 100);
        assert!(
            accepted > 1000 && deltas > accepted / 2,
            "{deltas}/{accepted}"
        );
    }
}

#[test]
fn recovers_after_total_loss() {
    let c = config(16, 100);
    let (mut tx, mut rx) = (Encoder::new(c), Decoder::new(c));
    let mut state = vec![0; 100];
    deliver(&mut tx, &mut rx, &state);
    // Everything lost for far longer than the window.
    for i in 0..1000 {
        state[0] = i as u8;
        tx.encode(&state).unwrap();
    }
    let out = tx.encode(&state).unwrap();
    assert_eq!(out.baseline(), None);
    assert_eq!(rx.decode(out.payload()).unwrap().state, state);
}

#[test]
fn the_window_edge_is_safe_on_both_ends() {
    let window = 8;
    let c = config(window, 100);
    for lost in 0..=window + 1 {
        let (mut tx, mut rx) = (Encoder::new(c), Decoder::new(c));
        let state = vec![1; 100];
        deliver(&mut tx, &mut rx, &state);
        for _ in 0..lost {
            tx.encode(&state).unwrap();
        }
        let out = tx.encode(&state).unwrap();
        assert_eq!(out.baseline().is_some(), lost < window, "lost {lost}");
        assert_eq!(rx.decode(out.payload()).unwrap().state, state);
        // Its ack is lost. The old baseline must be present or unused.
        let out = tx.encode(&state).unwrap();
        assert_eq!(out.baseline().is_some(), lost + 1 < window, "lost {lost}");
        assert_eq!(rx.decode(out.payload()).unwrap().state, state);
    }
}

#[test]
fn a_restarted_receiver_asks_for_a_full_snapshot() {
    let c = config(16, 100);
    let (mut tx, mut rx) = (Encoder::new(c), Decoder::new(c));
    let state = vec![1; 100];
    deliver(&mut tx, &mut rx, &state);
    let mut rx = Decoder::new(c);
    let out = tx.encode(&state).unwrap();
    let err = rx.decode(out.payload()).unwrap_err();
    assert_eq!(err, Rejected::MissingBaseline(0));
    assert_eq!(rx.retained(), 0);
    let reply = err.reply().unwrap();
    assert_eq!(reply, [0x13, 0, 0, 0, 0]);
    assert_eq!(tx.acknowledge(&reply), Ack::Resync);
    assert_eq!(tx.acknowledge(&reply), Ack::Stale);
    assert_eq!(tx.baseline(), None);
    let got = deliver(&mut tx, &mut rx, &state);
    // A late copy of the request cannot discard the new baseline.
    assert_eq!(tx.acknowledge(&reply), Ack::Stale);
    assert_eq!(tx.baseline(), Some(got.id));
}

#[test]
fn a_smaller_receiver_window_still_converges() {
    let (mut tx, mut rx) = (Encoder::new(config(32, 100)), Decoder::new(config(2, 100)));
    let state = vec![1; 100];
    deliver(&mut tx, &mut rx, &state);
    for _ in 0..2 {
        let got = rx.decode(tx.encode(&state).unwrap().payload()).unwrap();
        assert_eq!(got.state, state); // acks lost
    }
    let err = rx.decode(tx.encode(&state).unwrap().payload()).unwrap_err();
    assert_eq!(err, Rejected::MissingBaseline(0));
    assert_eq!(tx.acknowledge(&err.reply().unwrap()), Ack::Resync);
    deliver(&mut tx, &mut rx, &state);
}

#[test]
fn hostile_acks() {
    let c = config(4, 100);
    let (mut tx, mut rx) = (Encoder::new(c), Decoder::new(c));
    let ack = |id: u32, sum: u32| [&[0x12], &id.to_be_bytes()[..], &sum.to_be_bytes()].concat();
    let state = [6; 50];
    let sum = fnv(&state);
    assert_eq!(tx.acknowledge(&ack(0, sum)), Ack::Unknown, "nothing sent");
    let first = deliver(&mut tx, &mut rx, &state);
    for _ in 0..4 {
        tx.encode(&state).unwrap();
    }
    assert_eq!(tx.baseline(), None, "evicted");
    assert_eq!(tx.acknowledge(&first.ack), Ack::Unknown);
    for never in [5, 6, 1000, u32::MAX] {
        assert_eq!(tx.acknowledge(&ack(never, sum)), Ack::Unknown);
    }
    assert_eq!(tx.acknowledge(&ack(3, sum ^ 1)), Ack::Unknown);
    assert_eq!(tx.acknowledge(&ack(3, sum)), Ack::Advanced);
    assert_eq!(tx.acknowledge(&ack(3, sum)), Ack::Stale);
    assert_eq!(tx.acknowledge(&ack(2, sum)), Ack::Stale);
    for bad in [
        &[][..],
        &[0x12],
        &ack(4, sum)[..8],
        &[ack(4, sum), vec![0]].concat(),
        &[0x13, 0, 0, 0],
        &[0x13, 0, 0, 0, 3, 0],
        &full(4, &state),
    ] {
        assert_eq!(tx.acknowledge(bad), Ack::Malformed, "{bad:?}");
    }
    assert_eq!(tx.acknowledge(&[0x13, 0, 0, 0, 2]), Ack::Stale);
    assert_eq!(tx.baseline(), Some(3));
}

#[test]
fn an_old_ack_cannot_name_a_new_snapshot_after_the_counter_repeats() {
    // Two incarnations of the same ids stand in for a full counter cycle.
    let c = config(4, 100);
    let (mut old, mut rx) = (Encoder::new(c), Decoder::new(c));
    let stale = deliver(&mut old, &mut rx, b"before").ack;
    let mut tx = Encoder::new(c);
    tx.encode(b"after!").unwrap();
    assert_eq!(tx.acknowledge(&stale), Ack::Unknown);
    assert_eq!(tx.baseline(), None);
}

#[test]
fn an_evicted_baseline_is_forgotten() {
    // With a window of one, an ack is only usable until the next encode.
    let c = config(1, 100);
    let (mut tx, mut rx) = (Encoder::new(c), Decoder::new(c));
    deliver(&mut tx, &mut rx, &[1; 100]);
    assert_eq!(tx.encode(&[1; 100]).unwrap().baseline(), Some(0));
    assert_eq!(tx.baseline(), None);
    assert_eq!(tx.acknowledge(&[0x13, 0, 0, 0, 0]), Ack::Stale);
}

#[test]
fn hostile_deltas() {
    let c = config(8, 64);
    let mut rx = Decoder::new(c);
    let base = [1; 32];
    rx.decode(&full(10, &base)).unwrap();
    let mut want = base;
    want[31] = 2;
    let sum = fnv(&want);
    let good: &[u8] = &[31, 1, 2];
    let bad_ops: &[&[u8]] = &[
        &[],
        &[31],
        &[31, 1],
        &[31, 1, 2, 0],            // trailing byte
        &[33],                     // copy past the output
        &[31, 2, 2, 2],            // literal past the output
        &[31, 0],                  // empty literal
        &[0, 0],                   // empty literal at the start
        &[30, 1, 1, 0, 1, 2],      // empty copy between literals
        &[0x9f, 0x00, 1, 2],       // non-minimal length
        &[0x9f, 0x80, 0x00, 1, 2], // non-minimal, three bytes
        &[0x80, 0x80, 0x80, 0x00], // too long
        &[0xff, 0xff, 0x7f],       // huge copy
        &[0, 0xff, 0xff, 0x7f],    // huge literal
    ];
    for ops in bad_ops {
        assert_eq!(
            rx.decode(&delta(11, 1, 32, sum, ops)).unwrap_err(),
            Rejected::Malformed,
            "{ops:?}"
        );
    }
    // A copy may not read past the baseline even when the output is longer.
    let long = delta(11, 1, 40, 0, &[40]);
    assert_eq!(rx.decode(&long).unwrap_err(), Rejected::Malformed);
    let cases = [
        (delta(11, 0, 32, sum, good), Rejected::Malformed),
        (delta(11, 1025, 32, sum, good), Rejected::Malformed),
        (delta(11, 1, 65, sum, good), Rejected::TooLarge),
        (delta(11, 1, u16::MAX, sum, good), Rejected::TooLarge),
        (delta(11, 2, 32, sum, good), Rejected::MissingBaseline(9)),
        (delta(11, 1, 32, sum ^ 1, good), Rejected::Checksum(10)),
        (delta(10, 1, 32, sum, good), Rejected::Stale),
        (delta(9, 1, 32, sum, good), Rejected::Stale),
        (full(10, &want), Rejected::Stale),
        (full(10u32.wrapping_add(1 << 31), &want), Rejected::Stale),
        (full(11, &[0; 65]), Rejected::TooLarge),
        (vec![0x12, 0, 0, 0, 0], Rejected::Malformed),
    ];
    for (bytes, why) in cases {
        assert_eq!(rx.decode(&bytes).unwrap_err(), why, "{bytes:?}");
    }
    let whole = delta(11, 1, 32, sum, good);
    for cut in 0..whole.len() {
        assert_eq!(rx.decode(&whole[..cut]).unwrap_err(), Rejected::Malformed);
    }
    assert_eq!(Rejected::Malformed.reply(), None);
    assert_eq!(Rejected::TooLarge.reply(), None);
    assert_eq!(Rejected::Stale.reply(), None);
    // None of the rejections changed the decoder.
    assert_eq!(rx.retained(), 1);
    assert_eq!(rx.decode(&whole).unwrap().state[..], want[..]);
}

#[test]
fn damaged_payloads_stay_within_bounds() {
    let mut rng = Rng(99);
    let c = config(8, 500);
    let mut tx = Encoder::new(c);
    let mut rx = Decoder::new(c);
    let mut state = vec![0; 300];
    let (mut malformed, mut mismatched) = (0, 0);
    for round in 0..20_000 {
        drift(&mut state, 500, &mut rng);
        let out = tx.encode(&state).unwrap();
        let mut bytes = out.payload().to_vec();
        for _ in 0..1 + rng.below(3) {
            let at = rng.below(bytes.len());
            match rng.below(3) {
                // The id is left alone so later payloads are not all stale.
                0 if !(1..5).contains(&at) => bytes[at] ^= 1 << rng.below(8),
                1 => bytes.truncate(at.max(5)),
                _ => bytes.push(rng.next() as u8),
            }
        }
        match rx.decode(&bytes) {
            Ok(got) => assert!(got.state.len() <= 500, "round {round}"),
            Err(Rejected::Malformed) => malformed += 1,
            Err(Rejected::Checksum(_)) => mismatched += 1,
            Err(_) => {}
        }
        assert!(rx.retained() <= 8 && rx.retained_bytes() <= 8 * 500);
        // Keep real baselines flowing so deltas get damaged too.
        match rx.decode(out.payload()) {
            Ok(got) => drop(tx.acknowledge(&got.ack)),
            Err(e) => drop(e.reply().map(|reply| tx.acknowledge(&reply))),
        }
        if rng.chance(1) {
            rx = Decoder::new(c);
        }
    }
    assert!(
        malformed > 1000 && mismatched > 100,
        "{malformed} {mismatched}"
    );
    for _ in 0..20_000 {
        let noise: Vec<u8> = (0..rng.below(64)).map(|_| rng.next() as u8).collect();
        let _ = rx.decode(&noise);
        let _ = tx.acknowledge(&noise);
    }
}

#[test]
fn debug_output_hides_state() {
    let c = config(4, 100);
    let (mut tx, mut rx) = (Encoder::new(c), Decoder::new(c));
    let out = tx.encode(b"secret").unwrap();
    let got = rx.decode(out.payload()).unwrap();
    let text = format!("{out:?} {got:?} {tx:?} {rx:?}");
    assert!(
        !text.contains("secret") && !text.contains("115, 101"),
        "{text}"
    );
}

#[tokio::test]
async fn snapshots_and_acks_cross_a_real_connection() {
    use std::time::{Duration, Instant};
    use velark::{
        profile::{Map, Profile},
        session::{Event, payload_limit, split},
        transport::{Client, Listener},
    };
    let (a, b) = (common::identity(), common::identity());
    let (a_roots, b_roots) = (a.chain.clone(), b.chain.clone());
    let addr = "127.0.0.1:0".parse().unwrap();
    let client = Client::bind(addr, a, b_roots).unwrap();
    let listener = Listener::bind(addr, b, a_roots).unwrap();
    let (a, b) = tokio::join!(
        client.connect(listener.local_addr().unwrap(), "localhost"),
        tokio::time::timeout(Duration::from_secs(8), listener.accept())
    );
    let (a, b) = (a.unwrap(), b.unwrap().unwrap());
    let limit = payload_limit(&a).unwrap();
    let (mut server, mut server_in) = split(a);
    let (mut peer, mut peer_in) = split(b);
    let mut map = Map::default();
    map.set(1, Some(Profile::GAME_STATE));
    map.set(2, Some(Profile::GAME_STATE));
    let c = config(32, 900);
    let (mut tx, mut rx) = (Encoder::new(c), Decoder::new(c));
    let mut state = vec![0; 900];
    for step in 0..3 {
        state[step] = 1;
        let out = tx.encode(&state).unwrap();
        let bytes = out.datagram(limit).unwrap();
        if step == 0 {
            server.send(1, Profile::GAME_STATE.mode, bytes).unwrap();
        } else {
            assert!(bytes.len() < 32);
            let pending = Profile::GAME_STATE
                .packet(1, bytes, Instant::now())
                .unwrap();
            assert!(server.send_pending(pending).await.unwrap().is_some());
        }
        let wait = Duration::from_secs(2);
        let event = tokio::time::timeout(wait, peer_in.recv_checked(&map)).await;
        let Event::Data(message) = event.unwrap().unwrap() else {
            panic!("snapshot rejected")
        };
        let got = rx.decode(&message.payload).unwrap();
        assert_eq!(got.state, state);
        peer.send(2, Profile::GAME_STATE.mode, &got.ack).unwrap();
        let event = tokio::time::timeout(wait, server_in.recv_checked(&map)).await;
        let Event::Data(message) = event.unwrap().unwrap() else {
            panic!("ack rejected")
        };
        assert_eq!(tx.acknowledge(&message.payload), Ack::Advanced);
    }
}

const ENTITIES: usize = 256;
const RECORD: usize = 16;

/// Synthetic records: id, x, y, heading and health, all fixed width.
fn world(rng: &mut Rng) -> Vec<[u8; RECORD]> {
    (0..ENTITIES as u32)
        .map(|id| {
            let mut e = [0; RECORD];
            e[..4].copy_from_slice(&id.to_be_bytes());
            e[4..8].copy_from_slice(&(rng.next() as u32 % 1_000_000).to_be_bytes());
            e[8..12].copy_from_slice(&(rng.next() as u32 % 1_000_000).to_be_bytes());
            e[14..16].copy_from_slice(&100u16.to_be_bytes());
            e
        })
        .collect()
}

fn step(world: &mut [[u8; RECORD]], moving: usize, rng: &mut Rng) {
    for e in world {
        if !rng.chance(moving) {
            continue;
        }
        for at in [4, 8] {
            let old = u32::from_be_bytes(e[at..at + 4].try_into().unwrap());
            let new = old.wrapping_add(rng.below(401) as u32).wrapping_sub(200);
            e[at..at + 4].copy_from_slice(&new.to_be_bytes());
        }
        e[12..14].copy_from_slice(&(rng.below(360) as u16).to_be_bytes());
    }
}

/// Mean and largest payload when each ack takes `lag` ticks to arrive.
fn measure(moving: usize, lag: usize, compact: bool) -> (usize, usize) {
    let mut rng = Rng(2024);
    let mut entities = world(&mut rng);
    let c = config(32, ENTITIES * RECORD);
    let (mut tx, mut rx) = (Encoder::new(c), Decoder::new(c));
    let mut acks = std::collections::VecDeque::new();
    let (mut total, mut largest, mut count) = (0, 0, 0);
    for tick in 0..600 {
        step(&mut entities, moving, &mut rng);
        if compact && tick % 10 == 0 {
            // Remove one record and append another, shifting all that follow.
            let gone = entities.remove(rng.below(entities.len()));
            entities.push(gone);
        }
        let out = tx.encode(entities.as_flattened()).unwrap();
        let got = rx.decode(out.payload()).unwrap();
        assert_eq!(got.state, entities.as_flattened());
        acks.push_back(got.ack);
        if acks.len() > lag {
            tx.acknowledge(&acks.pop_front().unwrap());
        }
        if tick >= 100 {
            total += out.payload().len();
            largest = largest.max(out.payload().len());
            count += 1;
        }
    }
    (total / count, largest)
}

/// Run with `-- --nocapture` to see the sizes quoted in docs/snapshot.md.
#[test]
fn size_on_a_synthetic_entity_world() {
    let raw = 5 + ENTITIES * RECORD;
    for compact in [false, true] {
        for moving in [5, 25, 100] {
            for lag in [1, 6] {
                let (mean, largest) = measure(moving, lag, compact);
                println!(
                    "compact={compact} moving={moving}% lag={lag} \
                     full={raw} mean={mean} max={largest}"
                );
                assert!(largest <= raw);
            }
        }
    }
    let (mean, largest) = measure(5, 1, false);
    assert!(
        mean < raw / 10 && largest <= MAX_PAYLOAD,
        "{mean} {largest}"
    );
    let (mean, _) = measure(100, 1, false);
    assert!(mean > MAX_PAYLOAD, "everything moving cannot fit: {mean}");
}
