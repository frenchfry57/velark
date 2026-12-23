# Property tests and fuzzing

Both cover the code that parses or tracks peer input. Passing runs show that no counterexample turned up in the cases tried. They prove nothing beyond that.

## Property tests

```sh
cargo test --locked --test properties
```

The seed is fixed, so every run generates the same cases and a failure repeats. The output shows the shrunk input. No regression files are written. Copy an input worth keeping into an ordinary test.

To try other cases, choose a seed or raise the count. Both variables apply to every property in the file.

```sh
PROPTEST_RNG_SEED=1 cargo test --locked --test properties
PROPTEST_CASES=20000 cargo test --locked --release --test properties
```

| Module | Claim checked |
| --- | --- |
| `wire` | The datagram parser accepts exactly the set in the [wire specification](wire.md) and round trips it. Record prefixes are checked over every value |
| `sequence` | Latest trackers, gap counts and both decoders follow serial arithmetic across wraparound. Channels stay separate and forbidden datagrams leave no history |
| `media` | Chunk parsing and splitting. Reordered, repeated and lost parts give the original or nothing. Shared budget credit matches a model after every call |
| `queue` | Admissions, order, expiry, cancellation, reserves and pacing match a model. No expired item is popped |
| `pacing` | Pacer and Ingress never exceed the burst plus the rate in any window |
| `playout` | Admissions, ticks, skips and stored blocks match a model |
| `records` | Over loopback sessions, reliable readers return exactly the records the specification and policy allow, and a recovery host accepts only a single snapshot record within its limit. A peer close code decides reconnection as documented |

## Fuzz targets

The targets need a nightly toolchain and [cargo-fuzz](https://github.com/rust-fuzz/cargo-fuzz). The crate in `fuzz/` has its own workspace and lock file, so stable builds of Velark ignore it.

```sh
rustup toolchain install nightly
cargo install cargo-fuzz --locked
cargo +nightly fuzz run datagram -- -max_total_time=60
cargo +nightly fuzz run media -- -max_total_time=60
cargo +nightly fuzz run queue -- -max_total_time=60
```

| Target | Input |
| --- | --- |
| `datagram` | A run of raw datagrams through the parser and both decoders |
| `media` | Raw and well formed chunks into three reassemblers sharing a budget, plus a playout buffer |
| `queue` | A sequence of queue operations, including reserves, pacing and expiry |

Corpora and crash inputs stay under `fuzz/corpus/` and `fuzz/artifacts/`, which git ignores. Replay a crash with `cargo +nightly fuzz run <target> <path>`.

## Not covered

QUIC, TLS and the handshake belong to Quinn and rustls and are not fuzzed here. The async send and receive paths, including the rate check inside `GuardedReceiver`, are outside these tests apart from the record reader. The record reader has a property test but no fuzz target, because it needs a live stream. Recovery timing, backoff and session replacement have their own tests and are not covered here. The workspace crates under `crates/` are outside these tests. Sender counter wraparound needs 2^32 sends and is not exercised.
