# The `velark` crate

The first library of this repository. It is built on QUIC, through Quinn, with certificates on both sides. It has its own API and cannot talk to [`velark-kit`](../crates/velark-kit/README.md) and [`velark-native`](../crates/velark-native/README.md), which new programs should use. It is not part of the 0.1 release.

## Try it

Use a current stable Rust toolchain. The examples generate temporary localhost identities in memory and need no external server.

```sh
cargo test --locked
cargo run --locked --release --example realtime
cargo run --locked --release --example latency
cargo run --locked --release --example reconnect
cargo run --locked --release --example replay
cargo run --locked --release --example mixed
cargo run --locked --release --example adaptive
```

The [real-time example](../examples/realtime.rs) sends position snapshots, synthetic mono audio, two-way video payloads and desktop controls. Its final exercise queues audio, video and a cursor update together. The cursor goes first. The example never captures media or injects OS input.

## Choose delivery per channel

| Workload | Delivery | Behavior under pressure |
| --- | --- | --- |
| Game state and absolute pointers | Latest | Replace unsent state and ignore old sequence numbers |
| Voice and independent video frames | Unordered | Apply deadlines and share a reassembly budget across channels |
| Lobby messages and button transitions | Ordered streams | Use separate streams and enforce read and write deadlines |

Each direction supports 256 datagram channels. The six-byte Velark header leaves up to 1100 application bytes subject to path capacity. Applications can choose priorities, lifetimes, queue sizes, pacing and channel permissions. QUIC handles congestion control and transport encryption.

## Integrate

1. Configure a client and listener with distinct identities and explicit trust roots. Check the peer certificate against application policy.
2. Call `session::split` once per connection. Define a `profile::Map` and use `recv_checked` to restrict incoming datagram channels and modes. Use `ControlPolicy::accept_until` to authorize reliable streams and limit message sizes and counts. Validate application payloads separately.
3. Use `Sender::send` for immediate datagrams, `send_until` for bounded local admission, or a `Queue` and `Pacer` for mixed workloads. A successful send cannot guarantee remote delivery.
4. Measure useful delivery with receiver counters and latency samples. Track missing and expired work alongside p95 and p99.
5. Use `recovery` to replace lost connections. See the [reconnect guide](recovery.md).

Read the [channel guide](profiles.md), [wire specification](wire.md), [measurement notes](metrics.md) and [security model](../SECURITY.md). Build the API reference with `cargo doc --locked --no-deps`.

Use `rate` to fit video to a path that slows down and recovers. See [adapting the send rate](adaptive.md).

The [mixed workload](mixed.md) shows what happens to voice and controls when video asks for more than the budget. The [impairment replay](metrics.md#repeatable-impairment-replay) reproduces fixed losses and delays.

`velark` adds a few microseconds to Quinn on loopback, see the [loopback experiment](loopback.md).
