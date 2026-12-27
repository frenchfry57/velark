# Velark

Velark is a real-time networking library for Rust, growing into a universal framework: one encrypted connection for games, voice, video, remote desktop and anything else live.

Each kind of data gets the delivery it needs. A player position only matters while it is the newest. Voice is useful in time or not at all. A button press must arrive, in order. None of them waits for another.

**Experimental.** It has had no independent security audit and no test on a real network. The API and both protocols can still change. Do not use it for anything sensitive yet.

## What is here

| | Built on | What it does |
| --- | --- | --- |
| `velark` | QUIC, through Quinn, with mutual TLS | The original library: channels, control streams, media, reconnecting |
| [`velark-native`](crates/velark-native/README.md) | Its own protocol directly on UDP | The newer engine: lower latency, repair of lost data, moving between networks |
| [`velark-kit`](crates/velark-kit/README.md) | `velark-native` | The start of the framework. Nodes connect, join rooms and talk in them, ask each other for things, share the state of a room, and send voice and video |
| [`velark-c`](crates/velark-c/README.md) | `velark-native` | The newer engine for C, C++, C#, Python and whatever else can call a C library |
| [`velark-direct`](crates/velark-direct/README.md) | – | Finds a direct path between two devices behind home routers, for `velark-kit`. Tried behind Linux routers in CI, not yet in real homes |
| [`velark-compare`](crates/velark-compare/README.md) | – | Sends the same traffic over `velark-native`, Quinn, ENet, KCP and plain UDP |
| [`velark-probe`](crates/velark-probe/README.md) | `velark-native` | Measures the connection between two real devices, next to plain UDP |
| [`velark-demo`](crates/velark-demo/README.md) | `velark-kit` | A small arena in the terminal that shows it all in a minute, and a program to start from |
| `velark-portmap` | – | Asks the home router to forward a UDP port. Not yet tried on a real router |
| `velark-sys` | – | The system calls and the encryption of `velark-native`, and all unsafe code of the workspace except the pointers of `velark-c`. Depends on nothing |

The two libraries have separate APIs and cannot talk to each other. The plan is a framework on top with **rooms, shared state, remote calls, and direct connections through home routers**. Of it, `velark-kit` has the skeleton, rooms, calls, shared state and streams so far. The [framework design](docs/framework.md) describes the rest.

Browsers are out of reach, because they do not offer raw UDP.

## Try `velark`

Use a current stable Rust toolchain. The examples generate temporary localhost identities in memory and need no external server. For the native engine, see [its own README](crates/velark-native/README.md).

```sh
cargo test --locked
cargo run --locked --release --example realtime
cargo run --locked --release --example latency
cargo run --locked --release --example reconnect
cargo run --locked --release --example replay
cargo run --locked --release --example mixed
cargo run --locked --release --example adaptive
```

The [real-time example](examples/realtime.rs) sends position snapshots, synthetic mono audio, two-way video payloads and desktop controls. Its final exercise queues audio, video and a cursor update together. The cursor goes first. The example never captures media or injects OS input.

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
5. Use `recovery` to replace lost connections. See the [reconnect guide](docs/recovery.md).

Read the [channel guide](docs/profiles.md), [wire specification](docs/wire.md), [measurement notes](docs/metrics.md) and [security model](SECURITY.md). Build the API reference with `cargo doc --locked --no-deps`.

Use `rate` to fit video to a path that slows down and recovers. See [adapting the send rate](docs/adaptive.md).

The [mixed workload](docs/mixed.md) shows what happens to voice and controls when video asks for more than the budget. The [impairment replay](docs/metrics.md#repeatable-impairment-replay) reproduces fixed losses and delays.

## Performance and remaining work

On one Android phone over loopback, a small echo takes about 0.03 ms with `velark-native`, 0.10 ms with Quinn and 0.02 ms with raw UDP. `velark` adds a few microseconds to Quinn. See the [native benchmarks](crates/velark-native/docs/benchmark.md) and the [loopback experiment](docs/loopback.md).

The [transport comparison](crates/velark-compare/README.md) sends game traffic over simulated bad connections. `velark-native` gets lost messages through sooner than Quinn, ENet and KCP there, and uses 1.1 to 3.7 times their bandwidth.

Before a release, follow [security validation](https://github.com/YVL113/velark/issues/9) and [realistic network comparisons](https://github.com/YVL113/velark/issues/10). Applications still need their own codecs, audio loss concealment, authorization, connection discovery and network traversal.

## License

[MIT](LICENSE)
