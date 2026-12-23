# velark-native

An experimental encrypted UDP transport for games, voice, video and remote
desktop, intended as a possible second engine for Velark. It does not use QUIC.

**Unaudited.** Read the [protocol and threat model](docs/protocol.md), including
its list of known gaps, before relying on it for anything.

* Mutual authentication with pinned X25519 keys (Noise IK through `snow`),
  AES-256-GCM through `ring`, automatic rekeying and replay protection.
* Unordered, latest-wins and reliable-ordered channels that do not block each other.
* Sessions survive a change of client address, such as Wi-Fi to mobile data. The
  new address is validated first.
* Repair of lost messages while they are still useful: retransmission, Reed-Solomon
  parity and sums over small messages, chosen from measured loss and paid for from the
  congestion window.
  `ChannelConfig::repair(false)` turns it off per channel, `max_age` sets the deadline.
* Bulk data fills the datagrams that the path carries, found by padded probes.
* Optionally the first message travels with the handshake, with weaker protection. See
  `Endpoint::connect_early` before using it.
* A sans-I/O `Endpoint`, with thin blocking and Tokio drivers that add no
  background tasks. An uncongested message is encrypted and sent before `send`
  returns.

```rust,no_run
use std::time::Duration;
use velark_native::{ChannelConfig, Config, Event, Identity, net::Socket};

# fn load() -> [u8; 32] { [1; 32] }
# fn main() -> Result<(), Box<dyn std::error::Error>> {
let channels = vec![
    ChannelConfig::latest(1).priority(0), // positions, pointer
    ChannelConfig::reliable(2),           // chat, button presses
];
let me = Identity::from_private(load());
let server_key = Identity::from_private(load()).public(); // provisioned out of band
let config = Config::new(me, channels);
let (mut socket, session) =
    Socket::connect("0.0.0.0:0".parse()?, "192.0.2.1:7000".parse()?, server_key, config)?;
socket.send(session, 1, b"x=1 y=2")?;
loop {
    // Protocol timers run inside `poll`, so keep calling it.
    socket.poll(Duration::from_millis(100), |event| {
        if let Event::Message { channel, payload, .. } = event {
            println!("{channel}: {payload:?}");
        }
    })?;
}
# }
```

A server uses `Socket::listen` with `Config::allow` for each client key. Do no
slow work in the event callback: hand payloads off instead.

`cargo run --release -p velark-native --example echo` compares latency with raw
UDP, Quinn and Velark. `--example load` measures throughput and many sessions, and
`--example costs` breaks the overhead down. Results, loss simulations and
their conditions are in [docs/benchmark.md](docs/benchmark.md). A comparison
with Quinn and ENet on lossy paths is in [velark-compare](../velark-compare/README.md).
