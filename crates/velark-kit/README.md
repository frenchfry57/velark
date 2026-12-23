# velark-kit

A framework on top of [`velark-native`](../velark-native/README.md) for applications in which several people share something live. The [design](../../docs/framework.md) describes the whole plan.

**Only the skeleton exists.** Nodes connect, agree on a version and notice when the other side leaves. Rooms, state, calls and streams are empty places in the code, and a peer that uses them is disconnected.

```rust,no_run
use velark_kit::{Event, Identity, Limits, Node};

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let (server, client) = (Identity::generate()?, Identity::generate()?);
let server_key = server.public();

// The engine only accepts keys that it knows in advance.
let allowed = vec![client.public()];
let mut host = Node::listen("127.0.0.1:0".parse()?, server, allowed, Limits::default()).await?;

let guest = Node::connect(host.local_addr(), server_key, client, Limits::default()).await?;
if let Event::Connected { peer, key } = host.next().await? {
    println!("{peer:?} is here with key {key:02x?}");
}
guest.close().await;
# Ok(())
# }
```

It has the limits of the engine: experimental, unaudited, and never tested on a real network.

## For those who build the parts

| File | Holds |
|---|---|
| `part.rs` | The `Part` trait that every part implements, and `Out`, which collects what it wants to send and report |
| `wire.rs` | Channels, message kinds, reading and writing |
| `hub.rs` | Sessions, the hello, and handing messages to the parts. No I/O and no clock |
| `node.rs` | Runs the hub over a socket in one Tokio task |
| `sim.rs` | Runs several hubs over a simulated network that loses and reorders. For tests |
| `rooms.rs`, `state.rs`, `calls.rs`, `streams.rs` | One part each, still empty |

A part sees a peer from `came` to `gone`, and only in between. Returning `Violation` disconnects the peer that sent the message.
