# Velark

Velark is an encrypted real-time network library for Rust, C, C++, C# and Python: one connection over UDP for games, voice, video, remote desktop and anything else live.

Each kind of data gets the delivery it needs. A player position only matters while it is the newest. Voice is useful in time or not at all. A button press must arrive, in order. None of them waits for another.

> **Experimental.** Nobody independent has audited it, and all cryptography in it is our own code. It has never been tested on a real network, only on loopback, in simulation and between Linux network namespaces. Do not use it for anything sensitive yet. [What stays the same](docs/compatibility.md) between versions, and where it runs.

## Which part you need

| | What it does |
| --- | --- |
| [`velark-kit`](crates/velark-kit/README.md) | **Start here.** Rooms, shared state, calls with an answer, voice and video streams, files. Clients dial again by themselves |
| [`velark-native`](crates/velark-native/README.md) | The transport below, if you want only that: sessions with channels that deliver in their own way each |
| [`velark-c`](crates/velark-c/README.md) | Both for C, C++, C#, Python and whatever else can call a C library |

## A first program

```toml
[dependencies]
velark-kit = { git = "https://github.com/YVL113/velark" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

A server with a room, and a client that enters it and talks. Both are in one program here, and CI runs it as it stands:

```rust
use velark_kit::{Event, Identity, Limits, Node};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Everybody has a key pair. The server lists the public keys that may connect.
    let (server, client) = (Identity::generate()?, Identity::generate()?);
    let server_key = server.public();
    let allowed = vec![client.public()];
    let mut host = Node::listen("127.0.0.1:0".parse()?, server, allowed, Limits::default()).await?;
    let address = host.local_addr();

    tokio::spawn(async move {
        while let Ok(event) = host.next().await {
            match event {
                // What a ticket is and who may enter is up to you.
                Event::JoinRequest(ask) if ask.ticket() == b"let me in" => {
                    if let Ok(room) = ask.accept().await {
                        // Everybody in the room gets this value, also those who come later.
                        let _ = room.set(1, b"red leads").await;
                    }
                }
                Event::JoinRequest(ask) => drop(ask.refuse(1).await),
                Event::Message { room, body, .. } => drop(room.send(&body).await),
                _ => {}
            }
        }
    });

    let mut guest = Node::connect(address, server_key, client, Limits::default()).await?;
    let room = guest.join("lobby", b"let me in").await?;
    room.send(b"hello").await?;
    loop {
        match guest.next().await? {
            Event::State { key, value, .. } => println!("value {key} is now {value:?}"),
            Event::Message { body, .. } => {
                println!("the server says {}", String::from_utf8_lossy(&body));
                break;
            }
            _ => {}
        }
    }
    guest.close().await;
    Ok(())
}
```

The [README of the kit](crates/velark-kit/README.md) goes on with streams, files, lost connections and who may connect. `cargo run --release -p velark-native --example echo` compares the latency of `velark-native` with raw UDP and Quinn on your machine.

## From C, C++, C# and Python

Build the library, or take it from a [release](https://github.com/YVL113/velark/releases) once there is one:

```sh
cargo build --release -p velark-c --features kit
```

| Language | Add to your program | Example |
| --- | --- | --- |
| C, C++ | [`velark.h`](crates/velark-c/include/velark.h), and [`velark_kit.h`](crates/velark-c/include/velark_kit.h) for rooms | [`echo.c`](crates/velark-c/examples/echo.c), [`room.c`](crates/velark-c/examples/room.c) |
| C# | [`Velark.cs`](crates/velark-c/csharp/Velark.cs), and [`VelarkKit.cs`](crates/velark-c/csharp/VelarkKit.cs) for rooms | [`Test.cs`](crates/velark-c/csharp/Test.cs), [`TestKit.cs`](crates/velark-c/csharp/TestKit.cs) |
| Python 3 | [`velark.py`](crates/velark-c/python/velark.py), and [`velark_kit.py`](crates/velark-c/python/velark_kit.py) for rooms | At the top of both files |

Put the library where your program finds it, for Python beside `velark.py`. There are no callbacks: you ask for events, for example once per frame. Unity, Unreal and Godot have not been tried. [More](crates/velark-c/README.md).

## What to expect

* **Sooner over bad connections, for more bandwidth.** On simulated paths with loss, lost messages arrive sooner than with Quinn, ENet and KCP, for 1.1 to 3.7 times their bandwidth. [The comparison](crates/velark-compare/README.md) has all numbers and how to repeat them.
* **Little delay of its own.** An encrypted echo over loopback on one Android phone takes about 0.03 ms, against 0.10 ms with Quinn and 0.02 ms with raw UDP. [The benchmarks](crates/velark-native/docs/benchmark.md).
* **One thread per server.** 384 clients in rooms of 8, all talking, were fine on one desktop PC over loopback, and 512 were too many. [How that was measured](crates/velark-kit/README.md#what-to-expect).
* **The server sees everything.** Traffic is encrypted between a client and the server, not from member to member. Read the [threat model and known gaps](crates/velark-native/docs/protocol.md#threat-model).

Not in it: codecs, capturing sound or pictures, accounts, and finding servers. Browsers are out of reach, because they do not offer raw UDP.

## Also in this repository

| | |
| --- | --- |
| [`velark-demo`](crates/velark-demo/README.md) | A small arena in the terminal that shows the kit in a minute, and a program to start from: `cargo run --release -p velark-demo -- try` |
| [`velark-direct`](crates/velark-direct/README.md) | Finds a direct path between two clients behind home routers, for `velark-kit`. Tried behind Linux routers in CI, not yet in real homes |
| [`velark-portmap`](crates/velark-portmap/README.md) | Asks the home router to forward a port. Not used by the kit, and not yet tried on a real router |
| [`velark-compare`](crates/velark-compare/README.md), [`velark-probe`](crates/velark-probe/README.md) | Measure Velark against other transports, and the connection between two real devices |
| `velark-sys` | System calls and cryptography, with all unsafe code except the pointers of `velark-c`. Depends on nothing |
| [`velark`](docs/quic.md) | The first library, on QUIC through Quinn, with certificates. It has its own API and cannot talk to the others |

[Framework design](docs/framework.md) · [Hours under load](docs/soak.md) · [Protocol](crates/velark-native/docs/protocol.md) · [Security](SECURITY.md) · [Changes](CHANGELOG.md) · [MIT license](LICENSE)
