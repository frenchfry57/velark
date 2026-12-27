# velark-kit

A framework on top of [`velark-native`](../velark-native/README.md) for applications in which several people share something live. The [design](../../docs/framework.md) describes the whole plan.

**Rooms, calls, shared state and streams are built, and a client dials again after a lost session.** Nodes connect, agree on a version and notice when the other side leaves. Clients join rooms and talk in them, and both sides can ask each other for something and get an answer. The server gives a room values, and every member ends up with them. Members open voice and video streams, which the server passes on to the others. Both sides learn how good the connection is, and a sender of video learns what bit rate it can have.

```rust,no_run
use velark_kit::{Event, Identity, Limits, Node};

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let (server, client) = (Identity::generate()?, Identity::generate()?);
let server_key = server.public();

// Only the owners of these keys get in. `allow` and `revoke` change them later.
let allowed = vec![client.public()];
let mut host = Node::listen("127.0.0.1:0".parse()?, server, allowed, Limits::default()).await?;

let guest = Node::connect(host.local_addr(), server_key, client, Limits::default()).await?;
if let Event::Connected { peer, key } = host.next().await? {
    println!("{peer:?} is here with key {key:02x?}");
}

// The application of the server decides who may enter.
let (lobby, served) = tokio::join!(guest.join("lobby", b"a ticket"), async {
    loop {
        if let Event::JoinRequest(ask) = host.next().await? {
            break Ok::<_, Box<dyn std::error::Error>>(ask.accept().await?);
        }
    }
});
lobby?.send(b"hello").await?;
if let Event::Message { room, from, body } = host.next().await? {
    room.send_to_others(from, &body).await?;
}
guest.close().await;
# Ok(())
# }
```

## Which one for which data

| You have | Use | Why |
| --- | --- | --- |
| Chat, commands, anything under 64 kB that must arrive | `room.send` | In order, once |
| A question with an answer | `node.call` | Runs at most once. Calls made at the same time may arrive in any order |
| Values that everybody should agree on: scores, doors, settings | `room.set` on the server | Everybody ends up with the newest |
| The same for some of them: cards in a hand, who is near | `room.set_for` on the server | Nobody else learns of it |
| Positions, pointers, input, sensors | a stream of `StreamKind::Data` | At once or not at all |
| Voice | a stream of `StreamKind::Voice` | Played evenly |
| Video, a screen | a stream of `StreamKind::Video` | The newest wins, nothing waits |
| Files, pictures, recordings, anything large or without a known end | `node.open_pipe` | All of it or an error |

A server hears streams of data and has its own, see [A server that decides](#a-server-that-decides).

`StreamKind::Data` hands over every piece as soon as it arrives, up to 16 KiB less 21 bytes. A piece may be missing or come after a later one; `Frame::number` tells the order. `open_stream` fails with `Unsupported` if the server is older than this, and members with an older version do not hear of the stream.

Two things that are easy to miss:

* **A room ends when the last member leaves, and its state with it.** The next one to join makes a new room without any values. A server that keeps them for longer sets them again when `Room::number` has changed.
* **The application of the server does not see the frames of streams** unless it asks for them with `Room::hear`. And a frame may be missing, so what has to arrive goes with `room.send` or `node.call`.

## A server that decides

In many games and in control systems clients only say what they want, and the server says what happens. Both are of use at once or not at all, so they belong in streams of data:

```rust,no_run
use std::{collections::HashMap, time::Duration};
use velark_kit::{Event, Hear, Node, StreamKind};

# fn step(input: &[u8]) -> Vec<u8> { input.to_vec() }
# async fn example(mut server: Node) -> Result<(), Box<dyn std::error::Error>> {
let mut players = HashMap::new();
loop {
    match server.next().await? {
        Event::JoinRequest(ask) => {
            let room = ask.accept().await?;
            // What members send comes here, and to nobody else.
            room.hear(StreamKind::Data, Hear::Alone).await?;
        }
        Event::MemberJoined { room, member, .. } => {
            // Only this member hears what is said here. `open_stream` is for the whole room.
            let view = room.open_stream_to(member, StreamKind::Data).await?;
            players.insert(member, view);
        }
        Event::Stream { from, frame, .. } => {
            let what_it_sees = step(&frame.data);
            if let Some(view) = players.get(&from) {
                // It fails for a member that has just left.
                let _ = view.push(Duration::ZERO, &what_it_sees);
            }
        }
        Event::MemberLeft { member, .. } => drop(players.remove(&member)),
        _ => {}
    }
}
# }
```

* **Clients see `MemberId::SERVER`** as the sender. Those of an earlier version understand it too, if they know the kind of the stream.
* **To many at once**, use `push_wait`. `push` drops a piece when 256 requests wait for the node.
* **A server that is slow to call `next`** loses the oldest pieces, of 64 for each client and 4096 in all. A client that sends too much only loses its own.
* `Hear::Too` passes it on to the other members as well.
* `hear` works for voice and video as well, to record or check them. They come as they arrive.
* A server cannot send video.

What a client presses and what comes back for it, 60 times a second each way, simulated with random loss. The same in room messages, where a lost one holds up those after it, and in streams:

| Round trip | Loss | Messages, p99 / p99.9 | Streams, p99 / p99.9 |
| --: | --: | --: | --: |
| 20 ms | 0 % | 20 / 20 ms | 20 / 20 ms |
| 20 ms | 2 % | 21 / 46 ms | 21 / 46 ms |
| 40 ms | 5 % | 69 / 89 ms | 43 / 89 ms |
| 60 ms | 2 % | 64 / 126 ms | 64 / 80 ms |
| 60 ms | 10 % | 96 / 137 ms | 71 / 105 ms |
| 120 ms | 5 % | 229 / 283 ms | 126 / 149 ms |

`cargo test -p velark-kit --release --lib report_input -- --ignored --nocapture` prints more, also what it costs: with loss about two thirds more packets than without this protection, and none without loss.

## State that not everybody may see

A client can show its user whatever it was sent, also what the game hides. So do not send it:

```rust,no_run
# use velark_kit::{MemberId, Room};
# async fn example(room: Room, ann: MemberId, bob: MemberId, x: &[u8]) -> Result<(), Box<dyn std::error::Error>> {
room.set_for(7, x, &[ann]).await?; // Only Ann has it.
room.set_for(7, x, &[ann, bob]).await?; // Bob came near. Nothing is sent to Ann.
room.set_for(7, x, &[bob]).await?; // Ann sees it removed.
room.set(7, x).await?; // Now it is for everybody.
# Ok(())
# }
```

* **Every call names everybody it is for.** `set` always means all, so a key does not stay private by itself.
* **The others get nothing**, not even a packet at that moment. They could tell from the version in their next update how many changes there were in all rooms, but not of what.
* **Somebody who joins, or joins again after a lost session, has a new `MemberId`** and is on no list. Call it again on `Event::MemberJoined`.
* It works with clients of any earlier version. To them a key appears and is removed.

It also saves most of the traffic of a large room. Things that move about, each a key of 20 bytes set 20 times a second, sent to all or to the tenth of the room that is near:

| Members | Things | To each, all / near | From the server, all / near | Its processor, all / near |
| --: | --: | --: | --: | --: |
| 20 | 20 | 10.9 / 2.1 kB/s | 217 / 43 kB/s | 0.1 % / 0.1 % |
| 100 | 100 | 52.5 / 5.5 kB/s | 5246 / 547 kB/s | 0.8 % / 0.9 % |
| 100 | 1000 | 520.9 / 44.4 kB/s | 52092 / 4435 kB/s | 9.1 % / 11.9 % |
| 300 | 300 | 156.5 / 13.8 kB/s | 46938 / 4125 kB/s | 6.0 % / 10.8 % |

Counted without the headers of packets. The share of one core includes finding out who is near, and not the encryption and sending, which shrink with the traffic. `cargo test -p velark-kit --release --lib report_state -- --ignored --nocapture` prints it.

## Video and how good the connection is

```rust,no_run
use std::time::Duration;
use velark_kit::{Event, FrameKind, Node, Room, StreamKind};

# async fn example(mut node: Node, room: Room) -> Result<(), Box<dyn std::error::Error>> {
let camera = room.open_stream(StreamKind::Video).await?;
let mut key = true;
loop {
    let kind = if std::mem::take(&mut key) { FrameKind::Key } else { FrameKind::Delta };
    // Encode for `camera.bitrate()` bits a second.
    camera.push_video(Duration::from_millis(0), kind, &[0; 1000])?;
    match node.next().await? {
        Event::Bitrate { bits_per_second, .. } => println!("encode at {bits_per_second}"),
        Event::KeyFrameWanted { .. } => key = true,
        Event::Quality { quality, .. } => println!("connection is {:?}", quality.grade),
        _ => {}
    }
}
# }
```

* **Bit rate.** `Stream::bitrate` is what the way to the server and on to the listeners can carry, between `Limits::video_floor` and `video_ceiling` (0.1 and 8 Mbit/s; it starts at 1 Mbit/s). It falls fast and rises slowly, about 8 % a second. The slowest fifth of the listeners is left out, see [the design](../../docs/framework.md#bit-rate). The server has to be new enough, else only the way to the server counts.
* **Frames that build on others.** Send them with `push_video` and nobody is shown a delta frame whose reference is missing. Answer `KeyFrameWanted` with a key frame. Plain `push` works as before.
* **Quality.** `Node::quality(peer)`, or `server_quality` on a client, gives round trip, its variation, loss and drops of the last five seconds, and a grade: good, fair or poor. `Event::Quality` says when the grade changes. Loss is of what this side sends, so a client that only watches learns little from it. `stats` and `server_stats` give the engine's counters behind it.
* **Incoming streams.** `room.stream_stats(member, stream)` counts frames played, late, lost and held back, and gives the delay of the jitter buffer.

## Files, pictures and everything else that is large

A room message holds 64,000 bytes and a call 60,000. For more there are pipes. A pipe carries bytes of any number between a client and the server, either way, while you still make them or read them.

```rust,no_run
use velark_kit::{Event, Node};

# async fn example(client: Node, mut server: Node) -> Result<(), Box<dyn std::error::Error>> {
// One side writes. `write` waits while the network or the reader is slower.
let mut pipe = client.open_pipe(b"holiday.jpg").await?;
pipe.write(&[0; 5_000_000]).await?;
pipe.finish().await?; // The other application has read all of it.

// The other side reads, or says no with `offer.refuse(code)`.
if let Event::Pipe(offer) = server.next().await? {
    let name = String::from_utf8_lossy(offer.label()).into_owned();
    let mut reader = offer.accept().ok_or("answered before")?;
    while let Some(bytes) = reader.read().await? {
        println!("{} more bytes of {name}", bytes.len());
    }
}
# Ok(())
# }
```

* **All or an error.** `read` returns `None` only after the last byte. If the writer goes away before `finish`, it is an error, so half a file never looks like a whole one.
* **Everything else goes first.** Voice, calls, messages and state do not wait behind a pipe in the sender. What a slow line has already taken, they do wait for, so a pipe has less on the way when it takes longer to arrive than losses explain.
* **A slow reader holds up only its own pipe**, and the peer makes us hold at most 640 KiB for each, or 1920 KiB on a client that receives from its server. Four run at once between two peers in each direction, and up to 60 more wait for their turn.
* **To another client** it goes through the server, which opens a second pipe with `open_pipe_to` and writes what it reads. It then goes as fast as the slower of the two.
* A pipe ends with its session. To go on after a lost connection, open a new one and say in the label where to start.
* A loop that must not wait uses `try_write`, which takes what there is room for, and waits for more room with `writable` when it likes.
* `open_pipe` fails with `Unsupported` if the peer is older than pipes.

Simulated, one pipe on a line without loss: 9.2 of 10 Mbit/s at a round trip of 40 ms, 47 of 50 at 20 ms, 38 of 50 at 100 ms.

## Straight to another client

What goes through the server takes two ways instead of one. A server can introduce two of its clients, and if their routers let them, each gets a node of its own for the other.

```rust,no_run
use velark_kit::{Event, Limits, Node, PeerId};

# async fn example(server: Node, mut client: Node, a: PeerId, b: PeerId) -> Result<(), Box<dyn std::error::Error>> {
// The server suggests it. In the new connection `a` will be the server.
server.introduce(a, b).await?;

// Both clients hear of it. This tells the other the address of this device.
if let Event::Introduced(introduction) = client.next().await? {
    match client.meet(introduction, Limits::default()).await {
        Ok(direct) => println!("straight to it from {}", direct.local_addr()),
        Err(e) => println!("carry on through the server: {e}"),
    }
}
# Ok(())
# }
```

* **Encrypted between the two.** Each accepts only the key that the server named, and the server does not see what they send. It could name a wrong key, so compare `introduction.key()` with one you know if that matters.
* **It takes about 2.5 s** once both go along, and each has half a minute for that. `meet` does not borrow the node, so carry on with `next` meanwhile.
* **It does not work everywhere.** See [which routers](../velark-direct/README.md#simulated-routers). CI tries it behind routers of the Linux kernel, with IPv4 and IPv6, see `tests/routers.sh`. Not yet tried behind a router that one can buy: `cargo run -p velark-kit --example meet` is for that.
* Rooms of the server are not moved. The two agree on what they send where.
* A lost direct connection is not dialed again. Ask the server for a new introduction.
* Both need a free session at the server for a moment, see `Limits::sessions_per_key`.

## Losing the connection

A client that loses its session dials again by itself and joins its rooms again, with the same tickets. The application has to do little:

```rust,no_run
use velark_kit::{Error, Event, Node, Room, StreamKind};

# async fn example(mut node: Node, mut room: Room) -> Result<(), Box<dyn std::error::Error>> {
let mut mic = Some(room.open_stream(StreamKind::Voice).await?);
loop {
    match node.next().await {
        // Calls in flight end as `Unknown`. Until `Rejoined`, the old `Room` fails.
        Ok(Event::Disconnected { .. }) => mic = None,
        Ok(Event::Rejoined { room: new, .. }) => {
            room = new; // We are a new member. `room.me()` has the new id.
            mic = Some(room.open_stream(StreamKind::Voice).await?);
        }
        // The state is current again. What changed was reported before this.
        Ok(Event::Resynced { .. }) => {}
        // The server did not let us back in.
        Ok(Event::RejoinFailed { error, .. }) => return Err(error.into()),
        // No more dialing: ended on purpose, or `Limits::reconnect` ran out.
        Err(Error::Ended(reason)) => return Err(format!("over: {reason:?}").into()),
        Err(error) => return Err(error.into()),
        Ok(_) => {}
    }
}
# }
```

* It dials again after a lost or slow session, one replaced by a newer one with the same key, and a server that stopped. It does not if either application disconnected the other, the versions differ or the protocol was broken.
* `Disconnected` says which it is: `reconnecting` is true on a client that is going to dial again. It may still give up later.
* It gives up after `Limits::reconnect`: 5 minutes by default. Zero never dials again: `reconnecting` is false and there is no `Error::Ended`.
* A session is only lost after 15 s of silence. A shorter outage does not end it.
* Room messages that were on their way may or may not have arrived. Nothing is sent again.
* The server sees a newcomer and decides again. If it has not noticed the loss yet, the old member is still there for a while.
* Streams and pipes are not opened again.

## Who may connect

`Node::listen` takes the keys that a server admits. `Node::allow` and `Node::revoke` change them while it runs.

* **To shut somebody out**, `revoke(key, code)`. All sessions with that key end at once and hear `code`, so their clients do not dial again. `disconnect` only ends one session, and its owner may come back.
* **To replace a key**, for example of a lost device: `allow` the new one, let the client connect with it, then `revoke` the old one. Nobody else notices.
* The node keeps no list on disk. Give the next `listen` the keys that are still good.
* With `Limits::strangers` above 0 a revoked key can return as a stranger. Look at the key in `Event::Connected` there.
* The key of the server itself cannot change while it runs, and clients accept only the one that they know. Tell them the new one beforehand, and start a node with it.

`tests/keys.rs` does the first two with a room under traffic.

## Threads, and the lowest latency

To wake a sleeping thread often takes longer than all the work on a message. So it matters who has to be woken:

| | There and back wakes |
|---|---|
| `Polled`, or a node in a Tokio runtime of the kind `current_thread` | the thread of each end, once |
| A node in a runtime with workers, used from a thread outside of them | also a worker at each end, for what arrives |

`Polled` is for programs with a loop of their own, such as games. It needs no async runtime, and nothing runs between two calls of `poll`:

```rust,no_run
use std::time::Duration;
use velark_kit::{Event, Identity, Limits, Node, Polled, PublicKey};

# fn draw() {}
# fn example(me: Identity, server: PublicKey) -> Result<(), Box<dyn std::error::Error>> {
let at = "192.0.2.1:7000".parse()?;
let mut game = Polled::new(Node::connect(at, server, me, Limits::default()))?;
let joining = game.join("lobby", b"");
let lobby = game.run(joining)?;
loop {
    while let Some(event) = game.poll(Duration::ZERO)? {
        if let Event::Message { body, .. } = event {
            game.run(lobby.send(&body))?;
        }
    }
    draw();
}
# }
```

A program that has nothing to draw waits in `poll` with a time limit and is woken by the network. `cargo run --release -p velark-kit --example latency` compares the ways on your machine.

## What to expect

It has the limits of the engine: experimental, unaudited, and never tested on a real network.

One server uses one thread. This is what it carried over loopback, with everybody talking in rooms of 8, a call a second from each client, and 20 changing values per room. "Before" is the same code without collecting what a busy server has for one client into shared datagrams ([#213](https://github.com/YVL113/velark/pull/213)). Medians of five runs each:

| Clients | | voice missing | voice, p99 | calls, p50 / p99 | server CPU, of one core |
|--:|---|--:|--:|--:|--:|
| 64 | before | 0 % | 12.7 ms | 0.6 / 1.6 ms | 23 % |
| | now | 0 % | 13.0 ms | 0.6 / 1.4 ms | 20 % |
| 256 | before | 0 % | 12.7 ms | 2.3 / 13.4 ms | 84 % |
| | now | 0 % | 12.7 ms | 1.3 / 6.2 ms | 80 % |
| 384 | before | 20 % | 298 ms | 2.6 / 3.7 s | 92 % |
| | now | 0 % | 18 ms | 6.4 / 16.0 ms | 90 % |
| 512 | before | 44 % | 585 ms | 2.4 / 4.3 s | 91 % |
| | now | 0.03 % | 164 ms | 2.8 / 4.0 s | 89 % |

So 384 clients were fine and 512 are too many. The machine was a desktop PC with 8 cores (16 threads) and Windows 11. The clients ran on it too, and loopback loses and delays nothing, so a real network will give other numbers. `cargo run --release -p velark-kit --example load` measures yours.

**On Linux, raise the limit for receive buffers.** The engine asks for 2 MiB, and Linux gives no more than `net.core.rmem_max`, often 208 KiB, without an error. That is only some hundred small packets, so a busy server loses what arrives while it works. On a machine with 4 cores, 320 clients of this kind lost 3 to 16 % of the voice with 208 KiB and 0 to 9 % with 1 MiB. `sysctl -w net.core.rmem_max=4194304` raises it until the next start, a file in `/etc/sysctl.d` for good. `nstat -az UdpRcvbufErrors` counts the packets lost this way.

## For those who build the parts

| File | Holds |
|---|---|
| `part.rs` | The `Part` trait that every part implements, and `Out`, which collects what it wants to send and report |
| `wire.rs` | Channels, message kinds, reading and writing |
| `hub.rs` | Sessions, the hello, and handing messages to the parts. No I/O and no clock |
| `handle.rs` | `Handle`, which runs code with the parts, on the thread of the caller or in the task of the node, and `Room`, to which every part adds its own methods |
| `node.rs` | Runs the hub over a socket, in one Tokio task and for callers that find it idle |
| `polled.rs` | `Polled`, a node that the loop of the application runs |
| `sim.rs` | Runs several hubs over a simulated network that loses and reorders. For tests |
| `rooms.rs` | Joining, leaving, and messages to everyone in a room |
| `calls.rs` | Requests with an answer, which run at most once |
| `reconnect.rs` | When a client dials again, and when it gives up |
| `state.rs` | Values that every member of a room ends up with |
| `pipes.rs` | Bytes of any number, and how much of them is on the way |
| `direct.rs` | Introducing two clients, and finding the way between them |
| `streams.rs` | Voice and video frames that arrive in time or not at all |
| `jitter.rs` | Plays voice evenly although it arrives unevenly |
| `bitrate.rs`, `quality.rs`, `video.rs` | The advised bit rate, the grade of a connection, and frames that build on each other |

A part sees a peer from `came` to `gone`, and only in between. Returning `Violation` disconnects the peer that sent the message.
