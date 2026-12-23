# Framework design

**Only step 0 of this exists**, the skeleton in [`crates/velark-kit`](../crates/velark-kit/README.md).
This is the plan for that crate on top of
`velark-native`. It fixes the names, promises and boundaries, so that several people can
build its parts at the same time and have them fit.

The engine moves messages between two peers. An application needs more: who else is here,
what does the world look like, ask someone to do something, talk. The kit adds those four
things and nothing that belongs to one kind of application. It knows peers, rooms, state,
calls and streams. It does not know players, cameras or windows.

## What using it looks like

```rust,ignore
// Server
let mut node = Node::listen("0.0.0.0:7000".parse()?, identity, allowed, Limits::default()).await?;
node.on_call(BUY, |ctx, request| shop.buy(ctx.peer(), request));
loop {
    match node.next().await? {
        Event::JoinRequest(ask) if may_enter(ask.peer(), ask.room()) => ask.accept(),
        Event::JoinRequest(ask) => ask.refuse(NOT_INVITED),
        Event::Message { room, from, body } => room.send_to_others(from, &body)?,
        _ => {}
    }
}

// Client
let mut node = Node::connect(server_addr, server_key, identity, Limits::default()).await?;
let room = node.join("lobby", ticket).await?;
room.send(b"hello")?;                       // reliable, in order
let answer = node.call(BUY, &request, Duration::from_secs(2)).await?;
let mic = room.open_stream(StreamKind::Voice)?;
mic.push(captured_at, &opus_frame)?;        // in time or not at all
match node.next().await? {
    Event::State { room, key, value } => world.apply(key, value),
    Event::Stream { from, frame, .. } => speakers.play(from, frame),
    Event::Resynced { room } => world.mark_fresh(),
    _ => {}
}
```

## Promises

| Part | Promise | Deliberately not promised |
| --- | --- | --- |
| Room message | Arrives once and in order per sender, or the session ends | Order between different senders |
| State | Everyone ends up with the newest value of every key | Seeing every value in between |
| Call | Runs at most once. The caller gets an answer, an error, or `Unknown` | A retry. After a lost session nobody can know whether it ran |
| Stream frame | Arrives in time or is dropped, never late | Arriving at all |

`Unknown` is a separate outcome on purpose. Hiding it is how a purchase happens twice.

## Shape

A server and its clients form a star. The server owns every room and decides who may do
what. Clients address each other through it. Direct connections between clients come later
and only change the route, not this API.

One task owns the socket. Handles such as `Room` send to it through bounded queues, so a
slow part of the application gets an error and cannot stall the network. Every part of the
kit is a plain state machine without I/O, clock or task:

```rust,ignore
trait Part {
    fn receive(&mut self, now: Instant, from: PeerId, body: &[u8], out: &mut Out) -> Result<(), Violation>;
    fn tick(&mut self, now: Instant, out: &mut Out) -> Option<Instant>;   // when to call again
    fn gone(&mut self, now: Instant, peer: PeerId, out: &mut Out);
}
```

`Out` collects messages to send and events for the application. This lets each part be built
and tested alone, with a simulated network and without sockets.

## Channels

The engine's channels are fixed when a session opens and must match on both sides. The kit
declares these for every session. Applications do not use the engine's channels directly.

| Id | Mode | Priority | Carries |
| ---: | --- | ---: | --- |
| 0 | reliable | 0 | Hello, join, leave, errors |
| 1 | reliable | 32 | Calls and answers |
| 2 | reliable | 64 | Room messages |
| 3 | unordered, 150 ms | 16 | Voice frames |
| 4 | unordered, 200 ms | 48 | State updates and their acknowledgements |
| 5 | unordered, 250 ms | 96 | Video frames |
| 6 | reliable | 160 | Large state snapshots, later files |

* **State does not use a `latest` channel.** Such a channel keeps one message, so a
  newer value of one key would throw away the value of another. State has versions of its own.
* **A slow call delays later calls to the same peer only while its bytes are in transit.**
  Answers may return in any order.

## Wire format

Integers are big-endian. Every message begins with a kind byte. Unknown kinds, bad lengths and
ids that do not belong to the sender are violations, and end the session. Application data is
bytes. A `serde` feature adds typed helpers on top and does not change the format.

**Hello**, first message on channel 0 in both directions: kit version (2), feature bits (4),
largest room message accepted (4), most calls in flight accepted (2). Peers use the lower
version and the features both have. Without a common version the session closes with a code
that says so. Fields that a later version adds at the end are ignored.

**Welcome** answers a hello and is empty. A peer sends nothing else before the welcome,
because channels do not wait for each other: a call could overtake a hello that got lost.
This costs no extra round trip, since the welcome comes back together with the other hello.

**Rooms.** A join holds a request id, a name of up to 64 bytes and a ticket of up to 1024
bytes, which only the application understands. The answer assigns a room id (2) and a
member id (4). Both are valid for this session only. Room messages carry the room id, and
the server stamps the sender's member id, which a client can therefore not forge.

**State.** Keys are 32-bit numbers and values up to 1024 bytes. The server is the only writer.
Clients ask for changes through messages or calls. Each room has a tick, 20 per second by
default, that increases with every update. An update holds its tick, the tick it builds on,
and all keys changed or removed since. A client applies it only if it has that base, then
acknowledges the tick. The server always builds on the newest tick the client acknowledged,
so a lost update needs no repair: the next one contains it. A new member, or one that fell
behind the oldest remembered removal, gets a full snapshot on channel 6.

**Calls.** A request holds an id (4), a method (2), the time the caller will still wait in
milliseconds (4), and up to 60,000 bytes. An answer holds the id, a status and a body. The
server drops requests whose time ran out before they started, and says so. A cancelled call
may still have run.

**Streams.** A frame holds a stream id (2), a frame number (4), a capture time in
microseconds (8) and one encoded unit. Receivers play voice through a jitter buffer that
never waits longer than its limit.

## Losing the connection

The engine already survives a change of network and short outages. If a session does end:

1. Calls without an answer finish with `Unknown`, and streams close.
2. The client dials again with bounded, jittered delays. A refused key or ticket ends this.
3. It joins its rooms again with the same tickets, as a new member. The application on the
   server decides again.
4. The client keeps showing the old state until the snapshot arrives, then reports
   `Resynced`. Messages queued before the loss are returned to the application, not sent.

## Limits

Every queue and table is bounded. A peer that exceeds one of its limits is refused or
disconnected, and never slows down others.

| Per session | Default |
| --- | ---: |
| Rooms joined | 8 |
| Calls in flight | 64 |
| Open streams | 8 |
| Waiting to be sent | 1 MiB |

| Per room | Default |
| --- | ---: |
| Members | 256 |
| Keys | 4096 |
| Bytes of state | 1 MiB |
| Remembered removals | 4096 |

Relaying one speaker to a full room costs 255 copies, encrypted one by one. So an application
chooses who hears whom, for example the nearest speakers, with `room.route(stream, members)`.

## Trust

* The engine authenticates keys. The kit never decides from a key alone what someone may
  do. Joining, calling and streaming all pass through a decision of the application.
* The server sees everything that rooms carry. There is no end-to-end encryption between
  members, and the documentation must say so wherever it talks about voice.
* Early messages stay off. Anything that has an effect must not travel with a handshake.

## What the engine lacks

1. **Clients unknown in advance.** `Config::allowed_peers` is fixed at the start, so a public
   server is impossible. It needs `Endpoint::allow` at run time, and an opt-in mode that
   admits any key into a small, separately limited pool until the application decides.
2. **A queue limit across channels**, so that bulk data cannot use up a session's memory.
3. **Relaying without copies** would help large rooms. Optional.

## Building it

Step 0 comes first and alone. After it, A to D touch separate files and can run in parallel.

| Step | Files | Done when |
| --- | --- | --- |
| 0. Skeleton | `lib.rs`, `node.rs`, `hub.rs`, `part.rs`, `wire.rs`, `hello.rs`, `sim.rs` | Done. Two nodes say hello over real sockets and in simulation, and refuse a wrong version |
| A. Rooms | `rooms.rs` | Join, refuse, leave, relay. A forged member id ends the session |
| B. State | `state.rs` | 100 members converge at 20 % loss. A late joiner gets a snapshot |
| C. Calls | `calls.rs` | At most once under loss, repeats and reconnects. Deadlines and `Unknown` work |
| D. Voice | `streams.rs` | Frames play in order at 10 % loss, and none late |
| E. Reconnect | `node.rs` | An outage of a minute ends in `Resynced`, and no call runs twice |
| F. Demo | `examples/room.rs` | Move, chat and talk in one room, from two devices |
| G. Direct connections | separate crate | Two devices behind different home routers connect, or fall back to the server |

Rules for every step: no `unsafe`, no unbounded memory, tests with a seeded simulated network
that loses and reorders, a test with malformed input, and no change to `part.rs` or `wire.rs`
without a pull request of its own.
