# Framework design

**Steps 0 to E and most of G exist** in [`crates/velark-kit`](../crates/velark-kit/README.md), see
[Building it](#building-it). This is the plan for that crate on top of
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
loop {
    match node.next().await? {
        Event::JoinRequest(ask) if may_enter(ask.peer(), ask.room()) => ask.accept(),
        Event::JoinRequest(ask) => ask.refuse(NOT_INVITED),
        Event::Message { room, from, body } => room.send_to_others(from, &body)?,
        Event::Call(call) if call.method() == BUY => call.answer(shop.buy(call.peer(), call.body())).await?,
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
what. Clients address each other through it. A server can also introduce two clients to each
other. Each then has a second node, with the other as its only peer and the same API.

Every node has one task, which waits for the network. The socket and all parts are behind one
lock beside it. Whoever calls a handle such as `Room` and finds the lock free does the work on its
own thread, up to the datagram, so nobody has to be woken for it. If the task or another caller is
at it, or there is much to send, the request goes to the task through a bounded queue, and what
was asked first is done first. So a slow part of the application gets an error and cannot stall
the network. `Polled` runs the same task in the loop of the application, without any thread. Every
part of the kit is a plain state machine without I/O, clock or task:

```rust,ignore
trait Part {
    fn receive(&mut self, now: Instant, from: PeerId, body: &[u8], out: &mut Out) -> Result<(), Violation>;
    fn moved(&mut self, now: Instant, membership: Membership, out: &mut Out);     // someone entered or left a room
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
| 0 | reliable | 0 | Hello, join, leave, errors, introductions |
| 1 | reliable | 32 | Answers about pipes. Calls and answers with a peer that lacks feature bit 7 |
| 2 | reliable | 32 | Room messages |
| 3 | unordered, 150 ms | 16 | Voice frames |
| 4 | unordered, 200 ms | 48 | State updates and their acknowledgements |
| 5 | unordered, 250 ms | 96 | Video frames |
| 6 | reliable | 160 | Large state snapshots |
| 7 | reliable | 192 | Pipes, only with a peer that has feature bit 2 |
| 8 | unordered, 150 ms | 40 | Frames of data, only with a peer that has feature bit 3 |
| 9 | reliable, any order | 32 | Calls and answers, only with a peer that has feature bit 7 |

* **Voice comes first, but not at any price.** Where voices alone are more than the line can
  carry, calls and room messages still get at least about one packet in nine each. The other
  channels wait.
* **State does not use a `latest` channel.** Such a channel keeps one message, so a
  newer value of one key would throw away the value of another. State has versions of its own.
* **Calls do not wait for each other.** They have a channel without order, so a lost one holds up
  no other. Two calls that are made at once may arrive in either order, and answers too. Who needs
  an order waits for the first answer.
* **Calls and room messages take turns,** since they have the same priority. A client that keeps
  many calls going would otherwise get no message, and lose its session once too many wait.

## Wire format

Integers are big-endian. Every message begins with a kind byte. Unknown kinds, bad lengths and
ids that do not belong to the sender are violations, and end the session. Application data is
bytes. A `serde` feature adds typed helpers on top and does not change the format.

**Hello**, first message on channel 0 in both directions: kit version (2), feature bits (4),
largest room message accepted (4), most calls in flight accepted (2). Peers use the lower
version and the features both have. Without a common version the session closes with a code
that says so. Fields that a later version adds at the end are ignored. Feature bit 2 says that
a node knows pipes and their channel, and bit 3 the same for streams of data, see below. Bit 1
says that it takes 512 segments of room messages at once and not only 128. Bit 7 says that
it knows the channel for calls in any order. Bit 6 says that
pipes from a server to a client may be further ahead, see pipes. Bit 0,
video feedback, is for the message kinds `0x44`, `0x45`, `0x4c`, `0x4d` and `0x4e`. A kind that
a peer does not know ends its session, so it is only sent what it has the bit for. An older
listener gets chained frames as plain video (`0x4b`), and a client of an older server sends
them as plain video (`0x43`). Bit 4 says that a client dials again when a server stops. A server
that stops closes such sessions with code `0xff04`, and others with 0 as before, since they
would take the new code for a violation.

**Welcome** answers a hello and is empty. A peer sends nothing else before the welcome,
because channels do not wait for each other: a call could overtake a hello that got lost.
This costs no extra round trip, since the welcome comes back together with the other hello.

**Rooms.** A join holds a request id, a name of up to 64 bytes and a ticket of up to 1024
bytes, which only the application understands. The answer assigns a room id (2) and a
member id (4). A room id names the room while it exists, a member id is never used twice in a
room. Room messages carry the room id, and
the server stamps the sender's member id, which a client can therefore not forge.

**State.** Keys are 32-bit numbers and values up to 1024 bytes. The server is the only writer.
Clients ask for changes through messages or calls. Each room has a tick, 20 per second by
default, that increases with every update. An update holds its tick, the tick it builds on,
and all keys changed or removed since. A client applies it only if it has that base, then
acknowledges the tick. The server always builds on the newest tick the client acknowledged,
so a lost update needs no repair: the next one contains it. A new member, or one that fell
behind the oldest remembered removal, gets a full snapshot on channel 6.

Changes that are too much for the line of a member go in pieces. Each piece is an update of its
own with the next tick, and builds on the piece before it, so clients need not know. How much
is on the way at once follows from how fast the acknowledgements come. Keys take turns, and
one that changes again while it waits keeps its place and goes with its newest value. So a line
that cannot carry every change still gets new values of all keys, only less often.

A key can be for some members only. The others get neither the key nor a message because of it,
and one that may see it no more gets a removal. The server remembers for each member which keys
turned to it or away and at which version, as many as it remembers removals. Clients do not know
of any of this. The versions count the changes of all rooms, so the number itself still tells how
many there were.

**Calls.** A request holds an id (4), a method (2), the time the caller will still wait in
milliseconds (4), and up to 60,000 bytes. Ids count up from 0 without gaps, and each comes once.
One that is still missing counts as a call in flight. An answer holds the id, a status and a body. The
server drops requests whose time ran out before they started, and says so. A cancelled call
may still have run.

**Pipes.** Either side opens them. The writer gives each an id (4), which only rises in a
session. Every message of the first four kinds and every answer but `0x57` begins with it.

| Kind byte | Message | From | Channel | Layout after the id |
| ---: | --- | --- | ---: | --- |
| `0x50` | open | writer | 7 | label, up to 1024 bytes |
| `0x51` | data | writer | 7 | 1 to 16,384 bytes |
| `0x52` | end: this was all | writer | 7 | |
| `0x53` | cut: the rest will not come | writer | 7 | |
| `0x54` | grant | reader | 1 | how many bytes the writer may send in all (8) |
| `0x55` | done: the application has read it all | reader | 1 | |
| `0x56` | stop | reader | 1 | code (2) |
| `0x57` | seen | reader | 1 | in place of the id: bytes (4) that arrived since the last one |

A pipe begins with a grant of 640 KiB, so data follows its open at once. From a server to a
client it is 1920 KiB if both have feature bit 6, and the client then takes 1536 segments of
them and not only 512. A server has many clients, so it takes no more than before. At most 4 pipes of
one writer are open. One is open until its cut, done or stop, and what comes for it after a
stop is ignored. More pipes, more data than granted, and data after the end are violations.

A grant says what the application has read, `seen` what has arrived on the channel, whatever
pipe it belongs to. For that every message counts with its kind byte, as 1024 bytes at least,
and `seen` is sent once 16 KiB are reached. The writer has at most as much unseen as the first
grant of a pipe, and less if that takes 150 ms and three round trips longer than the shortest
time of the last 20 to 40 seconds. So the queues
stay short, and pipes take turns by the message.

**Introductions.** Only with peers that have feature bit 5, all on channel 0. The server gives
each a number (4), with which every message begins. An address is its family (1: 4 or 6), the
IP and the port (2).

| Kind byte | Message | From | Layout after the number |
| ---: | --- | --- | --- |
| `0x60` | meet | server | whether the receiver hosts (1), key of the other (32), secret of this attempt (32) |
| `0x61` | here | client | the local address of its socket |
| `0x62` | there | server | the local address of the other, and the one the server sees |
| `0x63` | off: nothing will come of it | either | |

To learn how a new socket looks from outside, a client opens a session from it and sends
`0x03` with the number in place of a hello. The server remembers the address if the key is
one of the two, and answers `0x04` with it. So an address always belongs to somebody who
proved its key and answers there. The server passes on a local address only if it is a private
one or has the same IP as the public one, and it forgets an attempt after 30 seconds.

Both then check the ways between them with `velark-direct`, and the guest dials the host over
the best one, from the same socket. The host admits no key but that of the guest. Without a
way both carry on through the server.

**Streams.** A frame holds a stream id (2), a frame number (4), a capture time in
microseconds (8) and one encoded unit. Receivers play voice through a jitter buffer that
never waits longer than its limit. A stream is voice (kind 0), video (1) or data (2). Data is
handed over as it comes, and has the message kinds `0x46` from a client and `0x4f` from the
server, on channel 8. Nothing about such a stream is sent to a peer without feature bit 3.

A server can listen itself (`Room::hear`), and with `Hear::Alone` the members learn nothing of
such streams. It can also open voice and data streams of its own, for a room or for one member.
They come from member 0, which no client ever is, with ids below 32768 for the room and from there
on for one member. The messages are the same as for the stream of a client, so an older client
understands them.

For video that says what its frames need, and what the server says about it:

| Kind byte | Message | Channel | Layout after the kind byte |
| ---: | --- | ---: | --- |
| `0x44` | chained video frame | 5 | as `0x43`, then before the data: number it needs (4), kind (1: 0 key, 1 delta, 2 disposable) |
| `0x4c` | chained video frame, from the server | 5 | as `0x4b`, then before the data the same |
| `0x45` | a key frame is needed | 2 | room (2), stream (2), member (4) |
| `0x4d` | a key frame is wanted, from the server | 2 | room (2), stream (2) |
| `0x4e` | bit rate, from the server | 2 | room (2), stream (2), bits a second (4) |

## Bit rate

Each leg is judged by whoever sends on it, from the counters of the engine (`Stats`), four
times a second: a client for its way to the server, the server for its way to each client.
Nobody reports about itself, so there is no report to forge.

* **Signs of too much** are messages that the engine dropped because they grew old or did not
  fit (two at once, or in two samples running), and a round trip more than 60 ms plus a quarter
  above the shortest of the last 20 s. Loss is not a sign: on a noisy link the engine repairs
  it and keeps sending, and where loss does come from a queue the engine holds back, which
  shows as drops.
* **Down** by 15 to 40 %, at most once a second. **Up** by 8 % a second, at least 50 kbit/s,
  only when quiet and when at least half of the rate is in use. Two cuts for delay alone that
  change nothing mean that the path got longer, and the new delay is accepted.
* **For each video stream** the server takes what each listener can carry, divided by the
  number of video streams that the listener gets, leaves out the slowest fifth (rounded up),
  and takes the lowest of the rest. With two listeners the slower one counts, but not below a
  quarter of the faster. One listener decides alone. It tells the sender every half second if
  this moved by more than 5 %. The client takes the lower of that and its own way, shared by
  its video streams.
* **The listener that is left out** gets every frame as before, and its engine drops what does
  not fit. With chained frames it is shown only what it can decode, which may be nothing. Its
  requests for key frames are not passed on while it takes less than half of what there is.
* **Chained frames.** The receiver shows a delta only after the frame that it names. One that
  overtook waits up to 120 ms, at most 8 frames and 384 KiB a stream. After that the receiver
  asks for a key frame, at most twice a second and only while frames still come. The server
  passes on at most one request per stream each half second, from someone who hears it.

**What a hostile client can do.** It can make the server believe that its own way is bad, by
acknowledging late or not at all. Among three or more listeners that changes nothing unless
more than a fifth join in. Of two it can take the rate down to a quarter of what the other
could have, and as the only listener to the floor, which is no more than it could ask of a
camera that is only for itself. One key may open 4 sessions (`sessions_per_key`), so a single
listener with several sessions counts several times. It can make a sender produce two key
frames a second. The server keeps one estimate per session and a few numbers per stream.

**Measured** in the simulator with `cargo test -p velark-kit --lib video_sim -- --ignored
--nocapture table`: 30 frames a second at up to 1.5 Mbit/s, a key frame each second, links of
4 Mbit/s with 64 KiB of queue, 40 s, mean of 3 seeds. A frame counts if it could be decoded
within 400 ms of its capture. The number in brackets is the kbit/s of those frames. Runs
differ, since the keys are random: by a few points, and by about 12 in the advised row of loss.

| Trouble | `push` at 1.5 Mbit/s | `push_video` at 1.5 Mbit/s | `push_video` at the advised rate |
| --- | --- | --- | --- |
| Sender falls to 30 % for 20 s | 48 % (729) | 50 % (762) | 90 % (1131) |
| Listeners fall to 30 % for 20 s | 49 % (748) | 51 % (778) | 95 % (1122) |
| 5 % loss, no queue | 3 % (107) | 54 % (930) | 70 % (826) |
| Path 150 ms longer | 73 % (1114) | 77 % (1169) | 85 % (655) |
| One of four at 0.6 Mbit/s: that one | 0 % | 0 % | 0 % |
| and the other three | 100 % (1500) | 100 % (1500) | 100 % (1500) |

What this shows and what it does not:

* The advised rate trades picture quality for frames. After a longer path it gave up 44 % of
  the bits for 8 % more frames, and the rate climbs back slowly.
* Chained frames alone help against loss and hardly against anything else.
* This is a model with one bottleneck per direction, no other traffic and frames of a made-up
  encoder. Nothing was tried on a real network.

## Losing the connection

The engine already survives a change of network and short outages. If a session does end:

1. Calls without an answer finish with `Unknown`, and streams close. Nothing is sent again:
   calls and sends fail at once while there is no session.
2. A client reports `Disconnected`, with `reconnecting` set, and dials again, after about
   250 ms at first, then twice as long each time up to 15 s, with jitter. Only a session that
   lasted 30 s starts the delays over. It does not dial before the application has taken the
   `Disconnected`, so what waits for a busy application stays bounded.
3. It dials again after a lost or slow session and after a server that stopped. It does not
   if the application on either side disconnected, the versions differ or the protocol was
   broken. Then `reconnecting` is false, as it always is on a server. It gives up after
   `Limits::reconnect` (5 minutes; zero never dials). Unless that is zero, `Node::next`
   fails with `Error::Ended` once it dials no more. A refused key looks like a server that does
   not answer, so it ends by giving up.
4. It joins its rooms again with the same tickets, as a new member, and the application on
   the server decides again. `Rejoined` names the new `Room` and the number of the old one,
   before anything else about that room. `RejoinFailed` says that the server refused, and the
   room is forgotten. Until then `join` for that name gives `AlreadyJoined`, and `leave` on the old
   `Room` stops it from being joined again. Everything else on an old `Room` gives `Gone`,
   streams `Closed`.
5. The client keeps the old values until the new snapshot, reports only what differs, then
   says `Resynced`.

## Limits

Every queue and table is bounded. A peer that exceeds one of its limits is refused or
disconnected, and never slows down others.

| Per session | Default |
| --- | ---: |
| Rooms joined | 8 |
| Calls in flight | 64 |
| Open streams | 8 |
| Waiting to be sent | 4.1 MiB, 6.8 MiB to a client, of these 1 MiB of room messages |

| Per room | Default |
| --- | ---: |
| Members | 256 |
| Keys | 4096 |
| Bytes of state | 1 MiB |
| Remembered removals | 4096 |

Relaying one speaker to a full room costs 255 copies, encrypted one by one. So an application
chooses who hears whom, for example the nearest speakers, with `room.route(member, Route::Only(listeners))`.

## Trust

* The engine authenticates keys. The kit never decides from a key alone what someone may
  do. Joining, calling and streaming all pass through a decision of the application.
* The server sees everything that rooms carry. There is no end-to-end encryption between
  members, and the documentation must say so wherever it talks about voice.
* Early messages stay off. Anything that has an effect must not travel with a handshake.

The kit sets `Config::session_queue_bytes` to 4.1 MiB on a client and 6.8 MiB on a server. The limit includes payloads
retained for repair across all channels. If the queue cannot admit a reliable
message, the session closes. Calls, snapshots and pipes never cause that. Each keeps to a
window of its own, and the queue holds that window and one of the engine, since after a loss
the peer can report what arrived before the engine hears of it. A refused media frame is dropped and an unacknowledged
state change is offered again.

## What the engine lacks

1. **Relaying without copies** would help large rooms. Optional.

## Building it

Step 0 comes first and alone. After it, A to D touch separate files and can run in parallel.

| Step | Files | Done when |
| --- | --- | --- |
| 0. Skeleton | `lib.rs`, `node.rs`, `hub.rs`, `part.rs`, `wire.rs`, `hello.rs`, `sim.rs` | Done. Two nodes say hello over real sockets and in simulation, and refuse a wrong version |
| A. Rooms | `rooms.rs` | Done. Join, refuse, leave, relay. A forged member id ends the session |
| B. State | `state.rs` | Done. 100 members converge at 20 % loss. A late joiner gets a snapshot |
| C. Calls | `calls.rs` | Done. At most once under loss, repeats and reconnects. Deadlines and `Unknown` work |
| D. Voice | `streams.rs` | Done. Frames play in order at 10 % loss, and none late |
| E. Reconnect | `reconnect.rs`, `node.rs` | Done. An outage of a minute ends in `Resynced`, and no call runs twice |
| F. Demo | `examples/room.rs` | Move, chat and talk in one room, from two devices |
| G. Direct connections | `direct.rs`, separate crate | Two devices behind different home routers connect, or fall back to the server. So far behind routers of the Linux kernel in CI |

Rules for every step: no `unsafe`, no unbounded memory, tests with a seeded simulated network
that loses and reorders, a test with malformed input, and no change to `part.rs` or `wire.rs`
without a pull request of its own.
