# velark-c

[velark-native](../velark-native/README.md) for C and every language that can call it. One
library and one header, [velark.h](include/velark.h), which explains every function.

**Experimental and unaudited**, like the engine. The interface may still change; `velark_abi()`
tells when it does.

| Language | What you need |
| --- | --- |
| C, C++, Unreal, Godot (GDExtension) | [include/velark.h](include/velark.h) |
| C#: .NET, .NET Framework, Mono, Unity | [csharp/Velark.cs](csharp/Velark.cs) |
| Python 3 | [python/velark.py](python/velark.py), and [python/velark_kit.py](python/velark_kit.py) for rooms |

CI runs a program in C, C++, Python and C# on Linux and Windows. Unity, Unreal, Godot and phones
have not been tried.

## Build

```sh
cargo build --release -p velark-c
```

gives `velark_c.dll`, `libvelark_c.so` or `libvelark_c.dylib` in `target/release`, and a static
library beside it. Then for example

```sh
cc -Icrates/velark-c/include crates/velark-c/examples/echo.c -Ltarget/release -lvelark_c -o echo
LD_LIBRARY_PATH=target/release ./echo
```

[package.sh](package.sh) builds what a release has for one system: both libraries, with and without
the kit, the headers, and the files for C# and Python. See [docs/releasing.md](../../docs/releasing.md).

## How it works

Make a config with your secret key and the channels, open a socket with it, and then poll:

```c
velark_config *config = velark_config_new(my_secret_key);
velark_config_channel(config, 1, VELARK_LATEST);   /* positions */
velark_config_channel(config, 2, VELARK_RELIABLE); /* chat */
velark_connect(config, NULL, "192.0.2.1:7000", server_key, &socket, &session);
velark_config_free(config);

/* in every frame */
while (velark_poll(socket, 0, &event) > 0) {
    if (event.kind == VELARK_EVENT_MESSAGE)
        handle(event.channel, event.data, event.len);
}
velark_send(socket, session, 1, &position, sizeof position);
```

* **No threads and no callbacks.** Everything happens inside your calls. With a wait of 0
  `velark_poll` never blocks, which suits a frame. A server without frames waits instead, with
  `velark_poll(socket, 100, &event)`.
* **Poll often.** Acknowledgements and repairs leave when you poll. At 60 frames a second a round
  trip looks up to 33 ms longer, and what gets lost is noticed that much later. A thread of its
  own for the socket avoids that.
* **One thread at a time** for each socket. Put a lock around it, or hand messages over yourself.
* **Keys, not certificates.** Each end has a secret key and has to know the public key of the
  other. A server takes nobody until `velark_config_allow`, or `VELARK_MAX_STRANGERS` for games
  that anybody may join.
* `VELARK_ERROR_FULL` is no fault: poll, then send again.
* **A faster return.** `velark_connect_early` sends the first message along with the handshake, if
  both ends allow it for the channel. With a token of an earlier session the first answer takes
  one round trip and not two: 102 ms where it was 204, at a round trip of 100 ms. Such a message has weaker protection, so read
  [the header](include/velark.h) before you use it.

## Rooms, shared state, calls, streams and files

[velark-kit](../velark-kit/README.md) has the same kind of interface,
[velark_kit.h](include/velark_kit.h), in a library built with

```sh
cargo build --release -p velark-c --features kit
```

[examples/room.c](examples/room.c) is a whole program. For C# take
[csharp/VelarkKit.cs](csharp/VelarkKit.cs) as well. What differs from the sockets above:

* **It has a thread of its own** for the network. Repairs and acknowledgements do not wait for
  your frames, and a client that lost its server dials again by itself.
* **You still poll.** `velark_node_next(node, 0, &event)` never blocks, and nothing calls you.
* **Most functions only queue.** What then fails comes back as `VELARK_KIT_FAILED`. The few that
  wait for the thread say so in the header.
* Joins and calls get a number at once, and the event with the answer has the same number.
* The way through that thread costs little: a call and its answer take 74 µs (median, 163 µs p99)
  between two nodes on one Windows PC over loopback, and `velark_node_next` without an event 0.2 µs.

A room ends when its last member leaves. One that `velark_node_open_room` made stays with its state
until `velark_room_close`.

A server that decides what happens calls `velark_room_hear` to get what clients send in streams,
and `velark_room_open_stream_to` to tell each of them something else. Both are explained in
[the kit](../velark-kit/README.md#a-server-that-decides).

A file, or anything else that is large, goes through a pipe. [examples/file.c](examples/file.c)
sends one and makes calls meanwhile:

* `velark_node_open_pipe` starts it, and the other side takes or refuses the offer.
* `velark_pipe_write` takes as much as there is room for and says how much that was. Go on at the
  next `VELARK_KIT_PIPE_WRITABLE`, so a file of any size needs little memory on both sides.
* `VELARK_KIT_PIPE_ENDED` without an error means that the other side has taken every byte.

`velark_room_route` limits who hears a member, for example to the players near it.

Two clients can also go past the server. It calls `velark_node_introduce`, both get
`VELARK_KIT_INTRODUCED`, and `velark_node_meet` gives each a node of its own for the other. If their
routers let nothing through, that node says so and both carry on through the server. See
[the kit](../velark-kit/README.md#straight-to-another-client).

## Safety

This crate and `velark-sys` have the only unsafe code of the workspace. Wrong values, null
pointers and sessions that have ended give errors. What cannot be checked is what the header
asks for: pointers to real memory, and no two calls on one socket at once. A panic in the
engine becomes `VELARK_ERROR_INTERNAL`.
