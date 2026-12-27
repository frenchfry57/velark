# Changelog

What changes for people who use Velark. What stays the same between versions is in
[docs/compatibility.md](docs/compatibility.md).

## 0.1.0 (not released yet)

The first release. It is **experimental**: nobody independent has audited it, and it has never been
tested on a real network, only on loopback, in simulation and between Linux network namespaces.

### Rooms, state, calls and streams: `velark-kit`

- A server and its clients connect with key pairs, without certificates. The server says which keys
  may connect and can change that while it runs.
- Rooms with messages to everybody or to one member. The application decides who may enter.
- Shared state: the server sets values, and every member ends up with the newest ones.
- Calls with an answer, which run at most once.
- Streams for voice, video and data that is only of use at once. Voice goes through a jitter buffer.
  A sender of video learns which bit rate the way can carry and when a key frame is needed.
- Pipes for files and everything else that is too large for a message.
- `Polled`, a node without a thread or async runtime, for programs with a loop of their own.
- A client that loses its connection dials again and returns to its rooms.
- A server can introduce two clients, which then talk directly if their routers let them.
- The quality of a connection as numbers and as a grade.

### The transport below: `velark-native`

- Encrypted sessions over UDP. Both ends prove their keys (Noise IK with X25519, then AES-256-GCM).
- Up to 255 channels in one session: unordered, only the latest, reliable in order, or reliable
  without order. A lost message on one holds up no other.
- Lost messages are sent again or rebuilt from redundant data while they are still useful. That
  costs bandwidth, see the [comparison](crates/velark-compare/README.md).
- Sessions survive a change of the client's address.
- The first message can travel with the handshake, with weaker protection.
- A core without I/O, and drivers for blocking sockets and for Tokio.

### Other languages: `velark-c`

- A C interface to both, with headers for C and C++ and ready files for C# and Python.
- Shared and static libraries for Linux, Windows, macOS, Android and iOS, with SHA-256 sums.

### Known limits

- One server uses one thread.
- The kit has no pipes, routes and direct connections in C, C# and Python yet.
- Recorded traffic is not safe from a future quantum computer.
- The [protocol](crates/velark-native/docs/protocol.md#known-gaps) lists the other gaps.
