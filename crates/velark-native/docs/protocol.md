# velark-native protocol and threat model

**Experimental and unaudited.** Nobody outside this repository has reviewed the
protocol or the code. Do not protect anything valuable with it. The wire format
may change without notice.

All integers are big endian. Datagrams are at most 1200 bytes until a path proves to
carry more, see [Datagram size](#datagram-size).
See the [fixed handshake and DATA vectors](../../velark-interop/README.md#fixed-vectors)
for byte-level examples.

## Handshake

`Noise_IK_25519_ChaChaPoly_BLAKE2s`, written in `src/noise`. The client must
know the server's X25519 key in advance. The server only admits client keys on
its allowlist. Private keys, trust and revocation are the application's job.
It can also admit a limited number of [strangers](#strangers).

```text
client                                             server
INIT  (cookie = 0)            ------------------>  Noise message 1, allowlist;
                                                   half-open session
      <------------------------------------------  RESPONSE, Noise message 2
DATA  (PING)                  ------------------>  key confirmation: Connected
```

The client may send after one round trip. The server reports a session only after the
first authentic DATA packet.

A server that has much to do asks for a cookie first, which costs one more round trip:

```text
INIT  (cookie = 0)            ------------------>  no state, no public-key work
      <------------------------------------------  COOKIE
INIT  (cookie)                ------------------>  verify cookie, then as above
```

### Strangers

A public server cannot know all keys in advance. With `Config::max_strangers` above 0 it
also completes the handshake with keys that are not on its allowlist. Nothing changes on
the wire. The key is still proved, so the application can recognise a returning client,
but it says nothing about who that is. The limits differ from those for known clients:

* At most `max_strangers` sessions, and `max_strangers_per_host` from one IPv4 address or
  IPv6 /64 network. A session that has not proved its address does not count for the
  latter, so forged requests cannot use up the share of somebody else.
* At most half of `max_half_open`, so that unfinished handshakes of strangers leave room
  for known clients.
* An early message is not delivered with the handshake. The client repeats it, and it
  arrives after the client has proved its key.

Everybody behind one shared address, as with some mobile providers, shares its limit.
`Endpoint::allow` turns a stranger into a known client without a new handshake.

### When a server asks for a cookie

A cookie shows that the client receives at its address. Without one an INIT may be
forged, or recorded and sent again from anywhere. Answering it costs public-key work and
a session slot for up to 5 seconds. So the server answers without a cookie only if all of
this holds, and otherwise asks:

* The INIT is an ordinary one. One with room for an early message always needs a cookie
  or a token.
* It is one of the first `quick_handshakes_per_second` requests of this second, 50 by
  default. They also count towards `handshakes_per_second`, so the total work has the
  same bound as before. 0 turns this off.
* Fewer than a quarter of `max_half_open` sessions, and of `max_sessions`, wait for
  clients that were answered this way.
* At least a quarter of `max_sessions` is free.
* No half-open session has the same client id and nonce. With a cookie, up to four may
  have them, since a client can move while it dials. One recorded INIT cannot fill the table.

An attacker can use up this allowance with forged requests. Then everybody is asked for a
cookie, and three quarters of all slots and handshakes are left for those who return it.

The address is still proved before the server sends anything but RESPONSE. The first DATA
packet needs keys that only a receiver of RESPONSE can compute, and it is accepted only
from the address RESPONSE went to. RESPONSE has 57 bytes and answers a request of 1200.

### Fewer round trips

`Endpoint::connect_early` sends an extended INIT. Its Noise payload fills the
datagram, so its size does not reveal whether a message is inside.

| Packet | Layout | Bytes |
| --- | --- | ---: |
| Extended INIT | `01 56 4e 04`, client id (4), random nonce (8), cookie or token (36), Noise message 1 with 1052 bytes of payload | 1200 |
| its payload | copy of the cookie or token (36), `01` if a message follows (1), channel (1), length (2), nonce of the token the client started with or zeros (12), message, zero padding | 1052 |
| Extended RESPONSE | `03`, client id (4), Noise message 2 carrying the server id (4), `01` if the message was taken (1), a resume token (36) | 94 |

Without a message the flag, channel and length are zero. The token's nonce is its first
12 bytes. A client with a token puts it in the cookie's place. When a COOKIE answers an
extended INIT, the client keeps id and nonce, puts the cookie in both places and writes
a new Noise message 1 with a new ephemeral key, since the payload has changed.

**Resume tokens.** The server gives every such session a token. It is a random nonce
and the issue time, sealed with AES-256-GCM under a key that is random per process,
with the client's IP address as associated data. In place of a cookie it shows that
an authenticated session recently reached that address. A token lasts for an hour and
works once. A used, expired or foreign token is treated like a missing cookie.

**Early messages.** One message of up to 1000 bytes can travel with the handshake.
It is off by default, and both sides must turn it on per channel. The server
delivers it together with `Connected`, before the client has confirmed the keys, and
may answer at once. If the client never confirms, the session ends after 5 seconds. A
message that was taken uses no number of its channel: the next one is number 0.

| First message of the client | arrives after | an answer returns after |
| --- | ---: | ---: |
| Plain handshake | 1.5 RTT | 2 RTT |
| Plain handshake, the server asks for a cookie | 2.5 RTT | 3 RTT |
| Early message | 1.5 RTT | 2 RTT |
| Early message and token | 0.5 RTT | 1 RTT |

A recorded INIT must not be delivered again. So the encrypted payload repeats the
cookie or token in front of it, and a mismatch ends the handshake. That ties the
message to a value which this server process issued to this address within the last
10 seconds, or hour for a token.

One dial can still produce several valid INITs, because the client answers every
cookie it gets and starts again after a move. So the server remembers each dial, by
client key, client id and nonce, for 20 seconds after it delivered the message. The
client stops after 5 seconds and a cookie lasts 10, so no INIT outlives that. A later
INIT of the same dial opens a session but its message is only confirmed, not
delivered. A token lasts longer, so the server marks it as used even if the message
came with a cookie instead. If it runs out of room for used tokens, it changes the
key, which voids them all. If it cannot remember a dial, it does not answer. A server
that takes no message says so in RESPONSE, and the client sends an ordinary one
instead.

Whether it took the message holds for every copy of that dial, even if the client is
admitted or revoked meanwhile. A token that came with a refused message is used up too.

An early message is weaker in two ways, as with any Noise IK first message. It is not
forward secret: later theft of the server's static key exposes it. And a thief of
that key can forge early messages from any client. Use it for requests where that is
acceptable.

### Ordinary packets

| Packet | Layout | Bytes |
| --- | --- | ---: |
| INIT | `01 56 4e 03`, client id (4), random nonce (8), cookie (36), Noise message 1 (96), zero padding | 1200 |
| COOKIE | `02`, client id (4), nonce (8), issue time (4), HMAC-SHA256 (32) | 49 |
| RESPONSE | `03`, client id (4), Noise message 2 carrying the server id (52) | 57 |

* The Noise prologue for both formats is the ASCII string `velark-native/2`
  followed by the first 16 bytes of INIT, including type and version.
  Ordinary message 1 has an empty payload. Message 2 carries just the four-byte
  server id. The client checks its own id in both replies.
* Start with 36 zero bytes. For a COOKIE from the server matching the id and
  nonce, copy its last 36 bytes (issue time and MAC) into INIT at offset 16.
  Resend immediately with the same Noise message and keep the same Noise state.
  An extended INIT differs, see [Fewer round trips](#fewer-round-trips).
* The MAC input concatenates the 16-byte source IP (IPv4 mapped to IPv6),
  port (2), client id (4), nonce (8) and issue time (4, whole seconds since
  endpoint start). The key is random per endpoint. Ages 0 through 10 are valid.
* An unknown INIT version is ignored. The number and the prologue change with every
  incompatible change of the format, so ends that differ time out instead of misreading
  each other.
* The client retries INIT after 250 ms, then every 500 ms, and gives up after 5 seconds.
  The server recognizes retries by source address including port, client id and
  nonce. It repeats the stored RESPONSE while that session is half-open.

## Transport keys

Noise `Split()` gives two 32-byte values, first client to server, second server
to client. Use each as an HKDF pseudorandom key directly. Both secrets below
are 32 bytes. The handshake hash is the final 32-byte Noise hash after message
2. Labels are ASCII without a terminator.

```text
secret[0]   = HKDF-Expand(split,     "velark-native/1 traffic" || handshake hash)
secret[n+1] = HKDF-Expand(secret[n], "velark-native/1 update")
key[n]      = HKDF-Expand(secret[n], "velark-native/1 key")     32 bytes
iv[n]       = HKDF-Expand(secret[n], "velark-native/1 iv")      12 bytes
```

HKDF uses SHA-256. Packets are sealed with AES-256-GCM. The nonce is `iv` XOR the
64-bit packet number, right-aligned. The packet number starts at zero and only
increases, and the sealing type is the only code that can assign one.

The epoch is `packet number >> 20`, so keys change after at most 2^20 packets. A
sender also jumps to the next epoch boundary after 120 seconds of key use. No
negotiation is involved. A receiver tries the next epoch's key when a packet
number calls for it, and moves on only if that packet authenticates. It keeps the
previous key for 3 seconds for reordered packets.

A jump leaves the replay window behind, so packets that it overtakes are dropped
whatever their key. Repairs replace what is reliable or repaired. The acknowledgement
of what arrived before the jump goes out as a frame of its own.

## DATA packets

| Offset | Size | Meaning |
| --- | ---: | --- |
| 0 | 1 | `40`, or `41` with a short packet number |
| 1 | 4 | Receiver's session id |
| 5 | 4 or 2 | Low 32 or 16 bits of the packet number |
| 9 or 7 | n | Encrypted frames |
| end | 16 | Tag. Everything before the frames is associated data |

The receiver expects zero at first, then one past the highest authenticated
number. For either width, subtract the low bits of that reference modulo the
field size, interpret the difference as signed and add it to the full reference.
This chooses the nearest number, breaking ties downward. Drop results outside
the unsigned 64-bit range, duplicates and packets **960 or more** behind the
highest. The window changes only after the tag verifies.

For the sender the reference is zero until an ACK arrives, then one past the
highest packet known to have arrived. Use the short form if the packet number
minus this reference is less than 2^14. A jump on key change can require a
long header even when little traffic has passed.

Senders skip a packet number at random intervals of 256 to 2303 packets. A peer
that acknowledges a skipped number is guessing, and the session ends.

### Frames

A length takes one byte below 128. Otherwise encode it as a big-endian 16-bit
value with bit 15 set. For example, 128 becomes `80 80`.

| Type | Fields |
| --- | --- |
| `01` PING | none |
| `02` CLOSE | application code (2) |
| `03` ACK | low 32 bits of highest packet (4), delay in µs (4), word count 1 to 4 (1), 64-bit words. Bit `i` of the concatenated bitmap, least significant first, acknowledges `highest - i` |
| `40` to `43` short ACK | low 16 bits of highest packet (2), delay in units of 4 µs (2), bitmap of 1, 2, 4 or 8 bytes, least significant byte first |
| `04` PATH_CHALLENGE, `05` PATH_RESPONSE | token (8) |
| `06` LAZY | none. The acknowledgement of this packet may take 50 ms |
| `07` SUM | row (1), distance to the newest packet in the sum (1), mask (2, or 8 if the highest bit of the row is set), length, sum. See [Repairing loss](#repairing-loss) |
| `08` REBUILT | low 16 bits of the newest packet rebuilt from sums (2), bitmap of it and the 15 before (2) |
| `1x` unordered | channel (1), number (4, or 2 if bit 3 of the type is set), optional fragment or parity header, optional length, bytes |
| `2x` latest | same as unordered |
| `3x` reliable | channel (1), segment number (4 or 2), optional length, bytes |
| `5x`, `6x` reliable without order | same as reliable. `5x` starts a message, `6x` continues one |

ACK starts with the word covering the highest number and the preceding 63,
then works backwards in groups of 64. Each word is big endian. Short ACK
types in ascending order select 1, 2, 4 and 8 **little-endian** bitmap bytes.
Bit zero reports the highest packet in both forms. Delay measures time since
that packet arrived, rounded down and capped at the field maximum.

Match the highest number to the latest number at or below the last sent
with those low bits. For a short ACK, if this lands in the last jump on key
change, search again just before the jump. If it lands after the jump while
the same bits also name a packet from before it that is not older than what was
acknowledged already, it cannot be told which is meant; ignore it. That is over
for all packets from the first on that reported one from after the jump. The same
holds for REBUILT. Ignore a short ACK carried in a
packet 32 or more behind the newest received. PING, LAZY, SUM and data frames
trigger acknowledgements. ACK-only packets can appear in the bitmap without
triggering a reply. CLOSE ends processing immediately.

The side that closed keeps the CLOSE packet for its idle timeout. It repeats it, byte for
byte, when a packet for that session comes from the address of the peer: at once the first
time, then at most after 50 ms, 100 ms and so on.

The high four bits of a data frame name the mode of its channel, which the channel byte
must match. All fragments of a message carry its message number. The low four bits are
flags. Undefined bits must be zero.

| Bit | Meaning |
| --- | --- |
| 0 | The length field is present. Without it the frame runs to the end of the packet |
| 1 | Unordered and latest: a fragment header follows, index (2) and count (2). Reliable: the message continues in the next segment |
| 2 | Unordered and latest: a parity header follows, row (1), fragment count (2) and length of the last fragment (2). Excludes bit 1. Reliable: the frame is one half of a segment, `00` for the first or `01` for the second (1) and the segment's length (2). It comes before the length field |
| 3 | Only the low 16 bits of the number are given. The receiver picks the closest to what it expects |

A sender may add PING frames to packets that carry messages or sums, to hide their length.

Unordered and latest frames carry at most 1120 bytes. Parity and every fragment but the
last carry exactly that. A reliable segment has up to 1400 bytes. Halves only occur for
segments longer than 1120, and the first one is the longer if the length is odd. Both
halves carry the segment's number and continuation bit. At 1200 bytes a sender cuts
segments of 1120. A
malformed frame, an undeclared channel, a mode mismatch or a window violation ends the
session. Whoever notices sends CLOSE with code 65535, unless the packet came from a new
address, so that the other side does not go on until its idle timeout.

A lone message costs 27 bytes on top of UDP: 7 header, 4 frame, 16 tag, and one more if it is
marked LAZY. An acknowledgement adds 6 to 13 bytes, up to 42 after much loss, and usually
shares a packet with data.

## Delivery

Number messages (reliable segments) from zero independently per channel
and direction. Send the low 32 or 16 bits and reconstruct either width as for
packet numbers. The reference starts at zero. For reliable traffic it is the
first missing segment. For unordered and latest it is the highest message
number seen, including incomplete messages. Ignore numbers that cannot be
reconstructed. A sender can always use 32 bits.

* **Unordered** messages are each delivered at most once, in any order.
  Drop numbers 16320 or more behind the highest delivered.
* **Latest** messages replace queued older ones, except one already partly sent.
  The receiver drops anything not newer than the last delivery.
* **Reliable** senders may have `window` segments outstanding, including
  the oldest unacknowledged one. Ignore segments below the first missing
  number. A segment at least `window` ahead of it is a violation. Retransmit
  under a fresh packet number with the original segment number. A gap delays
  only its own channel.
* **Reliable without order** differs only for the receiver. It delivers a message once all of
  its segments are there, from a `5x` to the first that does not continue. They stay in the
  window until all before them have come, so a segment is a repeat if it is held or below
  the first missing number. A message that starts within another one is a violation, at the
  latest when its turn comes.

Both peers need identical channel settings, agreed out of band. `repair`, `prompt`,
`max_age`, `priority` and `queue_bytes` only affect the sender. Nothing compares the settings when a session
begins. A difference shows with the first message that it concerns, which is not delivered.
A `window` larger than that of the peer may go unnoticed until something is lost.

Channels share one congestion controller and are served in strict priority
order. A busy high-priority channel can therefore starve the rest. Channels of
equal priority take turns, packet by packet.

## Address changes

A client may move to another address, by choice or because a NAT forgot it. The
session, its keys and its reliable data survive.

1. The client sends from the new address. After a deliberate move it sends at once.
2. The server sees an authentic packet, newer than all before, from an unknown
   address. It processes the packet, keeps sending to the old address, and sends
   PATH_CHALLENGE with a random token to the new one.
3. The client answers with PATH_RESPONSE carrying the same token.
4. If the answer arrives from the challenged address, the server switches. It
   resends unacknowledged reliable segments at once, without treating them as
   congestion. A new IP address also resets the RTT and congestion estimates.

Path frames are not acknowledged. Each further packet from the unproved address
earns another challenge with the same token. The server remembers one unproved
address per session: a newer packet from a third one takes its place, with a new token.
A challenge is 32 bytes, or 34 with a long packet number. A packet of 24 bytes, holding
one PING, can cause one.

Only the accepting side follows an address change. A client accepts packets only
from the server address it dialed, and a half-open session cannot move. During
the handshake a moved client starts again without its cookie.

The socket drivers offer `rebind`. A client bound to port 0 also rebinds by
itself after one second without any reply it was owed, with backoff up to eight
seconds. An idle client notices only when its next keepalive goes unanswered.

## Datagram size

Handshakes, interactive traffic and unreliable fragments keep to 1200 bytes. A reliable
channel with a backlog looks for a larger size, up to `max_datagram`, which is 1452 by
default and at most 8952. The search follows RFC 8899:

* A probe is a packet of PING frames only, one at a time. The largest allowed size is
  tried first, then the middle of what remains, three times each, down to 32 bytes.
* A lost probe says nothing about congestion, so probes stay outside congestion
  control. Silence of the whole path says nothing about size.
* Larger packets are used once the congestion window holds eight of them.
* A path may stop carrying larger packets. After a timeout the sender uses 1200 bytes
  first, so that something gets through. If larger packets are lost and only smaller
  ones sent later arrive, three rounds in a row, then the size is the reason. A burst of
  loss does not look like that, because the next larger packet arrives.
* The sender then returns to 1200 bytes, starts congestion control afresh, and searches
  again after a minute. After one second without any reply, and after a change of
  address, it also returns to 1200 bytes but searches again at once. A finished search
  is repeated after ten minutes.
* A segment that was cut for a larger packet then travels in two halves.

This needs a socket that forbids IP fragmentation. The Tokio driver sets that up with
the first burst. The blocking driver stays at 1200 bytes.

## Repairing loss

Unordered and latest messages may still be lost, but the sender works against that
for as long as a message is useful. That is `max_age`, or 500 ms without one.
`ChannelConfig::repair(false)` turns all of this off for a channel.

* **Retransmission.** A lost message or fragment is sent again if it can still
  arrive in time. A newer latest-wins message cancels repair of the older one once
  it is acknowledged.
* **Parity.** A message of 2 to 128 fragments can carry up to 64 parity frames, never
  more than it has fragments. They form a systematic Reed-Solomon code over GF(2^8)
  with polynomial `11d`. Row `r` weights fragment `i` with the scaled Cauchy coefficient
  `(255 XOR i) / ((255 - r) XOR i)`, so row 0 is a plain XOR. The last fragment is
  padded with zeros. Rows count from 0, and each frame carries the message number. Any
  `count` of the frames, fragments or parity, rebuild the message.
* **Sums.** Small frames, meaning whole messages or segments of up to 300 bytes, are
  protected together, see below.
The sender chooses the amount of parity from measured loss, burst length and round-trip
time, aiming to miss 0.02 % of messages. If retransmission alone gets there in time, it
sends no parity. All redundancy obeys three limits:

1. It counts against the congestion window and pacing like any other data.
2. Its running total cannot exceed the primary bytes sent plus 256 bytes per
   data packet, with at most 64 KiB of unused allowance.
3. After a sign of congestion parity stops, and at most one packet in two gets a sum,
   for one second or four round trips, whichever is longer. A small reliable message
   still gets one. After two timeouts in a row sums stop as well, since the window is
   then needed to find out when the path works again.

### Sums over several packets

A copy of a small message repairs only that message. A sum repairs whichever of up to 16
packets was lost, and it is no longer than the small frames of the largest of them.

* The source symbol of a packet is the concatenation of its small frames, in order, as
  far as they fit into 640 bytes, each exactly as encoded in the packet. A frame that does
  not fit is skipped. The 300 bytes above count payload only. The total length goes in
  front as a plain two-byte integer, and zeros fill it up to the longest symbol in the sum.
* A sum is `Σ f(row, p) · symbol(p)` over GF(2^8) with the polynomial above, where `p` is
  the packet number and `f(row, p) = 1 / ((128 + (row mod 128)) XOR (p mod 128))`. That is
  a Cauchy matrix, so any `n` sums over the same packets rebuild any `n` of them.
* The newest packet of a sum is the carrier's number minus the distance. Bit `i` of the
  mask, a big-endian integer, names the packet `newest - i`. A sender only names packets
  sent before the carrier.
* A receiver starts to keep small frames when the first sum arrives: those of 64 packets.
  It solves for the missing ones as sums and packets arrive. It holds at most 16 unsolved
  sums with at most 32 unknown packets each, and takes at most 3 sums per packet.
* A rebuilt symbol may hold nothing but message frames. They pass through the same
  duplicate detection as any other, so a packet that was only late delivers nothing twice.
* Rebuilt packets are not acknowledged but reported in REBUILT: bit `i` of its big-endian
  bitmap stands for the packet `i` before the newest one. The sender then does not
  send their messages again, but still treats the packet as lost for congestion control.

Sums ride in packets that leave anyway if there is room. The sender chooses their number:

* **For unreliable messages** from loss, burst length and round-trip time: the fewest
  after which 0.02 % of all messages or 1 % of the lost ones are still missed, whichever is
  more. That is between one sum in five packets and three per packet, and at least one per
  packet if larger traffic flows as well. If retransmission alone gets there in time,
  there are none.
* **For small reliable messages** a retransmission always succeeds in the end, but a lone
  one has no later packet that reveals its loss. It would wait for a probe timeout, about
  the round trip plus 11 ms. So once the path loses 0.1 % of packets, one to three sums
  follow each such message, enough that less than 0.8 % need a retransmission. The first
  comes after a sixteenth of the round trip, 1 to 6 ms, the next after twice that. If no
  other packet leaves by then, the sum gets one of its own.
* **For small unordered messages** of a channel with `ChannelConfig::prompt` the same as for
  small reliable ones, for what is worth more the sooner it comes. Without it a lost message
  whose retransmission is in time for `max_age` takes a round trip longer.

## Loss detection, congestion and pacing

The base is RFC 9002: smoothed RTT, probe timeouts with backoff and a ten-packet
initial window. It departs from it for interactive traffic on lossy links.

* **Loss detection.** Without observed reordering, three later packets or a short
  time margin prove a loss. Once reordering is seen, the sender waits for as long
  as the path has been reordering instead. A late acknowledgement takes a loss back.
* **Tail loss.** The first 20 probe timeouts in a row never exceed 50 ms, and later ones
  200 ms, or one base timeout if that is longer, so a session recovers quickly after a
  blackout. Data that leaves in the silence takes along what small packets before it held.
* **Random or congestion loss.** A standing queue marks loss as congestion. So do
  losses that keep striking while the delay is near the top of its recent range, which
  reveals a full buffer too small to add much delay. Without either sign of
  a queue the sender regresses loss on the amount in flight and on recent burst
  size over about 512 packets. Loss that clearly grows with load is congestion.
  Loss that clearly does not is the path's own and leaves the window alone. While
  undecided, the sender reduces once and watches. Congestion reduces the window to
  70 %, with the growth rate matched to that of a sender that halves.
* **Delay.** The window stops growing at 25 ms of queueing over the 10-second minimum RTT
  and drains a standing queue. For ten seconds after a message overtook less important
  data that was waiting, the limit is 6 ms, because the message cannot overtake what is
  in the network already. If more than half of the queue stays, and 12.5 ms at least,
  somebody else is filling it, and the sender stops yielding for ten seconds. Meanwhile it
  grows as CUBIC does (RFC 9438). If it was their queue that ended slow start less than ten
  seconds ago and the limit is 25 ms, slow start goes on once, until a loss. If the queue
  becomes 50 ms longer than what the others kept, it drains again, and gives that growth
  up if the addition was its own.
* **Small messages next to bulk.** While that limit of 6 ms holds, a queue that stays after
  one drain is not yet called somebody else's, because a line that gets slower meanwhile
  looks the same. A second drain decides. A message of up to 300 bytes that overtakes less
  important data may also leave up to three packets beyond a full window. This, the second
  drain and the quicker rules in the next two points do not apply for 30 seconds after
  somebody else's queue was found. Yielding more quickly would only make room for them, and
  what is sent on top of a full queue gets lost.
* **Room.** Where a queue of 10 ms or more was seen before, the next one will be noticed
  before anything is lost. There, after two round trips that filled the window and no
  queue, the window grows by one packet per round trip, then two, four and so on, up to an
  eighth. For 25 round trips after congestion it does so only up to what the path held
  then. While small messages overtake bulk, it begins after one round trip and with a 32nd
  of the window.
* **A slower line.** If for 50 ms less than 0.4 of the rate of the last two rounds
  arrives, behind a queue of more than 50 ms, the window becomes what arrives in the
  shortest round trip and 10 ms, provided that this halves it at least. It does not wait
  for the end of the round, which lasts as long as the queue. If the queue stays all the
  same, it was somebody else's, and the window goes back to what it was. While small
  messages overtake bulk, it looks every 20 ms, or every eight packets on a slow line. A
  queue of more than 12 ms that grew by a fifth of the time since the last look is enough
  then. The window becomes what arrives in the shortest round trip and 5 ms, provided that
  this is a sixth less at least. The growth of the queue is what counts there, not how much
  arrives: less also arrives when the sender itself holds back next to somebody else.
* **Pacing** lets bursts of ten packets or 2 ms of data through. It does not apply
  while fewer than ten packets are in flight, so request and response traffic never
  waits for it. If bursts themselves cause loss, it tightens to two packets or 2 ms of data.

All channels, reliable or not, obey the window. ACK-only and CLOSE packets do not.
Receivers acknowledge every eighth packet, after 5 ms, or at once when a packet
arrives out of sequence. A packet beyond the ordinary size counts as several. Any packet that
leaves earlier carries the acknowledgement.

If a sender expects a later packet to reveal the loss of this one, it marks it LAZY, and
the acknowledgement may take 50 ms. That holds for packets with nothing but small
unreliable messages, if one leaves at least every 40 ms. Once 1.5 % of packets are lost,
it only holds if a retransmission would come too late anyway. On a path with loss it does
not hold for packets that answer one just received, because then nothing may follow. The
sender allows for the longer delay in its probe timeout, and subtracts what the receiver
reports from its round-trip samples.

## Memory held for a peer

An authenticated peer can make the other side hold state. It is bounded per session.

| State | Bound |
| --- | --- |
| Reassembly, per unreliable channel | Four times the largest message, rounded up to whole fragments, and 64 messages. The oldest is evicted. A new message is ignored while more than twice this has been set aside for others that did not pay for it, at 4 bytes for each that arrived |
| Duplicate detection, per channel | One fixed window |
| Reliable receive, per channel | `window` segments of up to 1400 bytes and one message |
| Sent messages awaiting acknowledgement, per unreliable channel | `queue_bytes` and 4096 messages |
| Sent packets | 1984 and 16 probes, about 240 kB |
| Parity plans, per channel | 32 |
| Small frames for sums, once the peer sends sums | 64 packets of 640 bytes and 16 sums |
| Sent small frames, while sums may still need them | 16 packets of 640 bytes |

`Config::receive_memory_per_session` gives the payload total. It counts the bytes held,
not what was allocated for them: buffers are used again and grow by doubling, so they can
take up to twice as much. Queues keep the size that their busiest moment needed, and
`queue_bytes` does not count what is noted about each message, which for 4096 messages of
a byte is a few hundred kB per channel. Measured figures are in
[the benchmarks](benchmark.md#memory).

The first fragment of a message allocates room for all of it, within that budget. Rebuilding a message
costs at most 64 row operations over 143 KB, plus the inversion of a 64 by 64
matrix. The Tokio driver holds 1 MiB of receive buffer per socket, not per session.

## Threat model

Assumed attacker: reads, drops, delays, reorders, replays, forges and spoofs any
packet. Long-term private keys, the OS random source and both hosts are trusted.

| Threat | Response |
| --- | --- |
| Reading or changing traffic | AEAD over payload and header |
| Impersonation | Noise IK mutual authentication with pinned keys |
| Later theft of static keys | Ephemeral Diffie-Hellman protects past sessions once both ephemerals are erased |
| Replay | Monotonic packet numbers and a sliding window. A message inside INIT is tied to a recent cookie or token and delivered once per dial |
| Nonce reuse | Counter owned by the sealer, consumed before use, never reset |
| Spoofed-source floods | Few requests are answered without a cookie, all others need a stateless one. Replies are at most 5 % of the request, and nothing else is sent before the address is proved |
| Memory exhaustion | Caps on sessions, half-open sessions, channels, windows, queues and reassembly, listed above |
| Misuse of repair | Parity rows, counts and lengths are checked before use. A finished message ignores further frames. Sums are limited in number, span and size, and only messages come out of them. Forged loss reports only make a sender spend its own bounded redundancy |
| CPU exhaustion by handshake | A global rate limit, of which requests without a cookie get a part |
| Optimistic ACKs | Random skipped packet numbers |
| Redirecting a session with copied packets | A new address must return a token before it receives anything else |
| ICMP forgeries | Ignored; only the idle timeout ends a silent session |

### Known gaps

* No audit and no formal analysis. Fuzzing is random operations on the engine from
  seeds (`src/endpoint/fuzz.rs`), about an hour of CPU time so far. Nothing is guided
  by coverage, so parsers of handshakes and cookies see mostly valid input and bit
  flips.
* X25519 only. Recorded traffic is exposed to a future quantum attacker.
* Rekeying is a one-way ratchet. It limits key use and protects earlier epochs,
  but an attacker who steals a live secret can follow the session. Reconnect to
  get fresh Diffie-Hellman keys.
* All cryptography here is our own code: the handshake (X25519, ChaCha20-Poly1305, BLAKE2s),
  the key derivation (SHA-256, HMAC, HKDF) and AES-256-GCM. It passes the published examples
  and agrees with `ring`, and the handshake completes with `snow`, but nobody independent has
  reviewed it, and that it runs in constant time is by construction, not measured.
* Session ids and packet numbers are in the clear, so an observer can link
  packets, count them and see timing and sizes. `Config::padding` hides the length of
  messages, but not when they are sent, how many share a packet or how long pauses are.
* A client's identity is encrypted to the server's static key. Theft of that key
  exposes the client identities in recorded handshakes.
* An attacker on the path can still redirect encrypted traffic by rewriting
  addresses in both directions, as with any router. Racing copies of a client's
  packets from a forged address can delay a genuine move.
* Session ids do not change when a client moves, so an observer of both networks
  can link them.
* A server cannot move, and an outage longer than the idle timeout ends the session.
* Moves were tested on loopback and through a simulated NAT, not on a phone
  switching between Wi-Fi and mobile data.
* Redundancy costs bandwidth. In simulation all traffic together was up to 2.4 times the
  payload for a remote desktop session and up to 5.8 times for voice with small events.
  Events of 40 bytes alone took up to 16 times, 4.7 of which are due to headers and
  acknowledgements even without loss. Redundancy also makes loss on the path visible to
  an observer through packet sizes and rate.
* Sums are a poor answer to long outages. With 10 % loss in bursts of 8 packets and a round
  trip of 200 ms, 2.9 % of voice missed its deadline, where the copies used before missed 1.8 %.
* With a bottleneck queue of about 5 ms, bulk traffic took up to 2.3 times the
  share of a Reno flow in simulation. With a 200 ms queue it took less than its share.
* If the bottleneck buffers only about one packet, 20 to 60 % of a bulk sender's
  packets overflow, because the window never falls below four packets. A Reno flow
  loses about 29 % there.
* Rebuilding a message from parity costs the receiver CPU time. The worst case was
  5.7 ms on a phone, for 128 fragments with half of them missing. Only an authenticated
  peer can cause it. The default 64 KiB `max_message` allows at most 60 fragments.
* A peer decides what loss its sender sees. It can lie to raise the sender's rate
  towards itself, limited by the window of 1984 packets.
* An attacker who forges source addresses can use up the requests that are answered
  without a cookie. New clients then need a round trip more.
* One host, or one IPv6 /64, gets at most a quarter of the handshakes allowed per second.
  An attacker with several real addresses can still use up all of them and delay new
  sessions. Clients behind one address share its part. An accepted handshake also runs on the thread that serves
  existing sessions and delays them by its public-key work.
* CLOSE is sent once, and the same packet again when the peer goes on sending. A lost one
  goes unnoticed until the idle timeout if the closing program has ended by then.
* An early message has weaker protection than the rest of a session. Whoever steals the
  server's static key can read recorded ones and forge new ones from any client.
* A server remembers 4096 used resume tokens. When that is full, all tokens it issued
  become void and clients fall back to the full exchange. Resume
  tokens do not survive a server restart and are not shared between servers.
* There is no ECN. Larger datagrams are only tried by the Tokio driver.
* Congestion control, repair and the search for larger datagrams were tested in simulation
  and between network namespaces with the Linux kernel as router (`tests/paths.sh`), never
  across the internet, Wi-Fi or a mobile network.
* A failed socket send is treated as packet loss, because its destination may be
  spoofed. A blocked or missing network therefore appears as a timeout.
