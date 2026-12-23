# Delta snapshots

`velark::snapshot` encodes each game state against the newest snapshot the receiver has acknowledged, as Quake 3 did. A snapshot is an opaque byte string. Deltas name their baseline, so losing a snapshot or an acknowledgement never requires retransmitting it.

## Use

Create an `Encoder` on the sending side and a `Decoder` on the receiving side with the same `Config`: a `window` of 1 to 1024 retained snapshots and a `max_size` of 1 to 65535 bytes each.

1. Call `encode` with the current state. Send `datagram(limit)?` on a latest channel with `Sender::send` or `Profile::GAME_STATE.packet`.
2. Pass each received payload to `decode`. It returns the full state and a 9 byte `ack`. Send the ack on a latest channel in the other direction.
3. Pass incoming acks to `acknowledge`.
4. If `decode` fails and `Rejected::reply` returns bytes, send them like an ack. The next snapshot will be full.

Each end holds at most `window × max_size` state bytes, plus bookkeeping. Returned states share storage with the decoder's history, so states the application keeps are extra.

Choose `window` to span more than a round trip at the send rate. A window of 32 at 60 snapshots per second covers 533 ms. Once `window` newer snapshots have been encoded after the acknowledged one, the next one is full.

## Snapshots larger than a datagram

A datagram carries at most 1100 application bytes, and less on some paths. A full snapshot costs 5 bytes more than the state, and a delta can be large too. Nothing is truncated: `datagram` returns `Oversize` with both lengths. Passing the payload on anyway fails too: `Profile::packet` returns None above 1100 bytes and `Sender::send` returns `TooLarge` above the path limit.

State that cannot fit one datagram needs another path for its first full snapshot, and again after a long outage. `payload()` always holds the complete encoding, and `decode` accepts it from any transport:

- A [control stream](wire.md) record holds up to 16384 bytes and is reliable.
- `Sender::send_media` fragments larger values over datagrams. It is not reliable.

Deltas can return to datagrams once that snapshot is acknowledged. Its acknowledgement must arrive before `window` further encodes evict it, so send one reliable copy and then either stop encoding until `baseline()` is set or use a window longer than the wait. If an application never provides such a path, a state that does not fit is never delivered.

## Payload format

Integers are unsigned and big endian. These bytes are the application payload inside a Velark frame. The [v1 wire format](wire.md) is unchanged.

Full snapshot:

| Offset | Size | Meaning |
| --- | --- | --- |
| 0 | 1 | `0x10` |
| 1 | 4 | Snapshot id |
| 5 | rest | The state, 0 to `max_size` bytes |

Delta:

| Offset | Size | Meaning |
| --- | --- | --- |
| 0 | 1 | `0x11` |
| 1 | 4 | Snapshot id |
| 5 | 2 | Distance 1 to 1024. The baseline id is id minus distance, modulo 2^32 |
| 7 | 2 | Length of the new state |
| 9 | 4 | 32-bit FNV-1a of the new state |
| 13 | rest | Runs |

Acknowledgement, always 9 bytes: `0x12`, the snapshot id (4), the FNV-1a of its state (4).

Resync request, always 5 bytes: `0x13`, the id of the baseline that could not be used (4).

### Runs

Runs rebuild the new state from position 0 to its declared length. Offsets in the output and the baseline are the same. They alternate, starting with a copy:

1. A copy length. Copy that many baseline bytes from the current position.
2. A literal length followed by that many bytes, which are the next bytes of the new state.

Stop as soon as the output reaches the declared length, after either kind of run. No bytes may remain.

A run length is unsigned LEB128: seven value bits per byte, least significant group first, high bit set on all but the last byte. It uses at most three bytes and no unnecessary zero group.

A decoder rejects a payload where:

- a literal length is 0, or a copy length is 0 anywhere but the first run;
- a run passes the declared length;
- a copy reads past the end of the baseline;
- input ends early, or bytes remain after the output is complete;
- the declared length exceeds `max_size`, which is checked before allocating.

The encoder ends a literal only for three or more matching bytes, or for the end of the state. A decoder does not require that choice.

Example: a 32 byte state of zeros changes byte 2 to `58`. Snapshot 1 against snapshot 0 is `11`, `00000001`, `0001`, `0020`, the checksum, then `02 01 58 1d`: copy 2, one literal byte, copy 29.

## Ids, acks and recovery

Ids start at 0, or at the value given to `Encoder::with_first_id`, rise by one per encode and wrap. The decoder accepts only snapshots newer than its last one, by less than 2^31. Duplicates and reordered older snapshots are `Stale`.

The encoder keeps the last `window` snapshots. It ignores an ack whose id it never sent or has evicted, whose checksum differs, or which is not newer than the current baseline.

The decoder keeps the snapshots it accepted whose ids are within `window` of the newest. With equal windows, every baseline the encoder can name is one of them, so loss, reordering and duplication alone cannot produce a missing baseline. It can happen if the receiver's window is smaller, or its decoder was recreated. Then `decode` returns `MissingBaseline` and leaves the decoder unchanged. The resync reply clears the encoder's baseline only if it still names that id. A lost reply is repeated by the next delta. A recreated decoder cannot collide with its old self because it starts empty.

Replace both ends together when starting a new stream. A new encoder restarts its ids, which an existing decoder would treat as stale. An outage spanning 2^31 ids would do the same: at 60 per second that is over a year, far beyond the connection's idle timeout.

## What the checksum is for

QUIC already protects each datagram in transit. The checksum catches two ends that hold different bytes under one id: a coding bug, streams mixed up by the application, or an id reused after the counter wraps or restarts. It costs 4 bytes per delta and per ack and one pass over the state at each end. A single changed byte always changes the value, but other differences can collide. It is not authentication or any other security measure.

A failed check returns `Rejected::Checksum`, which also produces a resync reply.

## Hostile peers

Payloads are bounded and cannot make either end panic or grow past its window. A peer can send resync requests to force full snapshots and use more bandwidth. A sender controls the state anyway and can jump its own ids. Rate limit incoming datagrams with `Receiver::guarded`.

## Size on a synthetic world

These figures come from `cargo test --locked --test snapshot synthetic -- --nocapture`. The world is made up: 256 records of 16 bytes (id, two 32-bit coordinates, heading, health), 4096 bytes in all, so a full payload is 4101 bytes. Each tick, the stated share of records moves by up to 200 units on both axes and gets a random heading. There is no loss. Acks arrive `lag` ticks late. The window is 32, and the figures cover 500 ticks after 100 warm-up ticks. Sizes are payload bytes without the 6 byte Velark header. They describe this generator, not any real game.

With every record in a fixed slot:

| Moving per tick | Ack lag | Mean | Largest |
| --- | --- | --- | --- |
| 5% | 1 | 243 | 380 |
| 5% | 6 | 699 | 870 |
| 25% | 1 | 998 | 1156 |
| 25% | 6 | 1997 | 2127 |
| 100% | 1 | 2312 | 2345 |
| 100% | 6 | 2411 | 2444 |

Only some of these fit one datagram. When the same records form a packed list and one is removed and appended elsewhere every 10 ticks:

| Moving per tick | Ack lag | Mean | Largest |
| --- | --- | --- | --- |
| 5% | 1 | 525 | 3293 |
| 5% | 6 | 1538 | 3301 |
| 25% | 1 | 1231 | 3291 |
| 25% | 6 | 2458 | 3315 |
| 100% | 1 | 2414 | 3342 |
| 100% | 6 | 2736 | 3342 |

Runs compare bytes at equal offsets. Inserting or removing bytes shifts everything after them and defeats the delta. Lay state out in fixed slots, reuse free slots, and put variable-length data last. There is no entropy coding or field-level packing.
