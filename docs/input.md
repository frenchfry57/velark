# Per-tick input

A game client sends one small input per simulation tick. A latest channel loses a button press when its datagram is lost. A reliable stream holds every later input behind the lost one. `velark::input` instead repeats in each datagram the inputs the server has not acknowledged, so the next datagram covers the loss.

The server stays authoritative. It takes exactly one input per simulation tick, or learns that the input is missing at the moment it is needed.

## Use

Both ends use the same `Config`: inputs of 1 to 255 bytes at most, a client `history` of 1 to 255 ticks and a server `max_lead` of 1 to 128 ticks. An input may be empty.

Agree on the server's first tick over a reliable [control stream](wire.md). Create the client's `History` at that tick plus the one-way delay in ticks plus the target lead, and the server's `Buffer` at the first tick.

On the client, once per client tick:

1. Pass each received acknowledgement to `History::acknowledge`. Give its `margin`, if any, to `Nudge::observe`.
2. `push` the input of this tick.
3. Send `payload(limit)` with the value of `session::payload_limit`.
4. Wait for `Nudge::period(nominal, now)` before the next tick.

On the server, once per server tick:

1. Pass each received payload to `Buffer::receive`.
2. `take` the input for this tick and simulate it. If it is None, repeat the previous input or neutralise it.
3. Send `ack()` to the client.

## Which channel mode

Send inputs on an **unordered** channel, either with `Sender::send` or as a `Profile` packet:

```rust,ignore
const INPUT: Profile = Profile { mode: Mode::Unordered, ..Profile::GAME_STATE };
```

A latest channel drops a datagram that arrives after a newer one. The newer payload usually repeats everything the older one carried, but not the ticks it had no room for, and with a short history that is most of them. The `Buffer` sorts inputs by tick and discards copies itself, so it needs no help from the protocol. The queue does not replace unsent unordered packets, so keep their lifetime short, a few ticks.

Send acknowledgements on a **latest** channel (`Profile::GAME_STATE`). Only the newest matters.

## Lead is what makes redundancy work

The server needs tick `t` when it simulates `t`. A later datagram can only help if it arrives before then. So the client must run ahead: with a lead of L ticks, the next L datagrams can each still deliver tick `t`.

- With steady delay, any run of up to L lost datagrams costs nothing. A run of L + n costs n ticks. This assumes `history` is at least L + 1. It is tested for leads of 1, 3 and 8 ticks.
- With no lead, redundancy recovers nothing in time.
- Jitter comes out of the lead. A datagram that arrives j ticks late has j ticks less to spare.

Set `history` to about the target lead plus the spread of the jitter plus one. Older ticks have normally been simulated by the time their copy arrives, so a longer history only costs bytes.

## What is left out

A payload carries consecutive ticks ending at the last one pushed. It never skips a tick in the middle. When the unacknowledged ticks do not fit in the byte limit, **the oldest are left out**, and `Bundle::omitted` says how many. When the history is full, `push` discards the oldest tick, and `History::evicted` counts those that were still unacknowledged. A discarded tick may well have reached the server. With a history shorter than the round trip, this count rises all the time.

With everything acknowledged, the payload still carries the newest input, so that the server can tell a client that is behind how far behind it is.

## Server rules

Let `next` be the tick the next `take` returns. For each tick in a payload:

| Tick | Outcome |
| --- | --- |
| `next` to `next + max_lead` | Stored, unless already held. The first input received for a tick stays |
| Further ahead, by less than 2^31 | Not stored. Counted as `ahead` on every arrival |
| Behind `next` | Never applied. Counted as `late` once if it was taken without an input, else as a duplicate |

The buffer remembers the last 256 ticks taken. A copy older than that counts as `late` each time.

**A client cannot bank inputs.** The server's clock alone advances the buffer, one input per tick. A client running fast gains nothing: at most `max_lead + 1` inputs wait in the buffer. A client that holds inputs back and sends them in a burst finds them late. The most a client can have in reserve is `max_lead + 1` ticks, so choose `max_lead` only as large as the worst honest jitter and lead require. If the server runs several ticks in a row to catch up, it takes several inputs.

`take` returns None both for a lost input and for a client that is deliberately silent. An application that repeats the previous input should stop after a few ticks.

## Acknowledgement and pacing

An acknowledgement holds the server's next tick and how many ticks from there on are held without a gap. The client drops everything before the first tick it cannot account for, including ticks already simulated, which nothing can change now.

It also holds the **margin**: how many ticks early the newest input of a payload was, when that input was news to the server. Zero means just in time and negative means late. Redundant copies are not measured. Of several measurements between two acknowledgements, the smallest is reported.

`Nudge` turns margins into a tick period. It takes the smallest margin of the last half second and leaves the rate alone if that is the target or one tick above. Otherwise it asks for 10,000 ppm per tick of error, at most 50,000 ppm (5 %) either way. The rate moves by at most 100,000 ppm per second. After a second without feedback it returns to nominal. The target must be well below `max_lead`.

At 5 %, correcting one tick takes 20 ticks. For a large error, after joining or a long stall, call `History::restart` with a better tick, taken from `Feedback::server_tick`, and `Nudge::reset`.

## Payload format

Integers are unsigned unless stated and big endian. These bytes are the application payload inside a Velark frame. The [v1 wire format](wire.md) is unchanged.

### Inputs

| Offset | Size | Meaning |
| --- | --- | --- |
| 0 | 1 | `0x20` |
| 1 | 4 | The first tick carried |
| 5 | 1 | Number of consecutive ticks, 1 to 255 |
| 6 | rest | Runs, oldest first |

Each run stands for consecutive ticks with the same input:

| Offset | Size | Meaning |
| --- | --- | --- |
| 0 | 1 | Number of ticks, 1 to 255 |
| 1 | 1 | Input length n, 0 to `max_input` |
| 2 | n | The input |

The run counts must add up to the number of ticks, with no bytes left over. Adjacent runs must differ. A receiver rejects the whole payload otherwise and changes nothing.

Example: `20 01020304 03  02 02 61 62  01 00` gives `ab` to ticks `0x01020304` and `0x01020305` and an empty input to `0x01020306`.

### Acknowledgement

Always 8 bytes.

| Offset | Size | Meaning |
| --- | --- | --- |
| 0 | 1 | `0x21` |
| 1 | 4 | The server's next tick |
| 5 | 1 | Ticks held from there on without a gap, 0 to `max_lead + 1` |
| 6 | 2 | Signed margin in ticks, `0x8000` if there is none |

Example: `21 01020304 03 0002`: every tick through `0x01020306` is accounted for, and the client is two ticks early.

Ticks wrap. Two ticks less than 2^31 apart are ordered correctly.

## Loss, measured in simulation

These figures come from `cargo test --locked --test input redundancy -- --nocapture`. It is a simulation in whole ticks: 100,000 ticks, a lead of 4, a one-way delay of 3 ticks, no jitter or reordering, inputs of 8 bytes, and acknowledgements lost at the same rate as inputs. "Bursts" enters a loss burst on 1 % of datagrams and leaves it with 30 % per datagram. Sizes are the mean payload plus the 6 byte Velark header, without QUIC, UDP or IP headers, which usually outweigh all of it. Each cell gives the share of ticks simulated without their input and the size. History 1 is a single input per datagram. All columns see the same losses.

| Loss | Input | History 1 | History 5 | History 64 |
| --- | --- | --- | --- | --- |
| 1 % | new every tick | 0.976 %, 22.0 B | 0.000 %, 62.0 B | 0.000 %, 82.2 B |
| 1 % | new on 1 tick in 10 | 0.976 %, 22.0 B | 0.000 %, 26.0 B | 0.000 %, 28.0 B |
| 5 % | new every tick | 5.092 %, 22.0 B | 0.000 %, 62.0 B | 0.000 %, 83.0 B |
| 5 % | new on 1 tick in 10 | 5.092 %, 22.0 B | 0.000 %, 26.0 B | 0.000 %, 28.1 B |
| 20 % | new every tick | 20.144 %, 22.0 B | 0.046 %, 62.0 B | 0.046 %, 87.0 B |
| 20 % | new on 1 tick in 10 | 20.144 %, 22.0 B | 0.046 %, 26.0 B | 0.046 %, 28.4 B |
| bursts | new every tick | 3.121 %, 22.0 B | 0.722 %, 62.0 B | 0.722 %, 83.8 B |
| bursts | new on 1 tick in 10 | 3.121 %, 22.0 B | 0.722 %, 26.0 B | 0.722 %, 28.1 B |

Bursts longer than the lead are still lost. These runs describe the generator, not any real network.

## Trust and limits

**Inputs are untrusted.** QUIC authenticates who sent them, not that they are possible in the game. Check ranges, rates and permissions in game logic. A modified client can send anything of up to `max_input` bytes each tick, or send its input as late as the lead allows.

Each `Buffer` holds at most `(max_lead + 1) × max_input` input bytes plus bookkeeping. One payload costs at most 255 ticks of work. Rate limit incoming datagrams with `Receiver::guarded`. Use one `History`, `Buffer` and `Nudge` per client and connection.

There is no encoding of one input as a difference from another, only the run-length encoding above. A payload never exceeds one datagram.
