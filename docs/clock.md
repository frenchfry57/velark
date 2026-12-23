# Peer clock synchronization

`velark::clock` estimates where a peer's clock stands relative to the local one, with a bound on the error. Use it to record the synchronization uncertainty that [one-way measurements](metrics.md) need. It is an application payload inside ordinary v1 datagrams. The [wire format](wire.md) is unchanged and nothing happens unless both applications use it.

## Timestamps

Each endpoint creates a `Clock` around an `Instant` it chooses, usually when the connection opens. A timestamp is the number of whole microseconds since that epoch, as an unsigned 64-bit value no larger than 2^62 − 1. No wall-clock time or uptime goes on the wire, only the age of the epoch. Use one `Clock` per connection for probes, replies and every other timestamp sent to that peer.

The offset is the peer timestamp minus the local timestamp at the same moment, a signed 64-bit count of microseconds. The limit on wire values keeps every difference within range. Timestamps do not wrap in any realistic lifetime.

## Payloads

Both payloads are exactly 22 bytes. Integers are unsigned and big endian.

Probe:

| Offset | Size | Meaning |
| --- | --- | --- |
| 0 | 1 | Version, 1 |
| 1 | 1 | Kind, 1 |
| 2 | 4 | Probe identifier |
| 6 | 16 | Zero |

Reply:

| Offset | Size | Meaning |
| --- | --- | --- |
| 0 | 1 | Version, 1 |
| 1 | 1 | Kind, 2 |
| 2 | 4 | Identifier copied from the probe |
| 6 | 8 | Responder's timestamp when the probe arrived |
| 14 | 8 | Responder's timestamp when it built the reply |

For example, probe 0x01020304 is `01 01 01 02 03 04` followed by 16 zero bytes. A reply to it from a peer that received it at 1000 µs and answered at 1005 µs is `01 02 01 02 03 04 00 00 00 00 00 00 03 e8 00 00 00 00 00 00 03 ed`.

Reject any other length, version or kind, a probe with a nonzero padding byte and a timestamp above 2^62 − 1. The padding makes both directions the same size, so serialization adds equal delay and a reply is never larger than its probe.

Identifiers start at zero and wrap modulo 2^32. They match replies to probes and are not secrets. Protection against outsiders comes from the authenticated connection.

## Exchange

Give the payloads their own channel in unordered mode, since latest mode would discard reordered replies. The initiator calls `Prober::probe`, sends the result and later passes the reply to `Prober::accept`. The responder passes the probe to `Clock::reply` and sends the result back. Either or both peers may probe. `Payload::parse` tells which kind arrived.

```rust
// Responder, for a datagram accepted on the clock channel.
let received = Instant::now(); // as soon as the datagram is read
if let Some(reply) = clock.reply(&message.payload, received, Instant::now()) {
    sender.send(CHANNEL, Mode::Unordered, &reply)?;
}
```

Take each `Instant` in the right order. The time given to `probe` and `reply` must not be later than the send, and the arrival times given to `reply` and `accept` must not be earlier than the arrival. Time spent in local queues then counts as path delay. It widens the bound without breaking it, so send these payloads directly and read them promptly.

A probe loses its place when its reply arrives or its timeout passes (2 s by default). At most 16 may be outstanding, and `probe` returns None beyond that. Choose an interval longer than the timeout divided by 16 to keep probing through total loss. One probe every 200 ms to 1 s is reasonable. `Clock::reply` answers every valid probe, so bound the rate with `Receiver::guarded`.

A reply is refused when:

| Reason | Condition |
| --- | --- |
| Malformed | Not a valid reply payload |
| Unsolicited | No outstanding probe has this identifier. Covers duplicates |
| Stale | The round trip exceeds the timeout |
| Reversed | The reply was sent before the probe arrived, on the peer's clock |
| Impossible | The peer's turnaround exceeds the round trip by more than 2 µs plus the drift allowance, or local time ran backwards |

A refused reply that names an outstanding probe still consumes it. After an expired probe has been pruned by a later call to `probe`, its reply counts as unsolicited.

## One exchange

Let t1 be the probe's send time and t4 the reply's arrival on the local clock, with t2 and t3 the peer's two timestamps. Neither one-way delay can be negative, so the offset lies between t3 − t4 and t2 − t1. The estimate is the midpoint. The delay is (t4 − t1) − (t3 − t2), and the offset is within delay/2 of the estimate.

This holds for any split of the delay between the two directions. A lopsided path puts the truth near one edge of the bound, and no four-timestamp exchange can detect that.

Velark widens the interval by 1 µs at each end for truncation. It adds the drift that could accrue during the round trip to the upper end. The reported uncertainty is half the widened interval.

## The estimate over time

`Prober` keeps the most recent samples, 8 by default and at most 64. A sample's uncertainty at a later time is its initial uncertainty plus `drift_ppm` times its age. `estimate` returns the one sample that is currently smallest. A low-delay exchange therefore stays preferred until drift has eroded its advantage. Samples older than `max_age` (60 s) are ignored, and with none left the result is None.

The default `drift_ppm` of 200 allows for two clocks that are each wrong by 100 parts per million in opposite directions. It adds 1 µs for every 5 ms of age, or 12 ms after a minute. Raise it for poor clocks, up to 10000.

When a new sample cannot agree with an older one even after ageing, the older one is discarded and `contradictions` goes up. The newest measurement wins.

### What the bound promises

The true offset at the time passed to `estimate` is within `uncertainty` of `offset` if all of these hold from the underlying exchange until then:

1. The peer reported honest timestamps, taken in the order described above.
2. The two clocks' rates differed by no more than `drift_ppm`.
3. Neither monotonic clock jumped or paused. Some systems stop `Instant` during suspend.

It does not promise anything else.

- A peer is authenticated but may lie. It can claim any offset, and by overstating its turnaround it can make a sample look precise and preferred. It can also displace good samples with contradicting ones. Never base authorization, ordering of privileged actions or billing on these values.
- A broken assumption goes unnoticed until a later sample contradicts an older one, and small errors may never do so. Zero contradictions do not show that the bound holds.
- It is a worst case, not a standard deviation. Averaging does not shrink it, and the typical error is often much smaller.
- One-way delays computed from converted timestamps inherit the whole uncertainty. Report it beside them. On an asymmetric path this can exceed the delay being measured.

## Converting timestamps

`Prober::to_local` takes a peer timestamp, for example one carried beside a sample, and returns a local `Instant` with its own uncertainty. It uses the sample that is best now and widens for drift over the time between that sample and the event, so old events are less certain than recent ones. It adds 1 µs for truncation of the peer's timestamp. It returns None without a usable sample, for a value above 2^62 − 1, or if the platform cannot represent the instant.

The same three assumptions must hold over the whole span between the event and the sample. `max_age` limits how old the sample may be, not how old the event may be.

For a one-way delay, subtract the converted send time from the local arrival time. The result can be negative when the uncertainty exceeds the delay, so compare the two `Instant` values with that case in mind.

## Testing

`tests/clock.rs` runs the prober against simulated peers with known offsets, lopsided delays, jitter, loss, duplication, reordering, drift up to the configured rate and forged replies, checking the true offset against every reported bound. It also completes one exchange over a loopback session. The simulation does not model suspend, rate changes within an exchange beyond the configured drift, or real network hardware.
