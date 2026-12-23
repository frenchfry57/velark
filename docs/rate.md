# Choosing an application bitrate

QUIC congestion control limits what leaves the host. It does not tell an encoder to produce less, so queues fill and frames expire. `rate::Controller` closes that gap with advice. It reads measurements and returns a target in application bytes per second. It never sends anything, and it neither replaces nor bypasses congestion control.

The controller has been exercised in simulation and has not been tuned on real networks.

## Feed it

Create one controller per connection with `Config::new(floor, ceiling)`. Call `observe` a few times a second with `Path::snapshot`, optional `Signals` and the current `Instant`. Calls less than 100 ms apart are merged. A call dated before the previous one is ignored.

| Signal | Source |
| --- | --- |
| `expired` | `Tick::expired` from `Sender::flush`, `queue.expire(now)`, and `Admission::Expired` |
| `rejected` | `Admission::Full` from `Queue::push` |
| `sent_bytes` | Application bytes handed to QUIC. With `None`, the growth of `Path::udp_sent_bytes` stands in, including overhead and control streams |

`Queue::push` and `Queue::take` drop expired items without counting them. Call `queue.expire(now)` first and add what it returns.

## What it decides

| Condition | Default | Effect |
| --- | --- | --- |
| Packet loss, judged from at least 50 sent packets | 10% or more in two samples in a row | Keep 85% |
| RTT above the windowed minimum | 25 ms in two observations in a row, and not draining | Keep 85% |
| Expired or rejected items | Two observations in a row | Keep 85% |
| After a cut | 1 s, or four RTTs if longer | Hold |
| A sign of congestion not yet sustained | Half the loss or delay limit, or one expired item | Hold |
| Application used under 75% of the target | Averaged over about a second | Hold |
| Otherwise | 8% per second | Raise |

A second cut waits at least 400 ms or two RTTs, so the first can take effect.

The result is capped by the ceiling and by congestion window divided by RTT, then raised to the floor. The floor wins if the window supports less. `Decision::reason` says which rule applied.

The minimum RTT is remembered for 10 to 20 seconds. A longer route would look like a queue for that long, so there is a shortcut. If the third delay verdict in a run finds the queueing delay unmoved within 12.5 ms, the current RTT becomes the new minimum. A queue caused by this sender grows or drains as its rate changes.

## Apply the target

`Pacer` smooths what the queue releases. Give it headroom above the target, since encoders overshoot and a pacer set exactly at the target turns that into expired items. `Pacer` cannot change its rate on main, so build a new one:

```rust
const BURST: u32 = 2400;

fn new_pacer(rate: u64, now: Instant) -> Option<Pacer> {
    let mut pacer = Pacer::for_datagrams(rate, BURST, now)?;
    // A new pacer starts full. Spend that credit so a rebuild grants no burst.
    pacer.allow(BURST, now);
    Some(pacer)
}

// As work arrives and leaves.
if queue.push(item, now) == Admission::Full {
    signals.rejected += 1;
}
let tick = tx.flush(&mut queue, Policy::Deadline, &mut pacer, 32).await?;
signals.expired += tick.expired as u64;

// Every 200 ms.
let now = Instant::now();
let advice = controller.observe(Path::snapshot(&conn), std::mem::take(&mut signals), now);
encoder.set_bitrate(advice.target.saturating_mul(8)); // your codec, in bits per second
let wanted = advice.target.saturating_add(advice.target / 4);
if wanted.abs_diff(pacer_rate) > pacer_rate / 10 {
    if let Some(next) = new_pacer(wanted, now) {
        (pacer, pacer_rate) = (next, wanted);
    }
}
```

**Burst warning.** Every new `Pacer` starts with a full bucket. Rebuilding on each observation without spending it lets `BURST` extra bytes through every time, on top of the rate. Keep the burst small, spend the initial credit as above and rebuild only on a meaningful change. Spending it also discards whatever credit the old pacer had saved. A sleep computed by `wake_after` with the old pacer is stale, so compute it again.

[PR #6](https://github.com/frenchfry57/velark/pull/6) proposes `Pacer::set_rate` as the replacement for this rebuild.

The target counts application bytes. `Pacer` also counts the six-byte Velark header, which the headroom covers for large frames. Budget separately if you send many tiny ones.

## Simulation results

**These come from a model, not a network.** `tests/rate.rs` steps a single sender through a drop-tail bottleneck in 1 ms steps: 1,000,000 bytes/s, 40 ms round trip, a 250 ms buffer, 1200-byte packets and a 100 ms sender queue. The congestion window is a small stand-in with slow start, additive increase and a 0.7 cut. Quinn's Cubic, its pacer, ACK delay, RTT jitter and competing flows are all absent. The floor is 20,000 and the ceiling 4,000,000 bytes/s. Observations arrive every 200 ms.

| Scenario | Result |
| --- | --- |
| Start at 100,000 bytes/s | 80% of capacity after 26.6 s |
| Following 120 s | 962,070 bytes/s delivered, queueing delay 8 ms mean and 43 ms worst, no loss |
| Capacity drops to a quarter | Target within capacity after 3.8 s, queue under 25 ms after 10.6 s |
| Capacity returns | Target at 80% after 14.6 s |
| Route gains 100 ms | Lowest target 675,366 bytes/s, above 90% of capacity again after 5.6 s |

The loss rows start at 250,000 bytes/s, warm up for 45 s and measure 120 s. Except for the window model row, the window is held at 160,000 bytes so that only the controller reacts.

| Random, non-congestive loss | Delivered bytes/s | Loss back-offs |
| --- | ---: | ---: |
| 1% | 961,680 | 0 |
| 2% | 958,820 | 0 |
| 3% | 958,390 | 0 |
| 5% | 948,620 | 0 |
| 8% | 148,380 | 14 |
| 2%, window model | 211,590 | not counted |

The last row shows the window, not the controller, setting the pace. Loss shrinks the window and the target follows it.

Reproduce both tables with

```sh
cargo test --locked --test rate report -- --ignored --nocapture
```

## Limits

- Loss carries no cause. Random loss approaching the 10% limit drives the target down, because small samples often cross it by chance.
- A buffer shallower than the delay limit never shows enough queueing. With a 20 ms buffer and the window held, the simulation settled at 1,000,000 bytes/s delivered with 5.5% of packets lost.
- A queue built by another flow is cut against twice and then accepted as the new minimum. No fairness with other traffic has been tested or is claimed. Our own queue could be accepted the same way if it happened to hold still across three verdicts.
- The window cap assumes QUIC grows its window while the application sends near the current rate. An application far below it stays app-limited and the window stays put.
- A dip in window divided by RTT lowers the target at once. The climb back is at the normal 8% per second.
- A gap of more than 5 s between observations discards the evidence, so a caller that slow never backs off.
- The climb is slow by design. Set `Config::start` near the expected rate.
- An encoder that ignores the target keeps the queue expiring work, which walks the target to the floor.
- RTT and counters come from Quinn. Its packet counters cover every QUIC packet, reliable streams and bare acknowledgments included.
