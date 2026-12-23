# Mixed traffic under overload

Does video crowd out voice and controls when there is more to send than the budget allows?

```sh
cargo run --locked --release --example mixed
```

For ten seconds, one authenticated loopback connection is offered three classes of synthetic traffic every 10 ms: a 32-byte cursor update, a 192-byte voice packet and six 960-byte video packets. That is about 600 kB/s of payload against a pacer limit of 280 kB/s. The queue holds six packets, two of which are reserved for interactive traffic, and sends by priority.

Every packet falls into exactly one group:

| Column | Meaning |
|---|---|
| `local_drop` | Never sent, because the queue replaced, refused or expired it, or the run ended |
| `missing` | Sent but never received |
| `late` | Received after the lifetime of its profile: 16 ms for the cursor, 40 ms for voice, 80 ms for video |
| `useful` | Received in time |

`delivered_p99_us` runs from the offer to the delivery to the application and includes late packets, but not those dropped or missing.

## Results

Three runs on one Android phone with other work in the background:

| Class | Offered | Useful | Local drop | Missing | Late | Delivered p99 |
|---|--:|--:|--:|--:|--:|--:|
| Cursor | 1000 | 1000 | 0 | 0 | 0 | 1.3 to 2.3 ms |
| Voice | 1000 | 1000 | 0 | 0 | 0 | 1.3 to 2.3 ms |
| Video | 6000 | 2654 to 2655 | 3345 to 3346 | 0 | 0 | 11.5 to 11.7 ms |

The overload falls on video alone, and it is dropped before it is sent rather than delivered late.

Loopback loses nothing and has no real bottleneck, so this tests the queue, the pacer and the priorities, not congestion control. It uses `velark`, not `velark-native`.
