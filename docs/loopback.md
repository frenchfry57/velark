# Loopback latency

Velark adds a few microseconds to the median round trip of direct Quinn on this device. No consistent p99 difference was found. Both take roughly six times as long as raw UDP at the median.

## Results in microseconds

| Run | Transport | p50 | p95 | p99 | p99.9 |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | Raw UDP | 19.00 | 20.23 | 56.92 | 112.31 |
| 1 | Quinn DATAGRAM | 106.46 | 136.62 | 174.15 | 431.08 |
| 1 | Quinn control | 108.08 | 141.62 | 222.46 | 607.62 |
| 1 | Velark latest | 109.23 | 139.38 | 177.15 | 357.77 |
| 2 | Raw UDP | 19.46 | 26.15 | 67.77 | 110.08 |
| 2 | Quinn DATAGRAM | 110.15 | 155.46 | 267.69 | 1090.46 |
| 2 | Quinn control | 110.54 | 157.46 | 282.69 | 924.85 |
| 2 | Velark latest | 119.00 | 173.85 | 284.54 | 980.69 |
| 3 | Raw UDP | 19.08 | 20.85 | 51.31 | 148.23 |
| 3 | Quinn DATAGRAM | 111.08 | 161.85 | 378.15 | 1200.69 |
| 3 | Quinn control | 110.46 | 152.54 | 372.31 | 1249.85 |
| 3 | Velark latest | 114.38 | 158.46 | 251.15 | 776.00 |

The two Quinn rows run identical code over separate connections. Their disagreement is the noise floor, up to 48 µs at p99 here. Treat smaller differences as unresolved.

The median per-block p50 difference from Quinn was +2.77, +9.46 and +3.38 µs for Velark, against +1.77, +0.31 and -0.23 µs for the control.

## Correction to the first experiment

An earlier version of this page reported a p99 of 268.230 µs for Velark and 142.461 µs for Quinn, from commit `1ff8cc0`. That test ran each transport in one stretch and always in the same order, and most of the gap came from one of its three runs. It did not recur with interleaved measurements. The order made a brief system event look like a property of one transport.

## Method

Each run opens one connection per arm and measures 100 blocks. A block visits all four arms once in random order, with 20 discarded and 200 measured echoes each. That gives 20,000 samples per arm. One 256-byte payload is outstanding at a time over IPv4 loopback. Every reply is checked. Handshakes are excluded. Percentiles use nearest ranks.

These runs used the library at commit `6bbd41e`, Rust 1.100.1 in Termux on aarch64 Android, a release build and a single-thread Tokio runtime. **Other software was compiling on the device**, which inflates the tails. Compare rows within a run, not across runs or with other published figures.

Raw UDP omits authentication, encryption and congestion control. Direct Quinn returns the received buffer, while Velark builds a new framed reply. Results cover one idle-link echo at a time. They say nothing about loss, bandwidth pressure, codecs, rendering or internet paths.

## Reproduce

```sh
cargo run --release --locked --example latency
```

Add `-- --csv` to print every sample as transport, block, sample index and round-trip nanoseconds.

[Issue #10](https://github.com/YVL113/velark/issues/10) tracks broader comparison work, including sustained mixed traffic and controlled network impairment.
