# Hours under load

Do the engine and the kit stay correct, fast and bounded in memory when they run for long? Two programs try it over real UDP on loopback, and seeded tests look for faults with seeds that nobody has tried.

```sh
cargo run --release -p velark-native --example soak -- 10 24 5    # the engine alone
cargo run --release -p velark-kit --example soak -- 10 24 5       # rooms, state, calls, streams, pipes
crates/velark-kit/tests/fuzz.sh 600                               # seeded tests for ten minutes
```

The numbers of a soak are minutes, clients, minutes of a round, and a seed. Memory and open files are read on Linux only. The workflow [`soak.yml`](../.github/workflows/soak.yml) runs all three every Sunday, and by hand for as long as you like. Pull requests do not wait for it.

## What a soak does

Clients send every kind of traffic at once, both ways. They come and leave with a goodbye, without a word, or because the server ends the session. Those of the engine also move to other addresses, while garbage and a client with an unknown key arrive at the server. Those of the kit fall asleep for longer than the idle timeout and have to find their way back into their room. After each round all are gone.

It fails if

* a message is changed, comes twice, or comes out of order where order is promised,
* something reliable does not arrive although its session ended properly,
* a session, a room or an open file stays behind,
* what the empty server holds grows by more than 512 KiB from the first round to the last,
* the memory of the last quarter is more than 10 % above that of the second, with some slack: 8 MiB for the process, 1 MiB for the heap of the server,
* more than one dial in a hundred fails.

We planted a leak, a message handled twice and one that is thrown away, one at a time. It reported each of them.

*In time* is a limit for each class in the program, for example 100 ms for voice in the engine. State and video may be replaced by newer ones, so not all that is missing was lost. Clients and server share one machine, and their CPU time is counted together.

## Bad links

Measured on 2026-12-27 on GitHub's shared `ubuntu-latest` runners (x86-64), with `netem` on loopback, which acts on both ways. Every row is one run. Nothing was changed, doubled or out of order in any of them, and nothing reliable was missing.

The engine, 24 clients for 8 minutes, or 12 on the narrow link and 300 on the last:

| Link | Voice in time | Voice p50 / p99 / p99.9 | Events p99 | Video in time | Files p50 / p99 |
|---|--:|--:|--:|--:|--:|
| 20 ± 15 ms, 10 % loss | 99.20 % | 24 / 84 / 193 ms | 115 ms | 75.85 % | 0.51 / 13.9 s |
| 80 ± 5 ms, bursts of loss (0.5 % begin, 20 % end) | 94.98 % | 80 / 111 / 160 ms | 270 ms | 93.61 % | 0.28 / 1.5 s |
| 10 ms, 10 % twice, 30 % early, 1 % damaged | 99.98 % | 10 / 30 / 42 ms | 30 ms | 99.36 % | 0.62 / 7.2 s |
| 5 ms, 60 Mbit/s for all, a queue of 200 packets | 98.97 % | 39 / 80 / 121 ms | 99 ms | 77.57 % | 1.4 / 26 s |
| Loopback alone, 300 clients | 100.00 % | 0.4 / 1.8 / 2.3 ms | 1.8 ms | 99.99 % | 1.1 / 5.0 ms |

The kit, 24 clients in rooms of 6 for 5 minutes, or 100 on the last. A message to the others in a room takes the way twice:

| Link | Chat p50 / p99 | Voice in time | Video in time | Pipes p50 / p99 |
|---|--:|--:|--:|--:|
| 10 ms | 20 / 21 ms | 100.00 % | 100.00 % | 42 / 104 ms |
| 10 ms, 10 % twice | 20 / 21 ms | 100.00 % | 100.00 % | 42 / 104 ms |
| 10 ms, 1 % damaged | 20 / 43 ms | 99.75 % | 99.99 % | 51 / 352 ms |
| 10 ms, 30 % early | 20 / 45 ms | 100.00 % | 86.42 % | 0.52 / 9.4 s |
| 20 ± 15 ms, 10 % loss | 52 ms / 2.1 s | 99.23 % | 75.60 % | 1.3 / 10.0 s |
| 80 ± 5 ms, bursts of loss | 164 / 377 ms | 84.35 % | 77.93 % | 0.54 / 1.7 s |
| Loopback alone, 100 clients | 0.1 / 2.0 ms | 100.00 % | 100.00 % | 0.8 / 3.3 ms |

What this shows:

* On ways of up to 20 ms, voice and calls hold up even with much loss. What suffers is what may wait, and most of all pipes and files.
* A link that lets every third packet overtake the others by 10 ms loses nothing, and still makes pipes twelve times slower at the median. We have not found out why.
* On a link of 160 ms and more there and back, the limit of 200 ms for voice leaves little for the jitter buffer, so 15 % came too late.
* The run with bursts of loss was reported as a failure: the heap of the server rose from 19.8 to 23.1 MB within its 5 minutes. It held 1.22 MB once all had left, as in the other runs, so nothing had leaked.
* Video has to keep to the bit rate that the kit advises. An earlier version of the soak did not, and then 35 to 37 % of it came in time on the links with 10 % loss or many early packets, and some files took longer than the 20 s for which the program waits.
* With 300 clients of the kit the one thread of the server was too slow. Chat took 6.6 s at the median, and most calls ran out of time.

## Memory

An empty server of the kit held 1.22 to 1.24 MB after each of three rounds, with up to 389 sessions of 24 clients in 8 minutes. That of the engine held 1.34 and then 1.35 MB (308 sessions, 6 minutes, ARM). Most of it is there from the start. Each run kept its number of open files.

## Faults found

* The pipes of the kit took over a number of the peer before they checked it. Fixed in #281, with a test and the seed that found it.
