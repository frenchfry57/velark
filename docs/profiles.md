# Mixing real-time traffic

These presets set local queue lifetimes. They are starting points for experimentation. Select an application budget using measurements on the target network.

| Example channel | Profile | Lifetime | Payload |
| --- | --- | --- | --- |
| 1 | GAME_STATE | 50 ms | Independent absolute snapshot |
| 2 | CURSOR | 16 ms | Absolute pointer position |
| 3 | VOICE | 40 ms | One encoded audio unit |
| 4 | VIDEO | 80 ms | An unordered fragment with a media header |

Use a separate reliable stream for start, stop, button transitions and codec changes. Negotiate channel meanings first. Validate the peer certificate, then select a per-peer Map and call recv_checked. An empty map denies every datagram. A map only checks channel and mode. Validate payload types and permissions in the application. The basic recv method skips this policy.

Build a Pending with the capture instant. Push it into a Queue with explicit slot and payload limits. Send a bounded batch with Sender::flush. Sleep until wake_after or earlier incoming work. Use Pacer::for_datagrams to allow full frames. Rates count Velark bytes before QUIC overhead. QUIC congestion control is still active.

Queue selection and expiration scan the queue. Use small queues. Strict priority can starve video under sustained interactive load, so opt in to [byte shares](scheduling.md) or use deadline ordering. Local acceptance cannot guarantee delivery. Keep one sender and one receiver per connection to preserve sequence state.

## Protect input while the media queue fills

Configure an empty queue with `reserve_interactive(slots, bytes)`. The method returns false for a nonempty queue or a reservation larger than either limit. Check that result. A 64-slot queue with 8 slots reserved will hold at most 56 non-interactive packets. The byte reserve works independently. Interactive packets can use all free capacity. A rejected replacement leaves the queued value intact.

The application assigns priority locally. Never trust peer-supplied priority labels. Reserving queue space cannot guarantee network delivery. The optional policy scans queued items on non-interactive admissions. Keep queues small and pick a send policy appropriate for the workload.

## Fixed-cadence microphone playout

Use one `playout::Playout` per source. Set the expected first frame, its local playout instant, the block interval and a window of 1 to 256 samples. A 10 ms block at 48 kHz contains 480 mono frames. The block must fit one media chunk. Keep the initial delay within the chosen window.

Call `insert` with a local monotonic arrival time. Poll at `next_deadline`. A missing sample signals a gap for the codec or application to conceal. The buffer never waits for missing packets. A stalled consumer gets the newest due tick and a skipped count. A new stream or sender counter reset needs a fresh buffer. Peer timestamps are metadata and cannot change the schedule.

The storage ceiling is 256 times the media body limit per source plus bookkeeping. Bound the number of sources independently. The demo uses deterministic arrival and playout clocks around a live loopback transfer. It does not measure device audio latency.
