# Benchmarks

Two kinds of measurement: a deterministic simulation of lossy networks, and
latency, throughput and scale on a phone's loopback. **Nothing here was measured on
a real network.**

In short:

* A small reliable event that gets lost no longer waits for a timeout. Alone on a path with 1 or
  5 % loss and 10 ms round trip, 99 of 100 arrive within 6 ms instead of 21. The path takes 5.
* With 5 % random packet loss, at most 0.01 % of voice messages missed their deadline. No
  session died and no reliable event was lost.
* That costs bandwidth: a remote desktop session needs up to 1.7 times its payload at 5 %
  random loss and up to 2.4 times in the worst cases, against 1.05 without loss. Voice and
  events alone need 1.9 times without loss, and up to 5.8 at 20 %.
* A plain connection gets its first answer after two round trips, one fewer than before. An
  early message with a token needs one.
* An encrypted 256-byte echo takes a median of 34 µs on one thread, 18 µs more than raw
  UDP and 1.5 more than before. Quinn adds 82 µs to a Tokio socket, this crate 15.
* Bulk throughput is 178 MB/s, 20 % more than Quinn. Many sessions are not faster than
  before, at 2 to 3.5 times the rate of Quinn.

## Loss

"Before" is the version that sent copies of small messages, "after" the one that sends
sums. The first version of this crate had no repair and missed 5 to 59 % of voice at 5 %
random loss.

A simulated remote session: 3 Mbit/s video at 30 frames per second and 60 Hz input as
latest-wins state in opposite directions, voice at 50 messages per second and 10
reliable events per second both ways. Voice counts as missed after 150 ms and a
video frame after 200 ms, or if it never arrives. Input age is the age of the newest
received state, sampled every 5 ms. "Wire" is bytes sent per byte of payload,
including acknowledgements. Three seeds of 120 simulated seconds per row. Each cell
shows before → after.

| Packet loss | RTT ms | Voice missed % | Voice p99 ms | Video missed % | Input age p99 ms | Event p99 ms | Wire |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 % | 20 | 0.00 → 0.00 | 10 → 10 | 0.00 → 0.00 | 26 → 26 | 10 → 10 | 1.06 → 1.05 |
| 0 % | 80 | 0.00 → 0.00 | 40 → 40 | 0.00 → 0.00 | 56 → 56 | 40 → 40 | 1.06 → 1.05 |
| 0 % | 200 | 0.00 → 0.00 | 100 → 100 | 0.00 → 0.00 | 116 → 116 | 100 → 100 | 1.07 → 1.05 |
| 1 % | 20 | 0.00 → 0.00 | 32 → 10 | 0.00 → 0.00 | 27 → 28 | 10 → 11 | 1.08 → 1.07 |
| 1 % | 80 | 0.01 → 0.01 | 40 → 41 | 0.01 → 0.00 | 59 → 57 | 45 → 41 | 1.26 → 1.26 |
| 1 % | 200 | 0.01 → 0.00 | 102 → 100 | 0.01 → 0.01 | 116 → 116 | 100 → 101 | 1.46 → 1.51 |
| 5 % | 20 | 0.00 → 0.00 | 36 → 36 | 0.00 → 0.00 | 41 → 41 | 26 → 11 | 1.15 → 1.14 |
| 5 % | 80 | 0.03 → 0.01 | 60 → 83 | 0.02 → 0.00 | 71 → 71 | 56 → 45 | 1.56 → 1.53 |
| 5 % | 200 | 0.01 → 0.00 | 120 → 111 | 0.00 → 0.03 | 128 → 125 | 116 → 106 | 1.69 → 1.72 |
| 10 % | 20 | 0.00 → 0.00 | 55 → 55 | 0.00 → 0.00 | 44 → 43 | 33 → 11 | 1.24 → 1.23 |
| 10 % | 80 | 0.06 → 0.01 | 65 → 77 | 0.00 → 0.00 | 74 → 74 | 67 → 45 | 1.80 → 1.75 |
| 10 % | 200 | 0.06 → 0.01 | 120 → 116 | 0.01 → 0.01 | 133 → 129 | 117 → 106 | 1.90 → 1.95 |
| 20 % | 20 | 0.01 → 0.01 | 70 → 59 | 0.00 → 0.00 | 59 → 59 | 40 → 19 | 1.79 → 1.81 |
| 20 % | 80 | 0.06 → 0.01 | 80 → 77 | 0.01 → 0.00 | 90 → 86 | 76 → 62 | 2.25 → 2.19 |
| 20 % | 200 | 0.42 → 0.05 | 140 → 120 | 0.02 → 0.05 | 148 → 133 | 136 → 116 | 2.23 → 2.30 |
| 30 % | 20 | 0.07 → 0.00 | 82 → 57 | 0.00 → 0.00 | 75 → 57 | 52 → 32 | 2.20 → 2.28 |
| 30 % | 80 | 0.32 → 0.02 | 100 → 80 | 0.60 → 0.55 | 105 → 85 | 96 → 75 | 2.31 → 2.35 |
| 30 % | 200 | 1.66 → 0.39 | 140 → 140 | 1.32 → 1.30 | 164 → 146 | 170 → 136 | 2.29 → 2.36 |
| 5 % bursts of 3 | 20 | 0.00 → 0.00 | 48 → 45 | 0.01 → 0.00 | 47 → 46 | 40 → 32 | 1.41 → 1.40 |
| 5 % bursts of 3 | 80 | 0.16 → 0.01 | 80 → 70 | 0.01 → 0.01 | 76 → 74 | 70 → 58 | 2.14 → 2.20 |
| 5 % bursts of 3 | 200 | 0.16 → 0.16 | 120 → 124 | 0.29 → 0.27 | 139 → 138 | 130 → 123 | 2.21 → 2.31 |
| 10 % bursts of 8 | 20 | 0.48 → 0.42 | 84 → 83 | 1.08 → 0.99 | 104 → 97 | 96 → 94 | 2.16 → 2.30 |
| 10 % bursts of 8 | 80 | 0.49 → 0.43 | 119 → 110 | 1.04 → 1.16 | 128 → 122 | 126 → 119 | 2.25 → 2.37 |
| 10 % bursts of 8 | 200 | 1.81 → 2.89 | 140 → 147 | 6.04 → 5.97 | 185 → 192 | 281 → 201 | 2.34 → 2.38 |
| 30 ms jitter, 1 % | 20 | 0.00 → 0.00 | 40 → 40 | 0.00 → 0.00 | 54 → 54 | 39 → 38 | 1.31 → 1.35 |
| 30 ms jitter, 1 % | 80 | 0.01 → 0.00 | 70 → 69 | 0.04 → 0.04 | 84 → 84 | 69 → 68 | 1.49 → 1.50 |
| 30 ms jitter, 1 % | 200 | 0.01 → 0.01 | 129 → 128 | 0.03 → 0.02 | 144 → 142 | 129 → 128 | 1.55 → 1.65 |
| 8 Mbit/s, 100 ms queue, 5 % | 20 | 0.00 → 0.00 | 52 → 52 | 0.04 → 0.00 | 41 → 42 | 30 → 24 | 1.14 → 1.13 |
| 8 Mbit/s, 100 ms queue, 5 % | 80 | 0.08 → 0.03 | 70 → 75 | 0.03 → 0.04 | 72 → 72 | 70 → 66 | 1.57 → 1.52 |
| 8 Mbit/s, 100 ms queue, 5 % | 200 | 0.04 → 0.01 | 132 → 128 | 0.01 → 0.00 | 129 → 126 | 132 → 127 | 1.70 → 1.74 |
| 2 Mbit/s, 200 ms queue | 20 | 0.00 → 0.00 | 47 → 47 | 46.55 → 44.67 | 27 → 27 | 48 → 48 | 1.21 → 1.16 |
| 2 Mbit/s, 200 ms queue | 80 | 0.00 → 0.00 | 78 → 79 | 42.37 → 41.63 | 57 → 57 | 77 → 79 | 1.13 → 1.11 |
| 2 Mbit/s, 200 ms queue | 200 | 0.28 → 0.14 | 138 → 138 | 61.00 → 61.24 | 139 → 144 | 137 → 138 | 1.52 → 1.58 |
| 2 Mbit/s, 10 ms queue | 20 | 0.00 → 0.00 | 25 → 24 | 56.30 → 54.69 | 27 → 27 | 24 → 24 | 1.41 → 1.36 |
| 2 Mbit/s, 10 ms queue | 80 | 0.03 → 0.01 | 60 → 62 | 54.83 → 54.63 | 57 → 57 | 61 → 61 | 1.30 → 1.28 |
| 2 Mbit/s, 10 ms queue | 200 | 0.19 → 0.19 | 118 → 120 | 74.04 → 71.87 | 117 → 117 | 120 → 120 | 1.89 → 1.79 |

* Reliable events gain most. In 25 of the 36 rows their 99th percentile fell by at least
  1 ms, at 5 to 30 % random loss by 10 to 34 ms. It rose by 1 or 2 ms in four rows.
* **Worse: voice at 80 ms RTT and 5 to 10 % loss.** Its 99th percentile rose from 60 to 83
  and from 65 to 77 ms, because a retransmission still meets the deadline there and
  the sender relies on it. Less voice was missed, though.
* **Worse: long bursts at 200 ms RTT.** 2.9 instead of 1.8 % of voice was missed. A sum
  covers 16 packets, and next to video a burst of 8 leaves too few of them.
* Traffic changed by −5 to +6 %.
* No session died, and no event was lost.
* The 2 Mbit/s link cannot carry 3 Mbit/s of video, so frames must be dropped there.
  The goal is that everything else stays prompt and the frames that are sent arrive.
* Voice is scored over 36000 messages per row and video over 10800 frames. A zero
  therefore means less than about 0.01 % and 0.03 %.

### Small messages alone

Here nothing else is sent, so few later packets reveal a loss or carry a repair. Events
are 40 bytes every 50 ms, reliable and ordered. Voice is 120 bytes every 20 ms, useless
after 150 ms. Both flow in one direction. Five seeds of 120 simulated seconds per row,
medians of the seeds for percentiles. "Packets" are those per second in both directions, data plus
acknowledgements. Half of the round-trip time is the least possible delay.

| Traffic | RTT ms | Packet loss | Voice missed % | Voice p99 ms | Event p99 ms | Packets | Wire |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| events | 10 | 0 % | – | – | 5.0 → 5.0 | 20+20 → 20+20 | 4.82 → 4.67 |
| events | 10 | 1 % | – | – | 21.0 → 6.0 | 21+20 → 41+20 | 4.96 → 7.40 |
| events | 10 | 5 % | – | – | 21.0 → 6.0 | 25+22 → 44+21 | 5.54 → 7.88 |
| events | 10 | 20 % | – | – | 37.0 → 8.0 | 43+30 → 100+31 | 8.18 → 15.93 |
| events | 20 | 0 % | – | – | 10.0 → 10.0 | 20+20 → 20+20 | 4.82 → 4.67 |
| events | 20 | 1 % | – | – | 36.0 → 11.3 | 21+20 → 41+20 | 4.95 → 7.39 |
| events | 20 | 5 % | – | – | 36.0 → 11.3 | 25+22 → 44+21 | 5.54 → 7.88 |
| events | 20 | 20 % | – | – | 60.0 → 13.8 | 41+28 → 98+30 | 7.94 → 15.71 |
| events | 40 | 0 % | – | – | 20.0 → 20.0 | 20+20 → 20+20 | 4.82 → 4.67 |
| events | 40 | 1 % | – | – | 66.0 → 22.5 | 21+20 → 41+20 | 4.90 → 7.36 |
| events | 40 | 5 % | – | – | 66.0 → 22.5 | 24+20 → 44+20 | 5.28 → 7.81 |
| events | 40 | 20 % | – | – | 112.0 → 27.5 | 37+24 → 95+31 | 7.12 → 15.35 |
| events | 100 | 0 % | – | – | 50.0 → 50.0 | 20+20 → 20+20 | 4.82 → 4.67 |
| events | 100 | 1 % | – | – | 100.0 → 56.0 | 21+20 → 40+20 | 6.44 → 7.29 |
| events | 100 | 5 % | – | – | 100.0 → 56.0 | 24+21 → 43+21 | 7.67 → 7.80 |
| events | 100 | 20 % | – | – | 150.0 → 106.0 | 32+23 → 78+29 | 8.83 → 13.32 |
| events | 10 | 10 % in bursts of 6 | – | – | 277.0 → 265.0 | 25+21 → 85+21 | 5.73 → 13.38 |
| events | 100 | 10 % in bursts of 6 | – | – | 568.0 → 272.0 | 23+19 → 81+21 | 7.96 → 13.04 |
| voice and events | 10 | 0 % | 0.000 → 0.000 | 5.0 → 5.0 | 5.0 → 5.0 | 70+60 → 71+20 | 2.44 → 1.86 |
| voice and events | 10 | 1 % | 0.000 → 0.000 | 16.2 → 16.2 | 21.0 → 6.0 | 73+60 → 92+33 | 2.49 → 2.36 |
| voice and events | 10 | 5 % | 0.000 → 0.000 | 21.0 → 21.0 | 21.0 → 6.0 | 82+62 → 102+61 | 2.68 → 2.92 |
| voice and events | 10 | 20 % | 0.000 → 0.000 | 43.0 → 37.0 | 35.0 → 12.0 | 120+71 → 177+74 | 3.47 → 4.50 |
| voice and events | 20 | 0 % | 0.000 → 0.000 | 10.0 → 10.0 | 10.0 → 10.0 | 70+60 → 71+20 | 2.44 → 1.86 |
| voice and events | 20 | 1 % | 0.000 → 0.000 | 32.5 → 10.0 | 16.0 → 11.3 | 73+60 → 91+33 | 2.52 → 2.35 |
| voice and events | 20 | 5 % | 0.000 → 0.000 | 36.0 → 36.0 | 36.0 → 11.3 | 82+62 → 101+63 | 2.78 → 2.93 |
| voice and events | 20 | 20 % | 0.017 → 0.000 | 72.0 → 62.0 | 40.0 → 18.8 | 114+70 → 168+74 | 3.50 → 4.89 |
| voice and events | 40 | 0 % | 0.000 → 0.000 | 20.0 → 20.0 | 20.0 → 20.0 | 70+60 → 71+20 | 2.44 → 1.86 |
| voice and events | 40 | 1 % | 0.000 → 0.000 | 64.0 → 20.0 | 30.0 → 22.5 | 72+60 → 92+32 | 2.52 → 2.35 |
| voice and events | 40 | 5 % | 0.017 → 0.020 | 66.0 → 66.0 | 50.0 → 22.5 | 81+62 → 101+63 | 3.00 → 3.09 |
| voice and events | 40 | 20 % | 0.090 → 0.003 | 100.0 → 66.0 | 60.0 → 50.0 | 98+63 → 150+71 | 4.67 → 5.31 |
| voice and events | 100 | 0 % | 0.000 → 0.000 | 50.0 → 50.0 | 50.0 → 50.0 | 70+60 → 71+20 | 2.44 → 1.90 |
| voice and events | 100 | 1 % | 0.003 → 0.000 | 60.0 → 50.0 | 60.0 → 56.0 | 72+60 → 92+21 | 3.86 → 2.79 |
| voice and events | 100 | 5 % | 0.007 → 0.000 | 80.0 → 70.0 | 80.0 → 56.0 | 78+61 → 92+24 | 4.91 → 3.38 |
| voice and events | 100 | 20 % | 0.070 → 0.003 | 90.0 → 90.0 | 120.0 → 70.0 | 86+58 → 117+35 | 6.52 → 5.78 |
| voice and events | 10 | 10 % in bursts of 6 | 0.567 → 0.567 | 115.0 → 115.0 | 115.0 → 115.0 | 83+59 → 141+60 | 2.83 → 4.81 |
| voice and events | 100 | 10 % in bursts of 6 | 4.343 → 3.917 | lost → lost | 412.0 → 250.0 | 73+53 → 111+22 | 5.84 → 4.82 |

* **Why a lone event used to be slow.** Nothing followed it that could reveal the loss, so
  the sender waited for its probe timeout: the round trip plus 11 ms, and then half a round
  trip for the retransmission. Now one to three sums follow a sixteenth of a round trip
  later, and it waits only if those are lost as well.
* At exactly 1 % loss the 99th percentile sits on the edge between messages that were lost and
  those that were not, so it varies with the seed.
* Without loss the traffic with voice fell by 24 %, since the receiver sends a third as many
  acknowledgements and headers are shorter.
* **The price is bandwidth under loss.** Lone events take up to 2.2 times as many bytes as
  before at random loss and 2.3 times in bursts, since each needs a second packet. With voice
  it is up to 40 % more at 5 and 20 % loss and round trips up to 40 ms, and less than before
  at 1 % loss or 100 ms.
* **Bursts stay hard.** Sums sent within a burst are lost with it. At 10 ms RTT they
  brought nothing for voice, and cost 70 % more traffic.

### Does it still back off?

Bulk transfer over a bottleneck of about 20 Mbit/s, alone or against simulated Reno
flows, in Mbit/s. Each row averages nine links of 18.4 to 21.6 Mbit/s and gives the range,
because flows without any randomness can lock into a pattern that favors one of them.
"Before" and "after" are the same versions as above. Overflow is the share of this sender's
packets dropped by the full queue.

| RTT ms | Queue ms | Random loss | Reno flows | Ours before | Ours after | Each rival before | Each rival after | Overflow |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 20 | 5 | 0 % | 0 | 18.02 (16.5–19.8) | 18.05 (16.7–19.8) | – | – | 0.41 → 0.38 % |
| 20 | 5 | 5 % | 0 | 13.97 (12.9–15.3) | 14.03 (12.9–15.4) | – | – | 0.81 → 0.81 % |
| 20 | 5 | 0 % | 1 | 9.88 (7.8–12.3) | 9.99 (8.7–11.0) | 8.67 (7.7–10.3) | 8.58 (6.4–10.2) | 1.60 → 1.57 % |
| 20 | 5 | 0 % | 3 | 3.80 (2.1–5.1) | 4.43 (2.1–6.6) | 5.14 (4.5–5.9) | 4.95 (4.3–6.0) | 5.16 → 5.41 % |
| 80 | 5 | 0 % | 0 | 17.16 (15.2–18.8) | 16.26 (14.4–18.1) | – | – | 0.69 → 0.65 % |
| 80 | 5 | 5 % | 0 | 9.64 (5.9–11.3) | 10.29 (8.7–11.1) | – | – | 1.33 → 1.20 % |
| 80 | 5 | 0 % | 1 | 12.30 (9.9–14.4) | 12.93 (11.4–14.7) | 5.25 (3.8–6.3) | 5.01 (3.9–6.4) | 1.16 → 0.94 % |
| 80 | 5 | 0 % | 3 | 7.06 (4.6–9.4) | 6.20 (3.6–9.9) | 3.56 (2.5–4.3) | 3.82 (2.8–4.7) | 1.55 → 1.53 % |
| 20 | 30 | 0 % | 0 | 19.38 (17.8–20.9) | 19.45 (17.9–21.0) | – | – | 0.09 → 0.09 % |
| 20 | 30 | 5 % | 0 | 16.87 (15.5–18.1) | 16.93 (15.5–18.4) | – | – | 0.12 → 0.12 % |
| 20 | 30 | 0 % | 1 | 8.50 (6.7–10.6) | 9.06 (6.6–10.9) | 11.24 (8.4–13.0) | 10.70 (8.1–12.2) | 0.25 → 0.24 % |
| 20 | 30 | 0 % | 3 | 4.17 (2.3–6.4) | 4.02 (2.9–6.2) | 5.23 (4.3–6.1) | 5.29 (4.0–6.2) | 0.78 → 0.77 % |
| 80 | 30 | 0 % | 0 | 19.33 (17.9–20.9) | 19.42 (17.9–21.0) | – | – | 0.17 → 0.15 % |
| 80 | 30 | 5 % | 0 | 14.84 (13.2–15.9) | 14.52 (13.4–16.5) | – | – | 0.18 → 0.18 % |
| 80 | 30 | 0 % | 1 | 9.37 (7.4–11.0) | 9.20 (7.6–10.7) | 9.85 (7.4–12.0) | 10.00 (7.4–13.0) | 0.18 → 0.19 % |
| 80 | 30 | 0 % | 3 | 3.73 (2.4–4.8) | 4.13 (3.1–5.8) | 5.17 (4.4–5.8) | 5.04 (4.3–5.8) | 0.43 → 0.41 % |
| 20 | 200 | 0 % | 0 | 19.38 (17.8–20.9) | 19.45 (17.9–21.0) | – | – | 0.00 → 0.00 % |
| 20 | 200 | 5 % | 0 | 16.83 (15.3–18.6) | 16.95 (15.5–18.5) | – | – | 0.00 → 0.00 % |
| 20 | 200 | 0 % | 1 | 3.88 (3.0–4.5) | 3.87 (2.8–4.8) | 15.99 (14.1–18.1) | 16.02 (14.5–17.4) | 0.12 → 0.12 % |
| 20 | 200 | 0 % | 3 | 2.78 (2.0–3.8) | 2.55 (1.4–3.3) | 5.71 (4.8–6.5) | 5.79 (5.2–6.4) | 0.26 → 0.32 % |
| 80 | 200 | 0 % | 0 | 19.35 (17.9–20.9) | 19.43 (17.9–21.0) | – | – | 0.00 → 0.00 % |
| 80 | 200 | 5 % | 0 | 15.20 (14.1–17.2) | 15.84 (14.2–16.9) | – | – | 0.00 → 0.00 % |
| 80 | 200 | 0 % | 1 | 3.22 (1.6–4.5) | 2.98 (1.8–4.3) | 16.68 (14.2–18.7) | 16.93 (14.4–18.8) | 0.19 → 0.20 % |
| 80 | 200 | 0 % | 3 | 2.75 (1.9–4.1) | 2.57 (1.4–3.7) | 5.72 (5.1–6.5) | 5.78 (5.1–6.6) | 0.42 → 0.49 % |

* **No clear change.** Sums only protect small messages, so bulk traffic behaves as before. All
  differences are far smaller than the ranges. The rivals got 5 % less in the worst row and
  7 % more in the best.
* **Real congestion.** With queues of 30 ms or more it takes no more than a Reno flow.
* **Tiny queues.** With 5 ms of queue it takes 0.9 to 1.6 times the share of a Reno flow in
  three of four cases.
* **Weakness: one rival, tiny queue, long path.** At 80 ms RTT it takes 2.6 times
  the share of a single Reno flow, before it was 2.3 times. The two keep that queue full all
  the time, so no loss stands out from the rest.
* **Weakness: large queues.** With 200 ms of queue Reno fills it, and this sender,
  which avoids delay, gets less than its share.
* **Unknown: links whose random losses come with delay**, such as Wi-Fi that repeats a
  packet several times before it gives up. Such losses can pass for a full queue and
  slow the sender down. The simulation has no such link.
* The rivals are a simple simulated Reno, not a real TCP stack. CUBIC and BBR were not
  simulated.

`cargo test` checks reduced versions of this: repair before the deadline, a rival that
keeps its share, a shrinking link and recovery after a blackout.

## Latency of one message

Client and server take turns with one echo. "One task" runs both on one thread and
isolates protocol and system calls. "Two threads" adds waking a thread, which dominates
on a busy phone. Round-trip microseconds: the median of 10 runs and their range. Each run
has 5,000 samples, on the two fast cores. Transports and builds took turns. "Before" sends
copies. The raw and Quinn rows are from the runs with the new build.

| 256 B, one task | p50 | p99 | p99.9 |
| --- | ---: | ---: | ---: |
| Raw UDP, blocking | 16.6 (16.2–16.9) | 25 (19–50) | 69 (55–122) |
| Native before, blocking | 33.0 (31.8–35.3) | 57 (45–70) | 100 (69–323) |
| **Native, blocking** | 34.5 (33.5–35.7) | 62 (50–68) | 155 (79–340) |
| Raw UDP, Tokio | 19.0 (18.5–19.1) | 36 (32–52) | 122 (72–272) |
| Native before, Tokio | 33.1 (31.4–35.1) | 65 (58–94) | 169 (95–201) |
| **Native, Tokio** | 34.0 (32.5–35.0) | 64 (61–70) | 154 (92–282) |
| Quinn, Tokio | 100.9 (92.4–112.6) | 201 (131–271) | 482 (158–1246) |

| 256 B, two threads | p50 | p99 | p99.9 |
| --- | ---: | ---: | ---: |
| Raw UDP, blocking | 44 (34–53) | 158 (102–346) | 742 (161–1714) |
| Native before, blocking | 55 (50–65) | 177 (127–307) | 1342 (212–3218) |
| **Native, blocking** | 58 (54–70) | 219 (172–463) | 876 (439–1628) |
| Raw UDP, Tokio | 85 (70–136) | 502 (385–696) | 1981 (1078–2719) |
| Native before, Tokio | 101 (82–169) | 712 (329–972) | 3160 (1581–3905) |
| **Native, Tokio** | 97 (83–171) | 685 (400–891) | 2532 (1363–3684) |
| Quinn, Tokio | 182 (135–301) | 1199 (735–1578) | 3403 (1949–3852) |

**This version is slower here**, by 1.5 µs over the blocking driver and 0.9 over Tokio. Without
sockets an echo takes the same 2.1 µs as before, within 0.03. Leaving out the new measurement of
the sending rhythm, or moving the new state behind pointers, made it slower still, by 1.5 and
0.7 µs. So it seems to depend on where the compiler places code, see below. No remedy was found.

### Where the time goes

Pinned to one fast core, ten runs of the version before, a 256-byte echo took 17.4 µs over raw
UDP. The same echo with nothing but AES-256-GCM added took 20.6 µs, which is a floor for any
protocol with this cipher on this phone. This crate took 30.5 µs. Of the 10 µs in between,
BAD
encryption. The rest appears only when system calls run in between. Counting instructions
one by one showed no hot spot, but a cost that follows the number of taken branches, at
about 13 ns each. That fits a branch predictor that is cold after each system call, but
hardware counters are blocked on this phone, so it is not confirmed.

## Time to the first answer

`load first`: dial through a relay with 25 ms of delay each way, send one message, wait for the
answer. Three runs of 11 dials, medians of each:

| | ms |
| --- | ---: |
| Native before | 156, 156, 163 |
| **Native** | 105, 105, 112 |
| **Native, early message** | 106, 106, 114 |
| **Native, early message and token** | 54, 54, 60 |
| Quinn | 121, 121, 151 |

A server that is not busy now answers an ordinary client without a cookie. When it asks for
one, the old numbers apply. An early message always needs a cookie or a token, so without a token
it no longer saves time over a plain connection. When a server asks for a cookie and what an
early message gives up is in [protocol.md](protocol.md).

## Throughput and scale

`--example load`, client and server on a thread each, on the two fast cores. CPU covers both
sides, user and kernel. Quinn uses its default transport settings. Builds took turns.

One reliable stream, 10 runs of 1 s:

| | MB/s, median (range) | CPU µs per MB |
| --- | ---: | ---: |
| Native before | 174 (127–190) | 7370 |
| **Native** | 178 (121–186) | 7580 |
| Quinn | 148 (113–168) | 10240 |

All use datagrams of up to 1452 bytes. The kernel is the limit: of 7.5 µs per datagram on the
sending thread it takes 4.1, encryption takes 1.0. Sending the same datagrams without
any protocol costs at least 2.8 to 3.0 µs each on this phone.

Where every link has jumbo frames, `max_datagram` can be raised. With 8952 bytes, three
runs gave 303 to 306 MB/s. Quinn varied widely with that setting, from 4 to 106 MB/s, while with
4000 bytes it was **faster**: 255 to 320 MB/s against 255 to 261.

Echoes of 100 bytes, 50 sessions in flight at a time, ten runs, four for Quinn and raw UDP with
1000 sessions:

| Sessions | | Echoes/s, median (range) | CPU µs per echo |
| ---: | --- | ---: | ---: |
| 100 | Native before | 38300 (19800–54400) | 32 |
| 100 | **Native** | 37900 (24400–44900) | 34 |
| 100 | Quinn | 18200 (13000–23100) | 79 |
| 100 | Raw UDP | 51500 (34100–70400) | 20 |
| 1000 | Native before | 42600 (39200–48000) | 35 |
| 1000 | **Native** | 43300 (34100–50900) | 32 |
| 1000 | Quinn | 12600 (12400–14100) | 119 |
| 1000 | Raw UDP | 62900 (51300–63700) | 20 |

**Many sessions are not faster than before.** Without sockets an echo takes 3 to 4.6 µs with
100 sessions and 5.1 with 1000, before 3 to 3.7 and 4.8. The rest is spent in system calls. In
the round of measurements before this one, one pair of threads on all cores reached 38800 to
52200 echoes per second, four independent pairs 48100 to 64800, since six of the eight cores
are slow ones.

The blocking driver does not use batched system calls or larger datagrams. Where the
system lacks them, the Tokio driver sends datagrams one by one. Only Linux on Android was
tested.

### Tried and dropped

* Sending fewer sums after a lone event when bursts of loss seem to last. With 10 % loss in bursts
  and 100 ms RTT it saved 40 % of the traffic, but the 99th percentile rose from 272 to 368 ms.
* Aiming to miss only 0.02 % of voice at any loss. At 20 % loss it took 11 to 20 % more traffic for
  hardly less missed voice. **It was faster, though:** the 99th percentile of voice was 41 instead
  of 62 ms at 20 ms RTT, and 82 instead of 90 at 100.
* Batches of 44 datagrams instead of 16: 161 against 164 MB/s.
* A thread of its own for sending: 87 to 155 MB/s against 123 to 189, for more CPU time.
* Profile-guided optimization: the instrumented build crashed on this phone.

## Conditions

* Eight-core ARM64 phone, Android, Linux 5.10, Termux, Rust 1.100.1, release profile
  without LTO, IPv4 loopback.
* **The phone was not idle.** The one-minute load average was 17 to 28 on eight cores
  throughout. Clock speed and temperature were not controlled. Runs were restricted to the
  two fast cores where a table does not say otherwise.
* Raw UDP has no security, reliability or congestion control, and its latency sockets are
  connected. The native server uses an unconnected socket, as a server must.
* In the latency test Quinn runs with Velark's endpoint settings and mutual TLS. It uses
  background tasks. The native drivers have none and require continuous polling.
* Every latency reply was compared with its request. Handshakes were excluded.

## Not measured

Real networks, a real path that carries less than 1452 bytes, power use, and Quinn under
the simulated loss above. A comparison under loss is in
[velark-compare](../../velark-compare/README.md).

## Reproduce

```sh
cargo test --release -p velark-native --lib report -- --ignored --nocapture
cargo build --release --locked -p velark-native --examples
target/release/examples/echo 1 50 256
target/release/examples/costs
target/release/examples/load bulk 1 12
target/release/examples/load echo 1000 30 3
target/release/examples/load echo 100 200 1 4
target/release/examples/load first 25 11
```
