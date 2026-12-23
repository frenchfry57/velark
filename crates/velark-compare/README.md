# velark-compare

Sends the same game traffic over several transports at once. Each has its own local
relay that delays packets and loses them, following the same random sequence.

```sh
cargo run --release -p velark-compare -- 40 5   # seconds per run, runs per path
```

## Results

5 runs of 30 s: median, and the worst run in brackets. Voice: 120 B every 20 ms, useless after
150 ms. Events: 40 B every 50 ms, reliable and ordered. Measured on an Android phone in Termux
with other apps running, but no compiler.

| Transport | Voice missed % | Voice p99 ms | Event p50 ms | Event p99 ms | Event p99.5 ms | Events lost | Wire / payload |
|---|--:|--:|--:|--:|--:|--:|--:|
| **no loss, 10 ms RTT** | | | | | | | |
| raw UDP | 0.00 (0.00) | 7.2 (8.0) | 5.5 (5.5) | 7.6 (7.9) | 8.9 (10.2) | 0 | 1.29 |
| raw UDP, last 3 in each packet | 0.00 (0.00) | 7.7 (8.4) | 5.5 (5.5) | 7.9 (8.5) | 9.6 (11.1) | 0 | 3.29 |
| velark-native | 0.00 (0.00) | 7.7 (8.1) | 5.5 (5.5) | 7.7 (8.7) | 8.5 (10.0) | 0 | 1.85 |
| Quinn, datagrams | 0.00 (0.00) | 8.0 (8.2) | 5.8 (5.8) | 8.0 (8.6) | 8.7 (10.5) | 0 | 1.86 |
| Quinn, stream per message | 0.00 (0.00) | 8.0 (8.6) | 5.7 (5.8) | 8.0 (9.2) | 9.1 (9.8) | 0 | 1.90 |
| ENet, unreliable | 0.00 (0.00) | 7.9 (8.1) | 5.6 (5.6) | 7.6 (8.3) | 8.9 (9.4) | 0 | 1.53 |
| ENet, reliable | 0.00 (0.00) | 7.9 (8.7) | 5.6 (5.7) | 7.7 (8.1) | 8.0 (9.0) | 0 | 1.79 |
| **no loss, 40 ms RTT** | | | | | | | |
| raw UDP | 0.00 (0.00) | 21.3 (21.7) | 20.3 (20.4) | 21.1 (21.7) | 21.4 (21.8) | 0 | 1.29 |
| raw UDP, last 3 in each packet | 0.00 (0.00) | 21.2 (21.4) | 20.4 (20.4) | 21.3 (21.5) | 21.6 (21.7) | 0 | 3.29 |
| velark-native | 0.00 (0.00) | 21.4 (21.6) | 20.4 (20.4) | 21.6 (22.2) | 21.9 (22.5) | 0 | 1.84 |
| Quinn, datagrams | 0.00 (0.00) | 21.7 (21.9) | 20.6 (20.6) | 21.8 (22.1) | 22.1 (22.9) | 0 | 1.85 |
| Quinn, stream per message | 0.00 (0.00) | 22.0 (22.2) | 20.6 (20.6) | 22.1 (22.4) | 22.3 (23.2) | 0 | 1.89 |
| ENet, unreliable | 0.00 (0.00) | 21.7 (21.8) | 20.5 (20.5) | 21.5 (21.8) | 21.9 (22.2) | 0 | 1.53 |
| ENet, reliable | 0.00 (0.00) | 21.7 (21.9) | 20.5 (20.5) | 21.5 (22.4) | 21.8 (22.7) | 0 | 1.79 |
| **1 % loss, 10 ms RTT** | | | | | | | |
| raw UDP | 1.20 (1.33) | lost (lost) | 5.3 (5.3) | 7.1 (7.8) | lost (lost) | 21 | 1.29 |
| raw UDP, last 3 in each packet | 0.00 (0.00) | 24.6 (25.5) | 5.3 (5.3) | 7.4 (12.4) | 55.0 (55.1) | 0 | 3.29 |
| velark-native | 0.00 (0.00) | 11.0 (19.0) | 5.4 (5.4) | 7.5 (7.6) | 7.6 (8.1) | 0 | 2.32 |
| Quinn, datagrams | 1.00 (1.40) | 14.4 (lost) | 5.6 (5.6) | 9.4 (35.6) | 28.3 (37.4) | 0 | 1.87 |
| Quinn, stream per message | 0.00 (0.00) | 26.6 (36.2) | 5.6 (5.6) | 9.8 (36.3) | 26.6 (36.8) | 0 | 1.93 |
| ENet, unreliable | 1.07 (1.33) | lost (lost) | 5.4 (5.5) | 7.8 (29.6) | 28.8 (30.7) | 0 | 1.53 |
| ENet, reliable | 0.00 (0.00) | 27.6 (28.8) | 5.5 (5.5) | 27.8 (28.7) | 29.0 (29.8) | 0 | 1.82 |
| **5 % loss, 10 ms RTT** | | | | | | | |
| raw UDP | 5.20 (5.60) | lost (lost) | 5.4 (5.4) | lost (lost) | lost (lost) | 130 | 1.29 |
| raw UDP, last 3 in each packet | 0.00 (0.07) | 25.9 (26.0) | 5.4 (5.4) | 56.0 (56.1) | 56.2 (56.4) | 0 | 3.29 |
| velark-native | 0.00 (0.00) | 26.8 (27.5) | 5.4 (5.4) | 9.7 (10.4) | 12.0 (12.8) | 0 | 2.92 |
| Quinn, datagrams | 4.73 (5.47) | lost (lost) | 5.6 (5.6) | 37.2 (46.2) | 55.9 (56.9) | 0 | 1.89 |
| Quinn, stream per message | 0.00 (0.00) | 37.9 (38.3) | 5.6 (5.6) | 37.4 (41.1) | 56.3 (66.1) | 0 | 2.03 |
| ENet, unreliable | 4.93 (5.67) | lost (lost) | 5.5 (5.5) | 41.9 (756.1) | 76.0 (905.3) | 0 | 1.56 |
| ENet, reliable | 0.13 (4.53) | 56.8 (1204.7) | 5.5 (5.5) | 37.7 (754.9) | 38.1 (905.1) | 0 | 1.96 |
| **5 % loss, 40 ms RTT** | | | | | | | |
| raw UDP | 5.20 (5.60) | lost (lost) | 20.3 (20.4) | lost (lost) | lost (lost) | 130 | 1.29 |
| raw UDP, last 3 in each packet | 0.00 (0.07) | 40.9 (41.2) | 20.4 (20.4) | 70.7 (71.0) | 71.1 (72.2) | 0 | 3.29 |
| velark-native | 0.00 (0.00) | 71.3 (73.7) | 20.4 (20.4) | 24.9 (28.3) | 25.8 (66.8) | 0 | 3.05 |
| Quinn, datagrams | 5.20 (5.67) | lost (lost) | 20.6 (20.6) | 82.7 (85.1) | 91.4 (111.9) | 0 | 1.87 |
| Quinn, stream per message | 0.00 (0.07) | 84.0 (84.5) | 20.6 (20.7) | 83.3 (111.0) | 92.5 (129.9) | 0 | 2.01 |
| ENet, unreliable | 4.87 (5.40) | lost (lost) | 20.5 (20.5) | 165.3 (221.5) | 266.0 (370.2) | 0 | 1.56 |
| ENet, reliable | 1.20 (4.87) | 160.2 (1220.6) | 20.5 (20.5) | 166.6 (321.0) | 216.0 (394.5) | 0 | 1.96 |
| **5 % loss, 100 ms RTT** | | | | | | | |
| raw UDP | 5.20 (5.60) | lost (lost) | 50.3 (50.4) | lost (lost) | lost (lost) | 130 | 1.29 |
| raw UDP, last 3 in each packet | 0.00 (0.07) | 70.9 (71.0) | 50.3 (50.4) | 101.0 (101.1) | 101.1 (101.3) | 0 | 3.29 |
| velark-native | 0.07 (0.07) | 70.8 (71.0) | 50.4 (50.4) | 58.2 (59.6) | 59.6 (91.8) | 0 | 3.37 |
| Quinn, datagrams | 5.27 (5.40) | lost (lost) | 50.6 (50.6) | 171.9 (182.6) | 173.7 (232.2) | 0 | 1.87 |
| Quinn, stream per message | 5.07 (5.40) | 172.7 (173.5) | 50.6 (50.7) | 172.9 (201.5) | 201.0 (242.7) | 0 | 2.00 |
| ENet, unreliable | 4.47 (5.40) | lost (lost) | 50.5 (50.5) | 250.4 (702.4) | 397.5 (852.9) | 0 | 1.56 |
| ENet, reliable | 10.80 (12.27) | 450.7 (1249.7) | 50.5 (50.5) | 259.5 (700.2) | 401.8 (849.7) | 0 | 1.95 |
| **20 % loss, 100 ms RTT** | | | | | | | |
| raw UDP | 21.00 (21.80) | lost (lost) | 50.4 (50.4) | lost (lost) | lost (lost) | 547 | 1.29 |
| raw UDP, last 3 in each packet | 0.93 (1.47) | 91.5 (lost) | 50.4 (50.4) | 151.9 (lost) | lost (lost) | 23 | 3.29 |
| velark-native | 0.20 (0.40) | 87.9 (90.6) | 50.4 (50.5) | 77.0 (96.1) | 95.8 (107.0) | 0 | 6.20 |
| Quinn, datagrams | 19.73 (20.47) | lost (lost) | 71.7 (78.3) | 417.4 (614.5) | 471.9 (673.0) | 0 | 1.95 |
| Quinn, stream per message | 20.13 (21.20) | 412.0 (434.6) | 91.2 (103.0) | 535.6 (541.4) | 591.7 (631.8) | 0 | 2.24 |
| ENet, unreliable | 20.33 (21.20) | lost (lost) | 281.3 (547.7) | 6875.3 (lost) | 7025.3 (lost) | 44 | 1.64 |
| ENet, reliable | 82.33 (95.40) | lost (lost) | 608.7 (1938.7) | lost (lost) | lost (lost) | 107 | 2.42 |
| **10 % loss in outages of 80 ms, 100 ms RTT** | | | | | | | |
| raw UDP | 8.40 (12.00) | lost (lost) | 50.5 (50.6) | lost (lost) | lost (lost) | 285 | 1.29 |
| raw UDP, last 3 in each packet | 4.93 (7.73) | lost (lost) | 50.5 (50.6) | lost (lost) | lost (lost) | 81 | 3.29 |
| velark-native | 5.60 (8.53) | lost (lost) | 50.6 (50.6) | 291.1 (381.3) | 342.1 (443.9) | 0 | 4.45 |
| Quinn, datagrams | 9.07 (13.73) | lost (lost) | 50.9 (51.0) | 501.8 (1218.8) | 550.6 (1368.2) | 0 | 1.82 |
| Quinn, stream per message | 9.73 (12.20) | 527.7 (624.9) | 50.9 (51.0) | 602.7 (691.1) | 666.5 (841.4) | 0 | 1.96 |
| ENet, unreliable | 8.60 (12.07) | lost (lost) | 50.8 (50.9) | 702.7 (6876.5) | 800.7 (7026.5) | 0 | 1.59 |
| ENet, reliable | 23.13 (31.87) | 1524.5 (6937.3) | 50.8 (51.0) | 1484.5 (6577.8) | 1633.8 (6728.1) | 0 | 2.13 |

"Lost" as a percentile means that more messages than that never arrived. Wire bytes
count both directions and include 28 bytes of IP and UDP headers per packet.

## What this shows

* **Reliable events arrive sooner than with Quinn or ENet on every path with loss.** Their 99th
  percentile was 7.5 to 9.7 ms at 10 ms RTT, where Quinn's better mode took 9.4 to 37.2. At 40
  and 100 ms RTT it was 3 to 5 times shorter than Quinn's at random loss and 1.7 times in outages.
  The path alone takes half the RTT, so none of this leaves room for much larger factors.
* **At 1 % loss that percentile is a matter of luck** for every protocol that waits for a
  retransmission, since one message in a hundred is lost. The 99.5th shows it better: 7.6 ms
  against 27 to 28 for Quinn.
* **velark-native delivers voice in time where Quinn and ENet do not**, once a repair
  has to fit into a long round trip. At 20 % loss it missed 0.2 %, Quinn 20 %.
* **It pays with bandwidth once packets get lost**: 1.2 to 1.6 times as much as Quinn at 1 and 5 %
  loss and round trips up to 40 ms, 1.7 to 3.2 times at 100 ms. Without loss it uses
  up to 3 % less than Quinn. ENet, which does not encrypt, uses less than both.
* **Repeating the two messages before in every packet** loses hardly any voice up to 5 % loss
  either, and at 40 ms RTT it is faster: 41 against 71 ms. It needs more traffic at 10 and
  40 ms and half as much at 20 % loss, where it misses 0.9 %. Its events come later or not at
  all, and it has neither encryption nor congestion control.
* **Nobody rides out an outage of 80 ms well** with a deadline of 150 ms and 100 ms of
  round trip. velark-native missed 5.6 % of the voice there. The version before, which sent copies
  instead of sums, missed 3.8 % with 18 % more traffic. The ranges of the runs overlap.
* **Without loss all of them are equal** within the noise of this machine, apart from
  their overhead.

## How fair is it?

* Every transport runs in the modes that suit this traffic. ENet's packet throttle and
  its early disconnect are turned off. By default it dropped 4 % of the voice even
  without loss, because delays vary on a busy machine, and gave up at 20 % loss.
* ENet doubles its timeout with every loss of a message, and its reliable channels wait
  for the missing one. Three losses in a row stall such a channel for about two seconds.
  A busy machine inflates its timeout further.
* ENet is `rusty_enet`, a translation of the C library, not the C library itself.
  Neither it nor raw UDP encrypts anything.
* Quinn runs with its default settings. Tuning its acknowledgements or congestion
  control could improve it.
* Losses begin after the connection is up, so setup is not compared.
  velark-native measures the loss of a path before it repairs ahead of time, so the first
  losses of a session take longer to repair.
* This is one light workload on one machine with simulated loss. There is no bottleneck,
  no competing traffic and no real network in it. RakNet, Steam's sockets and commercial
  remote desktop protocols are missing.
