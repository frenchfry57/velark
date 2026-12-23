# Forward error correction for fragmented media

Neither delivery mode retransmits, so one lost fragment discards a whole frame from [media chunks](wire.md#optional-media-payload). The optional `fec` payload format adds XOR parity so a receiver can rebuild missing fragments without a round trip. It sits inside the application payload and changes nothing in the v1 datagram or media formats.

## Using it

Dedicate one unordered channel to this format. Media chunks and FEC packets are not interchangeable, and nothing in the payload is negotiated for you.

`fec::encode(frame, timestamp, data, payload_limit, groups)` yields the payloads of one frame. Pass `session::payload_limit` for the connection. Hand each payload to `Sender::send` or `queue::Pending` in `Mode::Unordered`, in the order yielded and with one priority and deadline for the whole frame. `Latest` mode would let fragments replace each other. On the other side, call `Packet::parse` and then `Reassembler::push`, and run `expire` during silence.

## Groups and what they recover

A frame is cut into `k` data fragments. With `G` parity groups, data fragment `i` belongs to group `i mod G`, and each group gets one parity fragment, the XOR of its members.

- Each group rebuilds **at most one** lost fragment. Two data losses in one group, or one data loss plus that group's parity, lose the frame.
- `G` is not the number of losses a frame survives. Two losses can be fatal at any `G < k` if both land in the same group.
- Parity is sent after the data, starting with group `k mod G`, so the whole frame cycles through the groups. Any run of up to `G` consecutive losses within one frame is recovered. A run of `G + 1` within one frame is not.
- A run that crosses into the next frame is two shorter runs, one per frame. Losses of other traffic interleaved on the connection shorten the run seen by this frame.

`G` is capped at `k`. A one-fragment frame therefore sends a single copy as its parity.

## Overhead

Each parity fragment is as long as the longest fragment in its group. A frame with full fragments costs about `G / k` extra bytes and exactly `G` extra datagrams. Small frames are expensive: any frame that fits one fragment costs 100% more with any `G`. Every packet, data included, also carries a 20-byte FEC header, 8 bytes more than a media chunk header.

Parity adds traffic. Under congestion it can raise the loss it is meant to repair, and it counts against pacing, queue and inbound rate budgets.

## Byte layout

All integers are unsigned and big endian.

| Offset | Size | Field | Rule |
| --- | --- | --- | --- |
| 0 | 1 | Format version | 1 |
| 1 | 1 | Kind | 0 data, 1 parity |
| 2 | 2 | Group count `G` | 1 through `k` |
| 4 | 4 | Frame number | Wraps |
| 8 | 4 | Capture timestamp | Same meaning as in a media chunk |
| 12 | 4 | Frame length `L` | 1 through 256 × `S` |
| 16 | 2 | Fragment size `S` | 1 through 1080 |
| 18 | 2 | Index | Data: below `k`. Parity: group number below `G` |
| 20 | n | Fragment bytes | Exactly `n` bytes, see below |

`k` is not sent. It is `ceil(L / S)` and must be at most 256. Data fragment `i` holds the frame bytes starting at `i × S`, so `n = min(S, L - i × S)`: every fragment has `S` bytes except possibly the last. The parity fragment of group `j` has the length of data fragment `j`, the first and longest member of the group. Shorter members are padded with zeros for the XOR only. A rebuilt fragment is cut to the length derived from `L`, `S` and its index, so no length is ever recovered from XORed bytes.

A receiver rejects any packet that breaks a rule above, including one byte too few or too many. All packets of a frame must carry the same `G`, timestamp, `L` and `S`.

For example, the three bytes `11 22 44` as frame 16909060 at timestamp 90, with `S = 2` and `G = 1`, produce:

```text
01 00 0001 01020304 0000005a 00000003 0002 0000  11 22
01 00 0001 01020304 0000005a 00000003 0002 0001  44
01 01 0001 01020304 0000005a 00000003 0002 0000  55 22
```

The largest frame is 256 × 1080 = 276480 bytes, slightly less than the 278528 of plain media chunks.

## Receiver behaviour

`fec::Reassembler` mirrors `media::Reassembler`:

- One incomplete frame per instance. A valid packet of a newer frame number abandons it, so a frame still waiting for its parity when the next frame arrives is lost. Frame numbers wrap under the half-range rule of `LatestSequence`.
- The first accepted packet of a frame fixes its metadata and its deadline. Later packets that disagree are ignored, and a repeated index keeps the first bytes received.
- Packets may arrive in any order. The sample is returned once, by the packet that completes or makes it possible to rebuild the last missing data. Nothing is returned at or after the deadline.
- `with_budget` reserves `ReassemblyBudget::cost(k)` per incomplete frame. This covers data, parity, both slot tables and the contiguous output, and the budget can be shared with media reassemblers. Fragment bytes are allocated only as they arrive. The limits in [wire.md](wire.md#shared-media-memory-limits) on what a budget covers apply here too.

## Integrity

XOR parity detects nothing. A wrong fragment produces a wrong frame, and a rebuilt fragment is only as good as its inputs. Integrity comes from QUIC packet authentication, which protects bytes in transit from third parties. It says nothing about whether the peer itself sent consistent parity. Treat samples as hostile codec input.

## Simulated loss

`cargo test --locked --test fec loss_simulation -- --nocapture` sends 2000 frames of 12000 bytes, 12 data fragments each, through a seeded loss model, with plain media chunks as the baseline. Loss applies per datagram with the same model parameters in every column. "Independent" drops each datagram with the stated probability. "Bursty" is a two-state model with 3% long-run loss and a mean run of three datagrams. Cells are complete frames out of 2000.

| Loss model | No parity | G = 1 | G = 2 | G = 4 |
| --- | --- | --- | --- | --- |
| Independent 1% | 1760 | 1979 | 1994 | 1997 |
| Independent 3% | 1385 | 1886 | 1937 | 1968 |
| Independent 5% | 1074 | 1725 | 1828 | 1908 |
| Bursty 3% | 1724 | 1800 | 1863 | 1937 |
| Datagrams sent | 24000 | 26000 | 28000 | 32000 |
| Velark bytes sent | 24432000 | 26836000 (+9.8%) | 29048000 (+18.9%) | 33472000 (+37.0%) |

Bytes include the six-byte Velark header and exclude QUIC, UDP and IP. The loss realised in these runs was within 0.4 percentage points of the nominal rate. A single group helps far less against bursts than against independent loss.

This is an application model. It excludes congestion, the extra loss that parity traffic itself can cause, delay, reordering, deadlines and interleaved traffic. It does not predict behaviour on a real network. Measure loss on the target path before choosing `G`.
