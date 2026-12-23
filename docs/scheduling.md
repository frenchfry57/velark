# Sharing the link between priority classes

`Policy::Priority` is strict by default. A steady supply of interactive packets keeps audio, video and background work waiting until it expires. Weighted shares are an opt-in replacement.

```rust
use velark::queue::{Queue, Shares};

let mut queue = Queue::new(64, 64 * 1024);
// Interactive, audio, video, background.
let shares = Shares::new([4, 2, 3, 1]).expect("weights are nonzero");
queue.set_shares(Some(shares));
```

`take`, `select`, `wake_after` and `Sender::flush` then use the shares whenever they are given `Policy::Priority`, and so does `pop`. No call site changes. `Policy::Deadline` ignores the shares and records nothing against them. A queue without shares behaves as before, and `set_shares(None)` returns to strict order.

## What a class gets

Shares are counted in bytes, including the six-byte Velark header, which is what the Pacer charges. Weights are relative. While every class has work, `[4, 2, 3, 1]` gives them 40, 20, 30 and 10 percent. A class with nothing queued is skipped and the others split its share in proportion to their weights. It collects no credit while idle. Within a class the earliest deadline goes first, and equal deadlines go in queue order.

The scheduler is start-time fair queuing over the four classes. Each class keeps a tag that advances by `bytes / weight` when it sends. The lowest tag goes next, ties going to the higher priority, and a class returning from idle is moved up to the current position. Arithmetic is exact for every weight from 1 to 65535. Zero is rejected.

Let `W` be the bytes a class sends during an interval, `w` its weight and `L` the largest packet it has sent, header included and at most 1106. For two classes `i` and `j` that both have work queued for the whole interval:

```text
| W_i / w_i  -  W_j / w_j |  <=  L_i / w_i + L_j / w_j
```

When `i` is interactive, add `B / w_i`, where `B` is the burst described below. The bound does not grow with the length of the interval, so long-run shares converge to the weights.

Large weight ratios are honoured literally. At 65535 to 1, the small class still sends, but only once for roughly every 65535 packets of equal size from the other.

## Latency of input

Weights alone can make a cursor update wait behind media when interactive traffic has just used its turn. `Shares::interactive_burst` lets the interactive class run up to `B` bytes ahead of its share while still going first. The default is 1106, one full frame. Zero removes the precedence. A larger burst admits longer interactive bursts and loosens the bound above by the same amount.

While the interactive class is no more than `B` bytes ahead of its share, its head goes on the very next call. In the worst case, after it has used all of its lead, the head of the interactive class waits for at most this many bytes from the other classes:

```text
sum over each other class j of ( ceil(w_j * L_I / w_I) + L_j )
```

`L_I` is the largest interactive packet sent. With weights `[4, 2, 3, 1]` and full frames everywhere, that is 4978 bytes. The figure does not depend on how many packets are queued. It covers the head of the class only, so an update also waits for interactive packets with earlier deadlines. It says nothing about time: divide by your pacing rate, and add the pacer's wait for the packet itself and whatever QUIC has already accepted.

## Limits

- Shares divide sends among packets already queued. They do not divide queue space. Media can still fill the queue and cause later audio or background pushes to return `Full`. `reserve_interactive` protects input only.
- Without a backlog there is nothing to share. A queue drained faster than it fills sends everything regardless of weight.
- A packet is charged when it leaves the queue. If `flush` then finds its deadline passed, the class still pays for it.
- A paced refusal charges nothing and leaves the choice unchanged. A newly pushed packet can still change it.
- Passing different shares to `set_shares` restarts the accounting. Passing the current value again does nothing. Do not alternate values per packet.
- Each call scans the queue once, so keep queues small.

## Changing the pacing rate

`Pacer::set_rate` accepts a new rate in bytes per second, for example from a bitrate controller. It first credits the time up to `now` at the old rate, capped at the burst, so switching rates adds no burst. The burst itself does not change. Zero is rejected. A sleep computed by `wake_after` before the change is stale, so compute it again.
