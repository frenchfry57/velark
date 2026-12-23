# Multi-frame reassembly

`media::Reassembler` holds one frame. The first part of frame N+1 discards an incomplete frame N, so reordering across a frame boundary loses frames that would have completed. `window::FrameWindow` keeps up to `depth` consecutive frames in flight, from 1 through 64, and releases them in frame order. It reads the same [media payload](wire.md#optional-media-payload), so the sender does not change.

## Choosing a receiver

| Receiver | Use it for | Cost |
| --- | --- | --- |
| `media::Reassembler` | Independently decodable frames where the newest matters most | Delivers a frame as soon as it completes. Reordering across boundaries loses frames |
| `window::FrameWindow` | Fragmented frames that need order or depend on each other, such as inter-frame video | A complete frame can wait behind a gap for up to one lifetime. Holds several frames of memory |
| `playout::Playout` | Equal-duration, single-part audio blocks played on a fixed clock | Delivers on each tick, never early. Rejects fragmented frames |

The window recovers reordering, not loss. A lost part still loses its frame, and it delays the frames behind it.

## Use

```rust
use std::time::{Duration, Instant};
use velark::{media::{Chunk, ReassemblyBudget}, window::{Event, FrameWindow}};

let budget = ReassemblyBudget::new(1 << 20);
let mut window = FrameWindow::new(Duration::from_millis(100), 8, budget)
    .unwrap()
    .starting_at(0);
let part = Chunk { frame: 0, timestamp: 0, index: 0, count: 1, data: b"key" };
for event in window.push(part, Instant::now()).events {
    match event {
        Event::Frame(sample) => assert_eq!(sample.data, b"key"),
        Event::Skipped { .. } | Event::Resync { .. } => { /* request a keyframe */ }
    }
}
// Sleep until this instant or the next datagram, then call `window.poll`.
let wake: Option<Instant> = window.next_deadline();
assert_eq!(wake, None); // Nothing is waiting here.
```

Both `push` and `poll` return events. Apply them in order. `push` applies due deadlines before it looks at the fragment. Pass a `now` that never goes backwards.

Without `starting_at`, the first valid fragment sets the starting frame. Anything earlier that arrives afterwards is late.

## When a frame is given up

Each frame's deadline is its first accepted part plus the lifetime. Later parts never move it. The window only gives up its oldest unreleased frame:

| Oldest frame | Given up when |
| --- | --- |
| Incomplete | Its own deadline passes, or the deadline of a complete frame waiting behind it passes |
| No part received | The deadline of any later frame in the window passes |
| Refused by the budget | Immediately |
| Any incomplete or missing frame | A newer number pushes it out of the window |

So a complete frame is delivered no later than one lifetime after its first part, as long as the caller polls at `next_deadline`. A frame whose first part arrived late can be given up before its own deadline, to keep that promise for a later one. An incomplete frame behind the oldest one releases its memory at its own deadline and is reported when its turn comes.

`Event::Skipped { first, count }` covers consecutive numbers that will never be delivered, including numbers never seen. The skip for a jump of 2^31 - 1 is one event. Ranges from separate calls are not merged. A pushed-out frame that was complete is delivered, not skipped.

## Jumps, resets and bad numbers

Numbers wrap. A number less than 2^31 ahead of the oldest frame is newer. Anything else is behind the window and ignored as late.

A newer number beyond the window moves the window so that it becomes the last slot. Incomplete frames pushed out are evicted. **One wrong or hostile frame number is enough to move the window**, and the real stream then looks late. It recovers as follows:

- If the real stream is at most 64 behind the window, it is ignored until it catches up, which costs at most 64 frames.
- If it is further behind, the window follows it after seeing 4 advancing numbers, each at most 64 newer than the last, spread over at least one lifetime with nothing admitted in between. It returns `Event::Resync { first }` and continues from there.

The same rule covers a sender that restarts its counter. A restart that happens to look newer moves the window forward instead, and the reported skip is then meaningless.

Output is strictly ascending between `Resync` events. After one, numbers can repeat or go down, so reset decoder state. A peer that controls its own frame numbers can force this. If you negotiate resets out of band, start a new window instead of waiting.

The first part's timestamp and part count bind a frame. Parts that disagree are invalid and do not change it. A refused or expired frame stays dead while its number is in the window.

## Memory

The window reserves `ReassemblyBudget::cost(count)` for each frame it holds, complete or not, until the frame is delivered, expires, is pushed out or the window is dropped. One window therefore reserves at most the smaller of the budget and `depth * cost(256)`. On a 64-bit target:

| Depth | Largest reservation |
| --- | --- |
| 1 | 561,152 bytes |
| 8 | 4,489,216 bytes |
| 64 | 35,913,728 bytes |

Delivered samples leave the budget. One call can return up to `depth` of them, at most `depth * 278,528` bytes, and their credit is already free for other users of the budget. Drop or consume them before assuming that memory is gone. The slot array is allocated once, and allocator overhead is not counted.

Give the budget at least `depth * cost(parts)` for the largest frame you expect. With less, older frames keep their credit and newer ones are refused. A refused frame is skipped, and `Admission::OverBudget` reports it. Windows that share a budget also compete for it.

Work per call depends on `depth`, never on the size of a jump. The window does not limit datagram rates.

## Counters

`stats` reports frames completed, expired, evicted and refused over budget, plus the total numbers skipped and resynchronizations. Skipped also includes numbers never seen, so it can exceed the other three loss counts together.
