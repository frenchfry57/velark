# velark-demo

A small arena in the terminal that shows in a minute what [`velark-kit`](../velark-kit/README.md) is for. It is also meant to be copied from: this is a whole multiplayer program, from the first packet to coming back after a lost connection.

```sh
cargo run --release -p velark-demo -- try
```

This starts a server, three bots and you, all in one window. Then:

1. **Move** with the arrows or WASD and collect the coins `◆`. Space stops.
2. **Press `f`** to send 20 MB in the background, which fills the line of 20 Mbit/s for some seconds. Move, press Enter and chat, roll the dice with `r`: none of it waits for the file.
3. **Press `b`.** From now on every fifth packet between you and the server is lost, each way, and the others take 40 to 50 ms. Watch the bots: they still move evenly, and what you say still arrives once and in order. A file crawls now, but does not disturb the rest.
4. **Press `q`** to leave.

```text
Velark demo, 4 here                                       BAD LINE 20% +40-50 ms
┌──────────────────────────────────────────┐   13  Ben
│                                          │   12  Ada
│    ◆                                     │    9  Cleo
│                                          │    0  Ann
│                                          │
│                                          │
│             ▀ Ann                   ◆    │
│                                          │ Ada: #0 that coin was mine
│                                 Cleo ▀   │ Ada rolled a 5
│                        ▄ Ben             │ Ann rolled a 2
│          ◆                               │ Ann: hello everybody
│                                          │ Ben: #0 nice weather today
│     ◆     ▀ Ada                          │ Ben rolled a 1
│                                          │ Cleo: #0 who rolls a six?
│                                          │ Cleo rolled a 3
└──────────────────────────────────────────┘ Ada: #1 nice weather today
line  89 ms round trip, 21.0 % lost, poor    Ann sent 20.0 MB in 8.4 s
fixed 273 losses undone without asking       Ben: #1 who rolls a six?
feel  moves +4 ms (worst +36), call 145 ms   Cleo: #1 over here!
file  0.5 of 20 MB, 0.7 Mbit/s               Ada: #2 who rolls a six?
                                             Ben: #2 over here!
                                             Cleo: #2 I can see all of you
arrows move  enter chat  r dice  f big file  b bad line  q quit
```

* **line**: the connection as `Node::server_quality` sees it. Loss is of what this side sent in the last five seconds.
* **fixed**: lost packets and messages that were restored from what else arrived, so nobody had to ask for them again and wait a round trip.
* **feel**: how much later than the fastest the positions of others came in the last second, half of them and the worst, and how long a call to the server took.

## With others

```sh
velark-demo host                                # prints the line for the others
velark-demo join 192.0.2.7:7777/5d1c... --name Ann
```

The line holds the address of the server and its public key, so that nobody else can answer in its place. Whoever has the line gets in. `host --key arena.key` keeps the key in a file, and then the line stays the same the next time. The others must be able to reach the UDP port, which is 7777 or, for example, the one in `host 0.0.0.0:9000`.

`--loss 20 --delay 40 --jitter 10 --rate 20` gives `join` and `bots` a bad line on a good one, by a small UDP relay in the same process. In the game `b` turns it off and on.

`bots` plays without a terminal for ten seconds and prints numbers:

```console
$ velark-demo bots 8 127.0.0.1:7777/5d1c... --loss 20 --delay 40 --jitter 10 --rate 20 --file
positions  19866 of 19914 arrived (99.8 %)
           later than the fastest by 9.9 ms (half), 44.7 ms (99 of 100)
chat       79 lines said, 553 heard by the others
calls      103 answered, 0 not, in 92.1 ms (half), 116.0 ms (99 of 100)
coins      13 taken, 0 refused as too far away, 0 calls without an answer
file       4.5 MB sent meanwhile
sessions   0 lost
at the end all heard everything and agree on the state
```

With `--file` one of the bots sends big files meanwhile. What it cost on a Linux machine of GitHub, the middle of three runs of ten seconds in each column, with 8 bots on lines of 20 Mbit/s:

| Line | File | Positions that arrived | Later than the fastest, 99 of 100 | Calls, half / 99 of 100 |
| --- | --- | --: | --: | --: |
| 20 ms | – | 100.0 % | 2.7 ms | 42.1 / 43.2 ms |
| 20 ms | 24.1 MB | 100.0 % | 11.7 ms | 42.2 / 53.0 ms |
| 40 to 50 ms, 20 % lost | – | 99.9 % | 39.1 ms | 93.4 / 116.1 ms |
| 40 to 50 ms, 20 % lost | 4.5 MB | 99.8 % | 49.5 ms | 93.3 / 123.6 ms |

A position goes over two such lines, from one bot to the server and on to the next. Only one bot of the eight shares its line with the file. The file itself suffers from the loss: 1.7 to 5.8 MB in ten seconds are 1 to 5 of the 20 Mbit/s.

## What is in it

| What one sees | How it goes | Where |
| --- | --- | --- |
| Movement | A stream of `StreamKind::Data` with 30 positions a second. Only the newest counts, and `Track` moves evenly between the last two | `player.rs`, `track.rs` |
| Chat | `room.send`, which the server passes on with `send_to_others` | `player.rs`, `host.rs` |
| Where players may be | The server hears the positions as well, with `room.hear`, and follows them as far as one can walk | `host.rs` |
| Coins, names and scores | The state of the room, which only the server sets. It made the room with `node.open_room`, so the coins stay when nobody is there | `host.rs` |
| Taking a coin, the dice | `node.call`. It runs at most once, so no coin counts twice | `player.rs`, `host.rs` |
| The big file | `node.open_pipe` | `player.rs`, `host.rs` |
| Coming back | The kit dials and joins again. Only the stream has to be opened again | `Event::Rejoined` in `player.rs` |
| The bad line | A UDP relay that knows nothing about Velark | `line.rs` |
| The screen | `velark_sys::terminal` for raw keys, and a grid of cells | `play.rs`, `screen.rs`, `keys.rs` |

To start something of your own, copy `player.rs` and `host.rs` and replace `arena.rs`, which holds the rules and messages of this game. `tests/arena.rs` lets bots play over a good and a bad line and checks that everybody sees everybody, that every line of chat arrives once and in order, and that all agree on the state.

What it leaves out:

* **The server knows where players are, but tells the others what players say.** It follows the positions no faster than one can walk, and gives a coin only to somebody who can be there. A changed program that jumps gains the few cells of leeway that lost positions make necessary, and no more, but the others still see it jump. For more, let only the server hear the positions, with `Hear::Alone`, and send its own to everybody.
* **Everybody with the line gets in.** To admit only some, give `Node::listen` their keys.
* A player has a new key each time, so points last through a lost connection but not through a new start. `stored_identity` would keep the key.

It needs no packages but Tokio, which `velark-kit` uses as well. CI tests it on Linux, macOS and Windows. The game itself was played by a script on all three and on an Android phone in Termux, which has to be Android 9 or later.
