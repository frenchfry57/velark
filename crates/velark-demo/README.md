# velark-demo

A small arena in the terminal that shows in a minute what [`velark-kit`](../velark-kit/README.md) is for. It is also meant to be copied from: this is a whole multiplayer program, from the first packet to coming back after a lost connection.

```sh
cargo run --release -p velark-demo -- try
```

This starts a server, three bots and you, all in one window. Then:

1. **Move** with the arrows or WASD and collect the coins `◆`. Space stops.
2. **Press `b`.** From now on every fifth packet between you and the server is lost, each way, and the others take 40 to 50 ms. Watch the bots: they still move evenly.
3. **Press `f`** to send 20 MB in the background. Move, press Enter and chat, roll the dice with `r`: none of it waits for the file.
4. **Press `q`** to leave.

TRANSCRIPT

* **line**: the connection as `Node::quality` sees it. Loss is of what this side sent in the last five seconds.
* **fixed**: lost packets and messages that were restored from what else arrived, so nobody had to ask for them again and wait a round trip.
* **feel**: how much later than the fastest the positions of others came in the last second, half of them and the worst, and how long a call to the server took.

## With others

```sh
velark-demo host                  # prints the line for the others
velark-demo join 192.0.2.7:7777/5d1c... --name Ann
```

Whoever has the line gets in, and the key in it makes sure that it is this server that answers. `host --key arena.key` keeps the key in a file, so that the line stays the same the next time. The host needs a UDP port that the others can reach: 7777, or another one as in `host 0.0.0.0:9000`.

`--loss 20 --delay 40 --jitter 10 --rate 20` gives `join` and `bots` a bad line on a good one, by a small UDP relay in the same process. `b` switches it off and on.

```sh
velark-demo bots 8 127.0.0.1:7777/5d1c... --loss 20 --delay 40 --jitter 10
```

plays without a terminal for ten seconds and prints numbers:

NUMBERS

## What is in it

| What one sees | How it goes | Where |
| --- | --- | --- |
| Movement | A stream of `StreamKind::Data`, 30 positions a second. Only the newest counts, and `Track` moves between the last two | `player.rs`, `track.rs` |
| Chat | `room.send`, which the server passes on with `send_to_others` | `player.rs`, `host.rs` |
| Coins, names and scores | The state of the room, which only the server sets | `host.rs` |
| Taking a coin, the dice | `node.call`. It runs at most once, so nobody gets a point twice | `player.rs`, `host.rs` |
| The big file | `node.open_pipe` | `play.rs`, `host.rs` |
| Coming back | The kit dials and joins again. Only the stream has to be opened again | `player.rs`, `Event::Rejoined` |
| The bad line | A UDP relay that needs to know nothing about Velark | `line.rs` |
| The screen | `velark_sys::terminal` for raw keys, and a grid of cells | `screen.rs`, `keys.rs` |

To start something of your own, copy `player.rs` and `host.rs` and replace `arena.rs`, which holds all that is about this game. `tests/arena.rs` then tests it with bots over both lines.

What it leaves out:

* **The server believes where players say they are.** It passes streams on and its application does not see them, so a changed client could take every coin.
* **Everybody with the line gets in.** To admit only some, give `Node::listen` their keys.
* A player gets a new key with every start, so points are only kept through a lost connection. `stored_identity` would keep them longer.

It depends on nothing but Tokio, which `velark-kit` uses too, and the crates of this workspace. It is meant for Linux, macOS, Windows 10 or later and Android (Termux).
