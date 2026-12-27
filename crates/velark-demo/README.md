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

TRANSCRIPT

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

NUMBERS

## What is in it

| What one sees | How it goes | Where |
| --- | --- | --- |
| Movement | A stream of `StreamKind::Data` with 30 positions a second. Only the newest counts, and `Track` moves evenly between the last two | `player.rs`, `track.rs` |
| Chat | `room.send`, which the server passes on with `send_to_others` | `player.rs`, `host.rs` |
| Coins, names and scores | The state of the room, which only the server sets | `host.rs` |
| Taking a coin, the dice | `node.call`. It runs at most once, so no coin counts twice | `player.rs`, `host.rs` |
| The big file | `node.open_pipe` | `player.rs`, `host.rs` |
| Coming back | The kit dials and joins again. Only the stream has to be opened again | `Event::Rejoined` in `player.rs` |
| The bad line | A UDP relay that knows nothing about Velark | `line.rs` |
| The screen | `velark_sys::terminal` for raw keys, and a grid of cells | `play.rs`, `screen.rs`, `keys.rs` |

To start something of your own, copy `player.rs` and `host.rs` and replace `arena.rs`, which holds the rules and messages of this game. `tests/arena.rs` lets bots play over a good and a bad line and checks that everybody sees everybody, that every line of chat arrives once and in order, and that all agree on the state.

What it leaves out:

* **The server believes where players say they are.** It passes streams on, and its application does not see them. So a changed program could take every coin.
* **Everybody with the line gets in.** To admit only some, give `Node::listen` their keys.
* A player has a new key each time, so points last through a lost connection but not through a new start. `stored_identity` would keep the key.

It needs no packages but Tokio, which `velark-kit` uses as well. CI tests it on Linux, macOS and Windows. The game itself was played by a script on all three, and by hand on none of them.
