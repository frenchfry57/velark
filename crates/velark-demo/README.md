# velark-demo

A small arena that shows what [`velark-kit`](../velark-kit/README.md) is for: players move, collect coins, chat and roll dice over a good or a very bad line. It is also meant to be copied from. So far only bots play it. The screen for people comes next.

```sh
velark-demo host                                # prints the line for the others
velark-demo bots 8 192.0.2.7:7777/5d1c...       # simulated players
```

The line holds the address of the server and its public key, so that nobody else can answer in its place. Whoever has the line gets in. `host --key arena.key` keeps the key in a file, and then the line stays the same the next time. The others must be able to reach the UDP port, which is 7777 or, for example, the one in `host 0.0.0.0:9000`.

`--loss 20 --delay 40 --jitter 10 --rate 20` gives `bots` a bad line on a good one, by a small UDP relay in the same process.

`bots` plays without a terminal for ten seconds and prints numbers:

```console
$ velark-demo bots 8 127.0.0.1:7777/5d1c... --loss 20 --delay 40 --jitter 10 --rate 20 --file
positions  19414 of 19664 arrived (98.7 %)
           later than the fastest by 10.3 ms (half), 64.1 ms (99 of 100)
chat       79 lines said, 553 heard by the others
calls      103 answered, 0 not, in 94.0 ms (half), 148.2 ms (99 of 100)
coins      17 taken, 0 calls without an answer
file       1.0 MB sent meanwhile
sessions   0 lost
at the end all heard everything and agree on the state
```

With `--file` one of the bots sends big files meanwhile. What it cost in one run of each on a Linux machine of GitHub, with 8 bots on lines of 20 Mbit/s:

| Line | File | Positions that arrived | Later than the fastest, 99 of 100 | Calls, half / 99 of 100 |
| --- | --- | --: | --: | --: |
| 20 ms | – | 100.0 % | 2.9 ms | 42.2 / 43.8 ms |
| 20 ms | 23.8 MB | 100.0 % | 12.8 ms | 42.3 / 53.1 ms |
| 40 to 50 ms, 20 % lost | – | 99.2 % | 72.5 ms | 93.4 / 115.9 ms |
| 40 to 50 ms, 20 % lost | 1.0 MB | 98.7 % | 64.1 ms | 94.0 / 148.2 ms |

A position goes over two such lines, from one bot to the server and on to the next. Only one bot of the eight shares its line with the file. The file itself suffers from the loss: it gets less than 1 of the 20 Mbit/s.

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

To start something of your own, copy `player.rs` and `host.rs` and replace `arena.rs`, which holds the rules and messages of this game. `tests/arena.rs` lets bots play over a good and a bad line and checks that everybody sees everybody, that every line of chat arrives once and in order, and that all agree on the state.

What it leaves out:

* **The server believes where players say they are.** It passes streams on, and its application does not see them. So a changed program could take every coin.
* **Everybody with the line gets in.** To admit only some, give `Node::listen` their keys.
* A player has a new key each time, so points last through a lost connection but not through a new start. `stored_identity` would keep the key.

It needs no packages but Tokio, which `velark-kit` uses as well. CI tests it on Linux, macOS and Windows.
