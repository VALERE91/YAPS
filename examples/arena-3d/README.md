# Arena 3D

A third-person arena shooter replicated entirely through the pubsub broker: Bevy 0.20, Kenney
models (CC0, see `assets/*/License.txt`), its own workspace so Bevy stays out of the core
crates' build.

```sh
./run.sh            # broker + arena server + 40 headless bots + your window (QUIC)
./run.sh 150 gns    # 150 bots, players over GameNetworkingSockets
HEADLESS=1 ./run.sh 200
OBJECTS=1 ./run.sh  # each player is one pubsub object: atomic updates, Life as LOD level 1
```

Controls: WASD, mouse aim (click to capture, Esc releases), click or space fires, Q/E turn,
F toggles fog (shows relevancy pop-in), R draws the radii, F12 saves a screenshot.

## Replication model

One subtree per player, created by the server when the player connects. Only the root is
placed in the world; the server moves it once per tick and every child follows.

| Topic | Channel | Placement | Payload |
|---|---|---|---|
| `P{id}` | reliable, retained | world, radius 30 m | hue, name |
| `P{id}/T` | unreliable, 30 Hz | inherits | tick, last input, position (2 × u16), yaw, flags (15 B) |
| `P{id}/Life` | reliable, retained | inherits, radius 12 m (level of detail) | hp, kills, deaths |
| `P{id}/Shot` | reliable | inherits | tracer |
| `input/{id}` | unreliable, 30 Hz | none, subscribed by the server for the player | input (9 B) |
| `game/feed` | reliable | none, every player | kill |

Netcode: the server is authoritative at 30 Hz and applies one queued input per tick. The
client predicts its own player with the same `step` function and replays unacknowledged
inputs on each state, so mispredictions show as a decaying offset. Other players are
interpolated 100 ms behind the newest state. Hitscan uses current server positions, with
no lag compensation.

Nothing in the game code chooses who receives what. Late joiners get the retained spawn and
health on discovery, health bars appear only within 12 m, and players beyond 30 m are never
sent.

## Measuring

`arena-bots` runs hundreds of players in one process and writes a JSON report covering the
measured window (`window_unix_ms`). It contains the bots process's CPU and memory
(`pubsub-resources`) and, per bot and per second, the states, health, shots and kill-feed
messages received, the payload bytes and the topic churn. Use the window to cut the
broker's `resource_log` (see `docs/bench-linux.md` in [PubSubGaming](https://github.com/VALERE91/PubSubGaming)). Run the same command over each
transport:

```sh
cargo build --release --features gns
target/release/arena-server --cert cert.der --token t &
target/release/arena-bots --cert cert.der --bots 300 --warmup 10 --duration 60 --out quic.json
target/release/arena-bots --transport gns --broker 10.0.0.1:4434 --bots 300 \
    --warmup 10 --duration 60 --out gns.json
```

Options: `--endpoints N` (QUIC sockets the bots share), `--gns-poll-us`, `--iface eth0`
(interface counters, Linux), `--label`. The game server always connects over QUIC: only the
players' transport is under test.

Several game sessions can share one broker: start K servers with `--sessions K --session s`
(s = 0..K-1). Server s takes the players whose client id is s modulo K and runs them in
broker world s, so relevancy never crosses sessions; its kill feed is `game/feed/{s}`.

A heavier, AA-like load: `arena-server --npcs M` adds M server-driven NPCs per session
(`arena_3d::Brain`: wander, fight the nearest visible player), each with a player's topics
and an id from `arena_3d::npc_id`; `--state-bytes B` appends B bytes of `arena_3d::Extra`
(animation that changes every tick while moving, equipment-like chunks that change every
couple of seconds) to every state. Give the bots the same `--state-bytes`, so they find the
stamp. The server prints, every `--report-s` seconds, a JSON line with its mean simulation
and replication (publishing) time per tick.

An engine's own costs: `--props N` compares N 8-byte properties per entity with their last
published values before publishing (`arena_3d::Props`, `Shadow`; compared, never sent), and
`--sim-rays R` casts R line-of-sight rays per entity and tick.

### Broker XOR delta

With `xor_delta_keyframe = K` in the broker's config, the broker delta-codes plain
unreliable topics: it XORs each payload against the previous one on the topic, run-length
codes it, and sends a keyframe every K messages (`pubsub_proto::XorEncoder`). It knows
nothing about the payload. Clients decode it with `--xor-delta` (both `arena-server` and
`arena-bots`: every client must match the broker). A client that loses a datagram drops that
topic's deltas until the next keyframe. Objects mode is not delta coded.
