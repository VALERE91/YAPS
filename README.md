# YAPS

Yet Another Pub/Sub: a PubSub broker for games, built on QUIC ([quinn](https://github.com/quinn-rs/quinn)).

- Each topic is either reliable (QUIC uni stream) or unreliable (QUIC datagram).
- Clients register as **players** or **dedicated servers**.
- A built-in relevancy service subscribes players to world-based topics by squared distance.
- Hierarchies: place an entity's root topic (`Player7`) and every topic under it
  (`Player7/Life`, `Player7/Transform/Position`) follows its position, including topics created
  later. A child may declare its own radius (`Placement::Radius(30.0)`) for level of detail by
  distance: far players get the transform, near ones the details too.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT), at your option.

## Running

```sh
# Broker with a self-signed localhost certificate written for clients to pin.
cargo run --release -p pubsub-server -- --dev --dev-cert-out cert.der
# Or with a config file (every field optional, see crates/pubsub-server/src/config.rs).
cargo run --release -p pubsub-server -- --config broker.toml
```

## GameNetworkingSockets transport (optional)

The broker can also serve clients over Valve's
[GameNetworkingSockets](https://github.com/ValveSoftware/GameNetworkingSockets) (GNS), next to
QUIC and sharing the same topics, for transport benchmarks now and Steam support later. Build
with the `gns` feature (needs cmake, protobuf and OpenSSL: `brew install cmake protobuf
openssl`, or `apt install cmake protobuf-compiler libprotobuf-dev libssl-dev pkg-config
libclang-dev`).

```toml
# broker.toml
[gns]
listen = "0.0.0.0:4434"   # GNS cannot use port 0
insecure = true           # required: without Steam, GNS connections are unauthenticated
# poll_us = 200           # sleep-poll instead of GNS manual poll mode (0 = busy polling)
topic_lanes = 8           # lanes reliable topics spread over (1-253)
```

```sh
cargo run --release -p pubsub-server --features gns -- --config broker.toml
```

Clients pick it with `ClientConfig::transport = Transport::Gns`. Control and datagrams have a
lane each; reliable topics spread over `topic_lanes` ordered lanes (`alias % topic_lanes`), so
topics sharing a lane stall together. GNS 1.6.0 mis-encodes lanes 8 and above: the build uses
a patched fork (see `[patch.crates-io]` in `Cargo.toml`). The polling thread runs GNS's
event-driven manual poll mode; setting `poll_us` sleep-polls instead, which adds up to
`poll_us` of receive latency (clients: `pubsub_client::set_gns_poll_interval`).

### Isolation

`isolation` (top level of `broker.toml`) sets what a loss on reliable data may stall, toward
every client: `"topic"` (default; one QUIC stream per topic or object, `topic_lanes` GNS
lanes) or `"connection"` (one shared QUIC stream, one GNS lane: the classic single reliable
channel). It exists to compare transports at equal isolation.

## Objects

For game-object publishers: a dedicated server registers an `ObjectType` once (fields with a
reliability and a level of detail; levels are decreasing radii), then creates instances. An
instance is a root topic plus one ordinary topic per field (`P42/Life`), so filters and
discovery see them. `publish_object(root, fields)` sends any subset of fields atomically per
channel: the reliable ones in one stream frame, the unreliable ones in one datagram. Players
get `ClientEvent::Object` holding the fields of the levels their distance allows, and one
snapshot of a level's retained fields when they enter it. Dedicated servers subscribed by
filter must match the root to receive updates.

## Benchmarks

Micro-benchmarks: `cargo bench -p pubsub-proto --bench codec`, `-p pubsub-net --bench outbox`,
`-p pubsub-relevancy --bench grid`. Load generators, transport comparisons and the research
experiments live in a separate repository,
[PubSubGaming](https://github.com/VALERE91/PubSubGaming).

## Bevy demo

A top-down 2D game in `examples/bevy-demo` (its own workspace, so Bevy stays out of the core
crates' build): an authoritative game server with 300 wandering AIs on a 2000×2000 map, and
player windows that draw **only the topics relevancy subscribed them to**.

```sh
./demo.sh                      # broker + game server (god view) + 1 WASD player + 3 bots
./demo.sh 6                    # ... + 6 bots
```

- Player windows: your radius (enter) and hysteresis ring (leave); green ring = topic
  discovered, red ring = topic lost. Nothing outside the radius is ever received.
- God view: every entity, each player's radius, and lines to the topics the broker actually
  subscribed that player to (each client reports its set on `seen/<id>`).

## Arena 3D

`examples/arena-3d` is a third-person shooter (Bevy, Kenney models) replicated with topic
hierarchies: one placed root per player, children for state, health (level of detail) and
shots. It has client prediction, interpolation, a QUIC/GNS switch, and headless bots that
write JSON resource reports, so it doubles as the engine workload for transport comparisons.
See [its README](examples/arena-3d/README.md); `./examples/arena-3d/run.sh` starts it.
