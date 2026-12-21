#!/usr/bin/env bash
# Starts a broker, the arena server, BOTS headless bots and one windowed player.
# Usage: ./run.sh [BOTS=40] [quic|gns]. Ctrl-C stops everything.
# HEADLESS=1 skips the window (bots only, e.g. to watch the logs or measure).
# OBJECTS=1 replicates each player as one pubsub object (atomic updates).
set -euo pipefail
cd "$(dirname "$0")"
BOTS="${1:-40}"
TRANSPORT="${2:-quic}"
TOKEN=demo-secret
DIR="$(mktemp -d)"
trap 'kill 0 2>/dev/null; rm -rf "$DIR"' EXIT

FEATURES=""
printf 'listen = "127.0.0.1:4433"\nserver_tokens = ["%s"]\n' "$TOKEN" > "$DIR/broker.toml"
ARGS=(--cert "$DIR/cert.der")
if [ "$TRANSPORT" = gns ]; then
  FEATURES="--features gns"
  printf '[gns]\nlisten = "127.0.0.1:4434"\ninsecure = true\n' >> "$DIR/broker.toml"
  ARGS=(--transport gns --broker 127.0.0.1:4434)
fi

cargo build --release --manifest-path ../../Cargo.toml -p pubsub-server $FEATURES
cargo build --release $FEATURES

../../target/release/pubsub-server --config "$DIR/broker.toml" --dev --dev-cert-out "$DIR/cert.der" &
while [ ! -s "$DIR/cert.der" ]; do sleep 0.1; done

# The game server always uses QUIC: the transport under study is the players'.
SERVER_ARGS=()
[ -n "${OBJECTS:-}" ] && SERVER_ARGS=(--objects)
./target/release/arena-server --cert "$DIR/cert.der" --token "$TOKEN" ${SERVER_ARGS[@]+"${SERVER_ARGS[@]}"} &
sleep 1 # let the server subscribe before players join
./target/release/arena-bots "${ARGS[@]}" --bots "$BOTS" --duration 100000 --warmup 0 &
if [ -z "${HEADLESS:-}" ]; then
  ./target/release/arena-client "${ARGS[@]}" &
fi
wait
