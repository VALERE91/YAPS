#!/usr/bin/env bash
# Starts a broker, the game server (god view), one keyboard player and BOTS bot players.
# Ctrl-C stops everything. Usage: ./run.sh [BOTS=3]
set -euo pipefail
cd "$(dirname "$0")"
BOTS="${1:-3}"
TOKEN=demo-secret
DIR="$(mktemp -d)"
trap 'kill 0 2>/dev/null; rm -rf "$DIR"' EXIT

cargo build --release --manifest-path ../../Cargo.toml -p pubsub-server
cargo build
printf 'listen = "127.0.0.1:4433"\nserver_tokens = ["%s"]\n' "$TOKEN" > "$DIR/broker.toml"

../../target/release/pubsub-server --config "$DIR/broker.toml" --dev --dev-cert-out "$DIR/cert.der" &
while [ ! -s "$DIR/cert.der" ]; do sleep 0.1; done

ARGS=(--cert "$DIR/cert.der")
./target/debug/game-server "${ARGS[@]}" --token "$TOKEN" &
sleep 1 # let the server create its topics before players join
./target/debug/game-client "${ARGS[@]}" &
for _ in $(seq 1 "$BOTS"); do
  ./target/debug/game-client "${ARGS[@]}" --bot &
done
wait
