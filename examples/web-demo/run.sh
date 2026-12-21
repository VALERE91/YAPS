#!/usr/bin/env bash
# Cross-play demo: a broker serving raw QUIC and WebTransport, the bevy-demo game server and
# native players, and this page as a browser player in the same world.
# Ctrl-C stops everything. Usage: ./run.sh [BOTS=2]   (needs trunk and the wasm32 target)
set -euo pipefail
cd "$(dirname "$0")"
BOTS="${1:-2}"
TOKEN=demo-secret
DIR="$(mktemp -d)"
trap 'kill 0 2>/dev/null; rm -rf "$DIR"' EXIT

cargo build --release --manifest-path ../../Cargo.toml -p pubsub-server --features webtransport
cargo build --manifest-path ../bevy-demo/Cargo.toml
printf 'listen = "127.0.0.1:4433"\nserver_tokens = ["%s"]\n[webtransport]\nlisten = "127.0.0.1:4434"\n' \
  "$TOKEN" > "$DIR/broker.toml"

../../target/release/pubsub-server --config "$DIR/broker.toml" --dev --dev-cert-out "$DIR/cert.der" &
while [ ! -s "$DIR/cert.der" ]; do sleep 0.1; done
# Browsers accept a self-signed certificate (valid 13 days) by its SHA-256.
HASH="$(shasum -a 256 "$DIR/cert.der" | cut -d' ' -f1)"

BIN=../bevy-demo/target/debug
"$BIN/game-server" --cert "$DIR/cert.der" --token "$TOKEN" &
sleep 1 # let the server create its topics before players join
for _ in $(seq 1 "$BOTS"); do "$BIN/game-client" --cert "$DIR/cert.der" --bot & done

echo
echo "Open http://127.0.0.1:8080/?wt=127.0.0.1:4434&hash=$HASH in Chrome, Edge or Firefox."
echo
trunk serve --address 127.0.0.1 --port 8080
