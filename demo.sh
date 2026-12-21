#!/usr/bin/env bash
# Launches the Bevy demo: broker, game server (god view), one WASD player and BOTS bots.
# Usage: ./demo.sh [BOTS=3]. Ctrl-C stops everything.
exec "$(dirname "$0")/examples/bevy-demo/run.sh" "$@"
