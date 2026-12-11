#!/usr/bin/env bash
cd "$(dirname "$0")/.."
for f in logs/node-*.pid; do kill "$(cat "$f")" 2>/dev/null; rm -f "$f"; done
echo "Cluster stopped."
