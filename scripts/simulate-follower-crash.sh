#!/usr/bin/env bash
set -euo pipefail

# Simulates a follower crash, writes during follower outage, restarts follower, and checks catch-up.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PEERS="node1=127.0.0.1:9081|127.0.0.1:8081,node2=127.0.0.1:9082|127.0.0.1:8082,node3=127.0.0.1:9083|127.0.0.1:8083"

port_for() { case "$1" in node1) echo 8081;; node2) echo 8082;; node3) echo 8083;; esac; }
rport_for() { case "$1" in node1) echo 9081;; node2) echo 9082;; node3) echo 9083;; esac; }

LEADER=$(curl -sf "http://127.0.0.1:8081/cluster/leader" | python3 -c 'import json,sys; print(json.load(sys.stdin)["leader_id"])')
FOLLOWER="node2"
[[ "$LEADER" == "node2" ]] && FOLLOWER="node3"

echo "Leader=$LEADER, crashing follower=$FOLLOWER"
kill -9 "$(cat "$ROOT_DIR/data/pids/$FOLLOWER.pid")"
rm -f "$ROOT_DIR/data/pids/$FOLLOWER.pid"

for i in 1 2 3; do
  curl -sf -X PUT "http://127.0.0.1:$(port_for "$LEADER")/kv/sim:follower:$i" -H "Content-Type: application/json" -d "{\"value\":\"v$i\"}" >/dev/null
done
echo "Committed 3 writes while $FOLLOWER was down."

VENV_PY="$ROOT_DIR/.venv/bin/python"
PYTHONPATH="$ROOT_DIR" "$VENV_PY" -m raftkv.main \
  --id="$FOLLOWER" \
  --http-addr="127.0.0.1:$(port_for "$FOLLOWER")" \
  --raft-addr="127.0.0.1:$(rport_for "$FOLLOWER")" \
  --peers="$PEERS" \
  --data-dir="$ROOT_DIR/data/$FOLLOWER" \
  >> "$ROOT_DIR/data/logs/$FOLLOWER.log" 2>&1 &
echo $! > "$ROOT_DIR/data/pids/$FOLLOWER.pid"

sleep 1.2
echo "Recovered $FOLLOWER local KV check:"
curl -sf "http://127.0.0.1:$(port_for "$FOLLOWER")/kv/sim:follower:3?local=true" | python3 -m json.tool
