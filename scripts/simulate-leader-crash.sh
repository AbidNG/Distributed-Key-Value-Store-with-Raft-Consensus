#!/usr/bin/env bash
set -euo pipefail

# Simulates a leader crash on a running local 3-node cluster, writes data during
# the outage, restarts the crashed node, and verifies convergence.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PEERS="node1=127.0.0.1:9081|127.0.0.1:8081,node2=127.0.0.1:9082|127.0.0.1:8082,node3=127.0.0.1:9083|127.0.0.1:8083"

port_for() {
  case "$1" in node1) echo 8081;; node2) echo 8082;; node3) echo 8083;; esac
}
rport_for() {
  case "$1" in node1) echo 9081;; node2) echo 9082;; node3) echo 9083;; esac
}

LEADER=""
for p in 8081 8082 8083; do
  if out=$(curl -sf "http://127.0.0.1:$p/cluster/leader" 2>/dev/null); then
    LEADER=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["leader_id"])' <<< "$out")
    break
  fi
done

if [[ -z "$LEADER" ]]; then
  echo "Cluster is not running. Start it first with ./scripts/run-cluster.sh" >&2
  exit 1
fi

echo "Current leader: $LEADER"
curl -sf -X PUT "http://127.0.0.1:$(port_for "$LEADER")/kv/sim:leader_crash" -H "Content-Type: application/json" -d '{"value":"before"}' >/dev/null

PID=$(cat "$ROOT_DIR/data/pids/$LEADER.pid")
kill -9 "$PID"
rm -f "$ROOT_DIR/data/pids/$LEADER.pid"
echo "Killed leader $LEADER (PID $PID)"

NEW_LEADER=""
for _ in $(seq 1 30); do
  for p in 8081 8082 8083; do
    [[ "$p" == "$(port_for "$LEADER")" ]] && continue
    if out=$(curl -sf "http://127.0.0.1:$p/cluster/leader" 2>/dev/null); then
      cand=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["leader_id"])' <<< "$out")
      if [[ -n "$cand" && "$cand" != "$LEADER" ]]; then
        NEW_LEADER="$cand"
        break 2
      fi
    fi
  done
  sleep 0.25
done

echo "New leader elected: $NEW_LEADER"
curl -sf -X PUT "http://127.0.0.1:$(port_for "$NEW_LEADER")/kv/sim:leader_crash" -H "Content-Type: application/json" -d '{"value":"after"}' >/dev/null

VENV_PY="$ROOT_DIR/.venv/bin/python"
PYTHONPATH="$ROOT_DIR" "$VENV_PY" -m raftkv.main \
  --id="$LEADER" \
  --http-addr="127.0.0.1:$(port_for "$LEADER")" \
  --raft-addr="127.0.0.1:$(rport_for "$LEADER")" \
  --peers="$PEERS" \
  --data-dir="$ROOT_DIR/data/$LEADER" \
  >> "$ROOT_DIR/data/logs/$LEADER.log" 2>&1 &
echo $! > "$ROOT_DIR/data/pids/$LEADER.pid"

sleep 1.2
for p in 8081 8082 8083; do
  val=$(curl -sf "http://127.0.0.1:$p/kv/sim:leader_crash?local=true" | python3 -c 'import json,sys; print(json.load(sys.stdin)["value"])')
  echo "Port $p local value: $val"
done
